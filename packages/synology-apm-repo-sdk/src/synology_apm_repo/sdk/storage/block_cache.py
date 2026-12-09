"""A disk cache of remote stores' repository file blocks, for stores where
every read is a network round trip.

``DiskCache.open`` prepares a cache directory; a ``Session`` given one reads
every store whose descriptor names a ``cache_identity`` (the S3, Azure and
SMB stores) through a ``CachingStore`` over it. Cached are bucket files
(``<bucketID>.buk``) and composition sub-files (``<session>.com/c<subID>``),
with or without a ``.<N>`` sequence suffix, and the database files the SDK
copies whole (a file in a ``db`` directory, or under ``copy_meta_file``).

A file is cached only once a listing in this run has given its size and
version (an object's ETag, an SMB file's change time), which the SDK lists
anyway to pick a sequence suffix. A block is named by its store, its file's
path, size and version, so a file rewritten in place is never served stale,
and nothing is asked of the store to confirm one.

The reader decides what is kept (``ObjectStore.read``'s ``admit``): an
``Admit.PASS`` read is served from blocks already kept but adds none, so one
export does not push out everything browsed; an ``Admit.CACHE`` read keeps the
blocks it fetches, so the next command finds them.

Blocks hold the bytes exactly as stored, so an encrypted repository stays
encrypted on disk, followed by their CRC32: a damaged one is fetched again.
Each is written to a temporary file renamed into place, so a crash never
leaves half a block, and never into the free-space reserve
``reserve_disk_space`` keeps.

Processes share a cache directory: reads and writes take no lock (a block
is written whole under its own name, and two processes writing one write
the same bytes). Only eviction locks the directory: the process holding its
evict lock scans it, every store's and every process's blocks, and deletes
the least recently used past its own ``DiskCache.max_bytes``; one finding
the lock taken leaves the round to its holder. The limit belongs to the
running process, not to the directory: a process with a smaller limit trims
the shared directory to it. A cache evicts when it is opened and after each
sixty-fourth of its size it has written since. A block's modification time
says when it was last used, marked once an hour at most, the order every
process evicts by. Opening a cache also deletes blocks unused for
``MAX_AGE`` and crashed writes' temporary files.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import hashlib
import os
import re
import sys
import tempfile
import time
import zlib
from collections.abc import Iterator
from pathlib import Path
from typing import IO, Literal

from ..asynccache import Admit
from .azure import AzureStore, AzureStoreDescriptor
from .base import Entry, ObjectStore
from .disk_space import reserve_disk_space
from .s3 import S3Store, S3StoreDescriptor
from .smb import SmbStore, SmbStoreDescriptor

BLOCK_SIZE = 256 << 10
"""Bytes of one block; reads are aligned to it."""

DEFAULT_DISK_CACHE_BYTES = 10 << 30
"""What the blocks may take by default, 10 GiB."""

MAX_AGE = 30 * 24 * 3600.0
"""Seconds a block may go unused before opening a cache deletes it."""

STALE_TEMP = 3600.0
"""Seconds after which a temporary file is a crashed write's leftover."""

MARK_USED_AFTER = 3600.0
"""Seconds after its last mark that a block's use is marked again."""

EVICT_EVERY = 64
"""A cache evicts after writing ``1/EVICT_EVERY`` of its size since its
last round."""

EVICT_LOCK = ".evict.lock"
"""The file a cache directory's evictions lock."""

LISTED_FILES = 1 << 16
"""How many listed files' sizes and versions a cached store remembers, the
most recently listed."""

DIR_ENV = "SYNOLOGY_APM_REPO_DISK_CACHE_DIR"
"""The environment variable naming ``default_disk_cache_dir``'s result."""

_BLOCK_KEY = re.compile(r"[0-9a-f]{32}-[0-9]+-(?:[0-9a-f]{2})+-[0-9]+")
_HASH_DIR = re.compile(r"[0-9a-f]{32}")
_SEQ = re.compile(r"\.[0-9]+$")

_Kind = Literal["bucket", "composition", "database"]


@dataclasses.dataclass(frozen=True, slots=True)
class DiskCacheUsage:
    """What a disk cache holds.

    Attributes:
        blocks: Block files.
        size: Their bytes on disk.
    """

    blocks: int = 0
    size: int = 0


@dataclasses.dataclass(frozen=True, slots=True)
class DiskCacheClearing:
    """What ``clear_disk_cache`` did.

    Attributes:
        cleared: What it deleted.
        kept: What it could not delete: a block another process holds open
            (on Windows).
    """

    cleared: DiskCacheUsage
    kept: DiskCacheUsage


def default_disk_cache_dir() -> Path:
    """``$SYNOLOGY_APM_REPO_DISK_CACHE_DIR`` when absolute, else
    ``synology-apm-repo/disk-cache-python`` in the user's cache folder:
    ``%LOCALAPPDATA%`` on Windows, ``~/Library/Caches`` on macOS,
    ``$XDG_CACHE_HOME`` (when absolute) or ``~/.cache`` elsewhere."""

    def absolute(name: str) -> Path | None:
        value = os.environ.get(name)
        return Path(value) if value and Path(value).is_absolute() else None

    if (named := absolute(DIR_ENV)) is not None:
        return named
    if sys.platform == "win32":
        base = absolute("LOCALAPPDATA") or Path.home() / "AppData" / "Local"
    elif sys.platform == "darwin":
        base = Path.home() / "Library" / "Caches"
    else:
        base = absolute("XDG_CACHE_HOME") or Path.home() / ".cache"
    return base / "synology-apm-repo" / "disk-cache-python"


def disk_cache_usage(cache_dir: Path, identity: str | None = None) -> DiskCacheUsage:
    """What the disk cache in ``cache_dir`` holds of the store
    ``identity`` names (its descriptor's ``cache_identity``), else of every
    store. Blocking."""
    found = _scan(cache_dir, identity, sweep=False)
    return DiskCacheUsage(len(found), sum(f.size for f in found))


def clear_disk_cache(cache_dir: Path, identity: str | None = None) -> DiskCacheClearing:
    """Deletes what the disk cache in ``cache_dir`` holds of the store
    ``identity`` names, else of every store. Processes reading through it
    fetch what they need again. Blocking."""
    found = _scan(cache_dir, identity, sweep=False)
    kept = _delete(cache_dir, found)
    kept_size = sum(f.size for f in kept)
    return DiskCacheClearing(
        cleared=DiskCacheUsage(len(found) - len(kept), sum(f.size for f in found) - kept_size),
        kept=DiskCacheUsage(len(kept), kept_size),
    )


class DiskCache:
    """A cache directory shared by every store and every process using it;
    see the module docstring. Obtained from ``open``; it holds nothing open,
    so it needs no closing."""

    def __init__(self, cache_dir: Path, max_bytes: int) -> None:
        self._dir = cache_dir
        self._max_bytes = max_bytes
        # What this cache wrote since its last eviction round.
        self._written = 0

    @classmethod
    async def open(cls, cache_dir: Path | None = None, *, max_bytes: int = DEFAULT_DISK_CACHE_BYTES) -> DiskCache:
        """The cache in ``cache_dir`` (default: ``default_disk_cache_dir()``),
        made if missing, whose blocks may take ``max_bytes``. Unless another
        process is evicting, it deletes what is past that, unused for
        ``MAX_AGE`` or a crashed write's.

        Raises:
            OSError: The directory cannot be made.
        """
        cache_dir = default_disk_cache_dir() if cache_dir is None else cache_dir

        def start() -> None:
            cache_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            with _evict_lock(cache_dir) as held:
                if held:
                    found = _scan(cache_dir, None, sweep=True)
                    _delete(cache_dir, found[: _over_limit(found, max_bytes)])

        await asyncio.to_thread(start)
        return cls(cache_dir, max_bytes)

    @property
    def dir(self) -> Path:
        """The cache directory."""
        return self._dir

    @property
    def max_bytes(self) -> int:
        """The most its blocks may take, every store's together, as this
        process trims the directory."""
        return self._max_bytes

    async def _wrote(self, size: int) -> None:
        """Counts ``size`` bytes written, evicting once they reach a
        sixty-fourth of the size."""
        self._written += size
        if self._written < max(self._max_bytes // EVICT_EVERY, 1):
            return

        def round_() -> bool:
            with _evict_lock(self._dir) as held:
                if held:
                    found = _scan(self._dir, None, sweep=False)
                    _delete(self._dir, found[: _over_limit(found, self._max_bytes)])
                return held

        if await asyncio.to_thread(round_):
            self._written = 0


RemoteStoreDescriptor = S3StoreDescriptor | AzureStoreDescriptor | SmbStoreDescriptor
"""A descriptor naming a ``cache_identity``: the stores a ``CachingStore`` reads."""


@dataclasses.dataclass(frozen=True, slots=True)
class CachingStoreDescriptor:
    """Picklable recipe for rebuilding an equivalent ``CachingStore``: its
    store, read through the same cache directory with the same limit."""

    inner: RemoteStoreDescriptor
    cache_dir: Path
    max_bytes: int

    @property
    def cache_identity(self) -> None:
        """None: a store read through a disk cache is not cached again."""
        return None

    def build(self) -> CachingStore:
        """The rebuilt store, through the cache this one names; the
        directory was opened (``DiskCache.open``) by the process that
        described it."""
        return CachingStore(self.inner.build(), DiskCache(self.cache_dir, self.max_bytes), self.inner.cache_identity)


class CachingStore:
    """An ``ObjectStore`` reading another's repository files through a
    ``DiskCache``, their blocks kept under ``identity`` (the store's
    descriptor's ``cache_identity``)."""

    def __init__(self, inner: ObjectStore, cache: DiskCache, identity: str) -> None:
        self._inner = inner
        self._cache = cache
        self._root = cache.dir / _hash_hex(identity)
        # The most recently listed files of a cached kind with a version:
        # their size and version.
        self._listed: collections.OrderedDict[str, tuple[int, str]] = collections.OrderedDict()

    @property
    def backing(self) -> ObjectStore:
        """The store this one reads through."""
        return self._inner

    def descriptor(self) -> CachingStoreDescriptor | None:
        """How a worker process rebuilds this store; ``None`` when the store
        it reads through has no recipe (a ``TracingStore``, or a client
        injected into it)."""
        inner = self._inner.descriptor() if isinstance(self._inner, (S3Store, AzureStore, SmbStore)) else None
        if inner is None:
            return None
        return CachingStoreDescriptor(inner, self._cache.dir, self._cache.max_bytes)

    async def read(self, path: str, offset: int = 0, length: int | None = None, *, admit: Admit = Admit.CACHE) -> bytes:
        kind = _kept_kind(path)
        listed = self._listed.get(path) if kind is not None else None
        if listed is None or (length is None and kind != "database"):
            return await self._inner.read(path, offset, length, admit=admit)
        size, version = listed
        end = size if length is None else min(offset + length, size)
        if offset >= end:
            return await self._inner.read(path, offset, length, admit=admit)
        first, last = offset // BLOCK_SIZE, (end - 1) // BLOCK_SIZE
        path_hash = _hash_hex(path)
        keys = [_block_key(path_hash, size, version, b) for b in range(first, last + 1)]
        got: list[bytes | None] = await asyncio.to_thread(lambda: [_load_block(self._root, k) for k in keys])
        if None in got:
            if admit is Admit.PASS:
                return await self._read_past(path, offset, end, first, got)
            await self._fetch_missing(path, size, first, keys, got)
        out = bytearray()
        for b, part in zip(range(first, last + 1), got, strict=True):
            assert part is not None
            start = b * BLOCK_SIZE
            out += part[max(offset - start, 0) : end - start]
            # A store answering shorter than listed ends the file there.
            if len(part) < min(BLOCK_SIZE, size - start):
                break
        return bytes(out)

    async def _read_past(self, path: str, offset: int, end: int, first: int, got: list[bytes | None]) -> bytes:
        """Bytes ``offset`` to ``end`` of ``path``: those of the blocks in
        ``got`` from them, the rest read from the store exactly, one read per
        run of adjacent missing blocks, and nothing kept."""

        def span(lo: int, hi: int) -> tuple[int, int]:
            return max((first + lo) * BLOCK_SIZE, offset), min((first + hi) * BLOCK_SIZE, end)

        async def piece(lo: int, hi: int) -> bytes:
            start, stop = span(lo, hi)
            if got[lo] is None:
                return await self._inner.read(path, start, stop - start, admit=Admit.PASS)
            held = b"".join(part or b"" for part in got[lo:hi])
            base = (first + lo) * BLOCK_SIZE
            return held[start - base : stop - base]

        runs = _runs(got)
        out = bytearray()
        for run, data in zip(runs, await asyncio.gather(*(piece(*run) for run in runs)), strict=True):
            out += data
            # A store answering shorter than asked ends the file there.
            start, stop = span(*run)
            if len(data) < stop - start:
                break
        return bytes(out)

    async def _fetch_missing(self, path: str, size: int, first: int, keys: list[str], got: list[bytes | None]) -> None:
        """Fetches each run of adjacent missing blocks in ``got`` in one read
        and keeps those the store answered whole."""
        runs = [run for run in _runs(got) if got[run[0]] is None]

        async def fetch(run: tuple[int, int]) -> list[tuple[str, bytes]]:
            lo, hi = run
            start = (first + lo) * BLOCK_SIZE
            data = await self._inner.read(path, start, min((first + hi) * BLOCK_SIZE, size) - start)
            whole = []
            for i in range(lo, hi):
                at = (i - lo) * BLOCK_SIZE
                part = data[at : at + min(BLOCK_SIZE, size - (first + i) * BLOCK_SIZE)]
                got[i] = part
                if len(part) == min(BLOCK_SIZE, size - (first + i) * BLOCK_SIZE):
                    whole.append((keys[i], part))
            return whole

        blocks = [block for run in await asyncio.gather(*(fetch(r) for r in runs)) for block in run]
        if blocks:
            written = await asyncio.to_thread(
                lambda: sum(len(d) + 4 for k, d in blocks if _write_block(self._root, k, d))
            )
            await self._cache._wrote(written)  # noqa: SLF001 -- the cache's own store

    async def size(self, path: str) -> int:
        return await self._inner.size(path)

    async def exists(self, path: str) -> bool:
        return await self._inner.exists(path)

    async def listdir(self, path: str) -> list[Entry]:
        entries = await self._inner.listdir(path)
        # A listing is fresh, so the version it names holds now.
        for e in entries:
            full = f"{path}/{e.name}" if path else e.name
            if e.size is not None and e.version is not None and not e.is_dir and _kept_kind(full) is not None:
                self._listed[full] = (e.size, e.version)
                self._listed.move_to_end(full)
                if len(self._listed) > LISTED_FILES:
                    self._listed.popitem(last=False)
            else:
                self._listed.pop(full, None)
        return entries

    async def close(self) -> None:
        await self._inner.close()


def _runs(got: list[bytes | None]) -> list[tuple[int, int]]:
    """``got`` cut into ``[lo, hi)`` runs of blocks all held or all missing."""
    runs: list[tuple[int, int]] = []
    for i, part in enumerate(got):
        if runs and (got[runs[-1][0]] is None) == (part is None):
            runs[-1] = (runs[-1][0], i + 1)
        else:
            runs.append((i, i + 1))
    return runs


def _kept_kind(path: str) -> _Kind | None:
    """What ``path`` names, if the cache keeps blocks of it."""
    parts = path.split("/")
    name = _SEQ.sub("", parts[-1])
    if name.endswith(".buk") and name[:-4].isdigit():
        return "bucket"
    if name.startswith("c") and name[1:].isdigit():
        for directory in reversed(parts[:-1]):
            if directory.endswith(".com"):
                return "composition"
            if not directory.isdigit():
                break
    if len(parts) >= 2 and parts[-2] == "db":
        return "database"
    if len(parts) >= 3 and parts[-3] == "copy_meta_file":
        return "database"
    return None


def _hash_hex(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:32]


def _block_key(path_hash: str, size: int, version: str, block: int) -> str:
    return f"{path_hash}-{size}-{version.encode().hex()}-{block}"


def _block_path(root: Path, key: str) -> Path:
    return root / key[:2] / f"{key}.blk"


@dataclasses.dataclass(frozen=True, slots=True, order=True)
class _Found:
    """A block file a scan found: when it was last used, and where."""

    modified: float
    path: str
    size: int


def _unused(modified: float, age: float) -> bool:
    return time.time() - modified > age


def _scan(cache_dir: Path, identity: str | None, *, sweep: bool) -> list[_Found]:
    """The blocks in ``cache_dir`` (of the store ``identity`` names, else of
    every store), least recently used first. With ``sweep`` (the caller holds
    the evict lock) it deletes on the way blocks unused for ``MAX_AGE`` and
    stale temporary files."""
    found: list[_Found] = []
    for root in _store_dirs(cache_dir, identity):
        for sub in _entries(root):
            if not sub.is_dir():
                continue
            for entry in _entries(sub.path):
                try:
                    st = entry.stat()
                except OSError:
                    continue
                if entry.name.endswith(".blk") and _BLOCK_KEY.fullmatch(entry.name[:-4]):
                    if sweep and _unused(st.st_mtime, MAX_AGE):
                        with contextlib.suppress(OSError):
                            os.unlink(entry.path)
                        continue
                    found.append(_Found(st.st_mtime, entry.path, st.st_size))
                elif sweep and entry.name.startswith(".tmp") and _unused(st.st_mtime, STALE_TEMP):
                    with contextlib.suppress(OSError):
                        os.unlink(entry.path)
    found.sort()
    return found


def _store_dirs(cache_dir: Path, identity: str | None) -> list[Path]:
    if identity is not None:
        return [cache_dir / _hash_hex(identity)]
    return [Path(e.path) for e in _entries(cache_dir) if e.is_dir() and _HASH_DIR.fullmatch(e.name)]


def _entries(directory: str | Path) -> list[os.DirEntry[str]]:
    try:
        with os.scandir(directory) as it:
            return list(it)
    except FileNotFoundError:
        return []


def _over_limit(found: list[_Found], max_bytes: int) -> int:
    """How many of the least recently used of ``found`` go for the rest to
    fit in ``max_bytes``."""
    total = sum(f.size for f in found)
    n = 0
    while total > max_bytes and n < len(found):
        total -= found[n].size
        n += 1
    return n


def _delete(cache_dir: Path, gone: list[_Found]) -> list[_Found]:
    """Deletes ``gone``'s files; those still there (another process holds
    one open, on Windows)."""
    kept = []
    for f in gone:
        try:
            os.unlink(f.path)
        except FileNotFoundError:
            pass
        except OSError:
            kept.append(f)
    return kept


@contextlib.contextmanager
def _evict_lock(cache_dir: Path) -> Iterator[bool]:
    """Holds ``cache_dir``'s evict lock while the block runs; ``False`` if
    another process holds it (or it cannot be taken)."""
    try:
        handle: IO[bytes] = open(cache_dir / EVICT_LOCK, "a+b")  # noqa: SIM115 -- held for the block below
    except OSError:
        yield False
        return
    with handle:
        try:
            if sys.platform == "win32":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            yield False
            return
        yield True


def _write_block(root: Path, key: str, data: bytes) -> bool:
    """Writes block ``key`` whole or not at all, never into the free-space
    reserve; whether it was written."""
    path = _block_path(root, key)
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with reserve_disk_space(path.parent, len(data) + 4):
            fd, tmp = tempfile.mkstemp(prefix=".tmp", dir=path.parent)
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(data)
                    f.write(zlib.crc32(data).to_bytes(4, "little"))
                os.replace(tmp, path)
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise
    except Exception:  # noqa: BLE001 -- best effort: the read has its bytes
        return False
    return True


def _load_block(root: Path, key: str) -> bytes | None:
    """Block ``key``'s bytes if it is on disk and its CRC holds; a damaged
    one is deleted. Marks it used when its mark is older than
    ``MARK_USED_AFTER``."""
    path = _block_path(root, key)
    try:
        whole = path.read_bytes()
    except OSError:
        return None
    body = whole[:-4]
    if len(whole) < 4 or zlib.crc32(body) != int.from_bytes(whole[-4:], "little"):
        with contextlib.suppress(OSError):
            os.unlink(path)
        return None
    with contextlib.suppress(OSError):
        if _unused(path.stat().st_mtime, MARK_USED_AFTER):
            os.utime(path)
    return body
