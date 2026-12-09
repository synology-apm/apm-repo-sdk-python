"""Composition sub-file access and record decoding.

- ``CompositionRoot`` — what every reader of one repository shares: the
  store, where the sub-files are, and the repo-wide caches of records and
  chunk-map pages.
- ``CompositionReader`` — resolves ``(stream_id, session_id)`` to the
  right sequence of composition sub-files (via ``composition_path``
  plus sequence-id resolution), and reads any byte range of the
  session's global offset space, transparently crossing 16 MiB
  sub-file boundaries.
- ``CompositionRecord`` — one backup version's ``RecordHead`` plus
  page-cached access to its ``ChunkMapRecord`` array, searched by file offset.
"""

from __future__ import annotations

import asyncio
import bisect
import dataclasses
from collections.abc import AsyncIterator

from ..asynccache import AsyncKeyedCache
from ..errors import DataMissingError, FormatError, NotFoundError
from ..format.addressing import composition_path, split_composition_offset, split_layer_leaf
from ..format.chunkmap import ChunkMapEntry, chunk_map_end_offset, iter_chunk_map_page, parse_chunk_map_record
from ..format.composition import (
    CompositionHeader,
    CompositionStatus,
    RecordHead,
    chunk_map_array_offset,
    parse_composition_header,
    parse_record_head,
)
from ..format.const import CHUNK_MAP_RECORD_LENGTH, RECORD_HEAD_LENGTH, SUB_FILE_SIZE
from ..format.headers import HEADER_LEN
from ..identifiers import SessionId, StreamId
from ..storage.base import ObjectStore, join_path
from ..storage.dircache import DirCache
from ..storage.seqid import resolve_seq_path

type RecordKey = tuple[StreamId, SessionId, int]
"""Where one composition record lives: its session and head offset."""

type PageKey = tuple[StreamId, SessionId, int, int]
"""One chunk-map page of one record: the ``RecordKey`` and the page index."""


@dataclasses.dataclass(frozen=True, slots=True)
class CompositionRoot:
    """What every ``CompositionReader`` of one repository shares."""

    store: ObjectStore
    dir_cache: DirCache
    """The listing cache sub-file names resolve through."""
    path: str
    """The composition directory (``@data/Composition``)."""
    records: AsyncKeyedCache[RecordKey, CompositionRecord]
    """The repo-wide record LRU, through which every reader of one key gets
    the same ``CompositionRecord`` until it is evicted."""
    pages: AsyncKeyedCache[PageKey, bytes]
    """The repo-wide chunk-map page LRU, shared by every record; a page holds
    raw bytes (``PAGE_BYTES``), not decoded ``ChunkMapEntry`` values."""

    @property
    def whole_index_pages(self) -> int:
        """The most pages an array a record's first search reads whole may
        have: ``_WHOLE_INDEX_BYTES`` of pages, and no more than half of
        ``pages``, so a whole array always fits in it beside another."""
        if self.pages.maxsize is None:
            return _WHOLE_INDEX_PAGES
        return min(_WHOLE_INDEX_PAGES, self.pages.maxsize // 2)


class CompositionReader:
    """Read access to one ``(stream_id, session_id)``'s composition
    sub-files under ``root``. Does **not** validate the ``subID=0`` header
    automatically (a failure there would already surface as consistently
    wrong data) — call ``verify_header`` explicitly for that stricter,
    opt-in check.
    """

    def __init__(self, root: CompositionRoot, stream_id: StreamId, session_id: SessionId) -> None:
        self.root = root
        self.stream_id = stream_id
        self.session_id = session_id

    def key(self, head_off: int) -> RecordKey:
        """The ``RecordKey`` of this session's record at ``head_off``."""
        return (self.stream_id, self.session_id, head_off)

    async def _subfile_path(self, sub_id: int) -> str:
        full_logical = composition_path(self.stream_id, self.session_id, sub_id)
        dir_part, leaf = split_layer_leaf(full_logical)
        full_dir = join_path(self.root.path, dir_part)
        return await resolve_seq_path(self.root.dir_cache, full_dir, leaf)

    async def read_at(self, global_offset: int, n: int) -> bytes:
        """Read ``n`` bytes starting at the session-global ``global_offset``,
        transparently crossing 16 MiB sub-file boundaries
        (FORMAT-SPEC.md: Composition sessions).

        Raises:
            DataMissingError: A sub-file the range touches is missing.
            FormatError: A sub-file ends before the range does.
        """
        if n == 0:
            return b""
        out = bytearray()
        offset = global_offset
        remaining = n
        while remaining > 0:
            sub_id, sub_off = split_composition_offset(offset)
            take = min(remaining, SUB_FILE_SIZE - sub_off)
            try:
                path = await self._subfile_path(sub_id)
                chunk = await self.root.store.read(path, sub_off, take)
            except NotFoundError as exc:
                raise DataMissingError(exc.safe_message, ref=exc.ref) from exc
            if len(chunk) < take:
                raise FormatError(
                    f"composition sub-file {path!r} truncated: expected {take} bytes at offset "
                    f"{sub_off}, got {len(chunk)}",
                    ref=path,
                )
            out += chunk
            offset += len(chunk)
            remaining -= len(chunk)
        return bytes(out)

    async def verify_header(self) -> CompositionHeader:
        """Explicitly validate the ``subID=0`` sub-file's 64-byte header
        (major version, ``subFileSize`` constant match).

        Raises:
            UnsupportedVersionError: the header's major version is unsupported.
            DataCorruptError: A bad magic or header CRC, or ``subFileSize``
                is not the fixed 16 MiB.
            DataMissingError: The ``subID=0`` sub-file is missing.
            FormatError: The sub-file is truncated.
        """
        raw = await self.read_at(0, HEADER_LEN)
        return parse_composition_header(raw)

    async def record(self, head_off: int, *, record_head: RecordHead | None = None) -> CompositionRecord:
        """The composition record at global offset ``head_off``
        (``db/file_map.comp_offset``), through ``root.records``: every
        caller of one key gets the same ``CompositionRecord``, whatever
        ``record_head`` it passes, until the entry is evicted. A miss reads
        only the 32-byte ``RecordHead``, not the chunk-map array after it,
        and not even that when ``record_head`` (the record's already-parsed
        head) is given.

        Raises:
            DataMissingError: The sub-file is missing.
            FormatError: The sub-file is truncated.
            DataCorruptError: bad ``RecordHead`` magic or head CRC, or an
                unknown status.
            UnsupportedVersionError: the record lacks the ``Redundancy`` mode bit.
        """
        return await self.root.records.resolve(self.key(head_off), lambda _k: self._build_record(head_off, record_head))

    async def _build_record(self, head_off: int, record_head: RecordHead | None) -> CompositionRecord:
        if record_head is None:
            record_head = parse_record_head(await self.read_at(head_off, RECORD_HEAD_LENGTH))
        return CompositionRecord(head_off, record_head, self)


_PAGE_SIZE = 2048
"""Chunk-map entries per page: the array is read and cached in pages rather
than one ``read_at()`` per entry."""

PAGE_BYTES = _PAGE_SIZE * CHUNK_MAP_RECORD_LENGTH
"""The bytes of one chunk-map page as ``CompositionRoot.pages`` holds it (40 KiB)."""

_WHOLE_INDEX_BYTES = 16 << 20
"""The largest chunk-map array a record's first search reads whole rather
than searches, in one read that leaves no later search anything to read."""

_RUN_PAGES = 64
"""Most pages one read of the array reads (2.5 MiB)."""

_SEARCH_PROBES = 8
"""Pages one round of a search for a file offset reads at once."""

_WHOLE_INDEX_PAGES = _WHOLE_INDEX_BYTES // PAGE_BYTES
"""The most pages an array read whole has, and one read of it takes."""


def _page_slice(map_num: int, first: int, count: int) -> slice:
    """The bytes of pages ``first`` to ``first + count`` within an array of ``map_num`` entries."""
    end = min((first + count) * _PAGE_SIZE, map_num)
    return slice(first * _PAGE_SIZE * CHUNK_MAP_RECORD_LENGTH, end * CHUNK_MAP_RECORD_LENGTH)


def _nth_page(raw: bytes, n: int) -> bytes:
    """The ``n``-th page of ``raw``, pages read in one run."""
    return raw[n * PAGE_BYTES : (n + 1) * PAGE_BYTES]


def _span_of(page_bytes: bytes) -> tuple[int, int]:
    """A chunk-map page's ``(first file_offset, last end_offset)``, from its bytes.

    Raises:
        FormatError: ``page_bytes`` holds no whole record.
    """
    last = len(page_bytes) // CHUNK_MAP_RECORD_LENGTH - 1
    return parse_chunk_map_record(page_bytes).file_offset, chunk_map_end_offset(page_bytes, last)


@dataclasses.dataclass(frozen=True, slots=True)
class _PageIndex:
    """The file-offset span of every chunk-map page read so far: its first
    entry's ``file_offset`` and its last entry's ``end_offset``. Never
    evicted (a tuple of three ints a page read), so a page read once bounds
    every later search. Entries are in file-offset order (FORMAT-SPEC.md:
    ChunkMapRecord), so both offsets ascend with the page index; a span that
    does not is a damaged array."""

    _pages: list[tuple[int, int, int]] = dataclasses.field(default_factory=list)
    """``(page_idx, first, end)`` of every page read, by page."""

    def note(self, page_idx: int, span: tuple[int, int]) -> None:
        """Keep page ``page_idx``'s ``(first, end)`` span, replacing any it had.

        Raises:
            FormatError: The span is out of file-offset order with the other
                pages read.
        """
        at = bisect.bisect_left(self._pages, page_idx, key=lambda p: p[0])
        replaces = at < len(self._pages) and self._pages[at][0] == page_idx
        before = self._pages[at - 1] if at else None
        after_at = at + 1 if replaces else at
        after = self._pages[after_at] if after_at < len(self._pages) else None
        first, end = span
        if (
            first > end
            or (before is not None and (before[1] > first or before[2] > end))
            or (after is not None and (first > after[1] or end > after[2]))
        ):
            raise FormatError(f"chunk-map page {page_idx} spans {first}..{end}, out of file-offset order")
        if replaces:
            self._pages[at] = (page_idx, first, end)
        else:
            self._pages.insert(at, (page_idx, first, end))

    def span(self, page_idx: int) -> tuple[int, int] | None:
        """Page ``page_idx``'s ``(first file_offset, last end_offset)``, if it was read."""
        at = bisect.bisect_left(self._pages, page_idx, key=lambda p: p[0])
        if at < len(self._pages) and self._pages[at][0] == page_idx:
            return self._pages[at][1], self._pages[at][2]
        return None

    def complete(self, page_count: int) -> bool:
        """Whether every one of the array's ``page_count`` pages has its span."""
        return len(self._pages) == page_count

    def bracket(self, offset: int, page_count: int) -> tuple[int, int]:
        """``(lo, hi)``: the pages read so far place the first page whose last
        entry ends past ``offset`` in ``[lo, hi]``; ``hi == page_count`` means
        it may be none."""
        pos = bisect.bisect_right(self._pages, offset, key=lambda p: p[2])
        lo = self._pages[pos - 1][0] + 1 if pos else 0
        hi = self._pages[pos][0] if pos < len(self._pages) else page_count
        return lo, hi


# Not frozen: one walk's read-ahead, advanced in place as it goes.
@dataclasses.dataclass(slots=True)
class _Walk:
    """One walk's read-ahead past its first page: the run read, the run
    being read, and the next run's size (``take_run``). ``end`` is the file
    offset the walk stops at (``None``: the last entry)."""

    end: int | None
    run: tuple[int, int, bytes] | None = None
    """The run read: its first page, its pages, their bytes."""
    ahead: tuple[int, int, asyncio.Task[bytes]] | None = None
    """The run being read."""
    grow: int = 1
    """Pages the next run reads at most."""

    def take_run(self) -> int:
        """The pages the next run reads at most; the run after it reads twice
        as many, up to ``_RUN_PAGES``."""
        n = self.grow
        self.grow = min(n * 2, _RUN_PAGES)
        return n

    async def drop_ahead(self) -> None:
        """Drop the run being read."""
        if self.ahead is not None:
            task = self.ahead[2]
            self.ahead = None
            task.cancel()
            # Waits without raising the run's own outcome.
            await asyncio.wait({task})


@dataclasses.dataclass(frozen=True, slots=True)
class _StoredPages:
    """A record's pages as storage holds them, cached in ``CompositionRoot.pages``."""

    reader: CompositionReader
    head_off: int
    map_num: int

    def _key(self, page_idx: int) -> PageKey:
        return (*self.reader.key(self.head_off), page_idx)

    def cached(self, page_idx: int) -> bool:
        return self._key(page_idx) in self.reader.root.pages

    async def page(self, page_idx: int) -> bytes:
        """Page ``page_idx``: one ``read_at()`` on a miss, cached thereafter."""
        return await self.reader.root.pages.resolve(self._key(page_idx), lambda _k: self._read(page_idx, 1))

    async def run(self, first: int, count: int) -> bytes:
        """Pages ``first`` to ``first + count``, each cached: those neither
        cached nor being read are read together, one ``read_at()`` per run of
        adjacent pages, and a page another caller is reading is waited for.

        Raises:
            FormatError: The array is shorter than the record head says.
        """
        keys = [self._key(page_idx) for page_idx in range(first, first + count)]

        async def read(missing: list[PageKey]) -> dict[PageKey, bytes]:
            runs: list[tuple[int, int]] = []
            for page_idx in sorted(key[-1] for key in missing):
                if runs and runs[-1][0] + runs[-1][1] == page_idx:
                    runs[-1] = (runs[-1][0], runs[-1][1] + 1)
                else:
                    runs.append((page_idx, 1))
            raws = await asyncio.gather(*(self._read(lo, n) for lo, n in runs))
            return {
                self._key(page_idx): _nth_page(raw, page_idx - lo)
                for (lo, n), raw in zip(runs, raws, strict=True)
                for page_idx in range(lo, lo + n)
            }

        pages = await self.reader.root.pages.resolve_many(keys, read)
        return b"".join(pages[key] for key in keys)

    def keep(self, page_idx: int, page_bytes: bytes) -> None:
        """Cache ``page_bytes``, page ``page_idx`` read elsewhere."""
        self.reader.root.pages.put(self._key(page_idx), page_bytes)

    async def _read(self, first: int, count: int) -> bytes:
        span = _page_slice(self.map_num, first, count)
        return await self.reader.read_at(chunk_map_array_offset(self.head_off) + span.start, span.stop - span.start)


@dataclasses.dataclass(frozen=True, slots=True)
class _ArrayPages:
    """A record's pages cut from its whole array, held in memory: every page
    is at hand, and none is cached or read."""

    array: bytes
    map_num: int

    def cached(self, page_idx: int) -> bool:
        return True

    async def page(self, page_idx: int) -> bytes:
        return self.array[_page_slice(self.map_num, page_idx, 1)]

    async def run(self, first: int, count: int) -> bytes:
        return self.array[_page_slice(self.map_num, first, count)]

    def keep(self, page_idx: int, page_bytes: bytes) -> None:
        pass


class CompositionRecord:
    """One backup version's composition record: a ``RecordHead`` plus
    lazy access to its ``ChunkMapRecord`` array.

    Pages (``_PAGE_SIZE`` entries each) are fetched with one read each, or
    a walk's in runs of consecutive pages (``_Walk``), and cached as raw
    bytes in ``root.pages``, which every record shares and which evicts its
    least recently used pages, however they were read; a page's
    ``ChunkMapEntry`` values are decoded only as a caller consumes them.
    Finding the page that holds a file offset: ``_find_page``.
    ``prime_pages`` fills the cache from an array a caller already read.

    Its pages are read from storage through ``reader``; ``repaired`` makes
    one whose pages come from an array a repair confirmed.
    """

    __slots__ = ("_index", "_indexing", "_source", "head_off", "reader", "record_head")

    head_off: int
    record_head: RecordHead
    reader: CompositionReader
    _index: _PageIndex
    _source: _StoredPages | _ArrayPages
    """Where the pages come from: storage, or a repaired array."""
    _indexing: asyncio.Lock
    """Held by ``_index_all_pages``, so concurrent first searches share one read."""

    def __init__(self, head_off: int, record_head: RecordHead, reader: CompositionReader) -> None:
        self.head_off = head_off
        self.record_head = record_head
        self.reader = reader
        self._index = _PageIndex()
        self._indexing = asyncio.Lock()
        self._source = _StoredPages(reader, head_off, record_head.map_num)

    @classmethod
    def repaired(
        cls, head_off: int, record_head: RecordHead, reader: CompositionReader, array: bytes
    ) -> CompositionRecord:
        """The record at ``head_off`` whose pages all come from ``array``,
        its whole chunk-map array (one a repair confirmed), every span
        noted: it reads nothing from storage and caches nothing in
        ``reader.root``, so readers of the stored record never see it.

        Raises:
            FormatError: ``array`` is not ``map_num * CHUNK_MAP_RECORD_LENGTH``
                bytes, or its entries are out of file-offset order.
        """
        record = cls(head_off, record_head, reader)
        record._check_array_length(array)
        record._source = _ArrayPages(array, record.map_num)
        for page_idx in range(record._page_count):
            record._index.note(page_idx, _span_of(array[_page_slice(record.map_num, page_idx, 1)]))
        return record

    @property
    def status(self) -> CompositionStatus:
        return self.record_head.status

    @property
    def map_num(self) -> int:
        return self.record_head.map_num

    @property
    def attr_leng(self) -> int:
        return self.record_head.attr_leng

    @property
    def _page_count(self) -> int:
        return (self.map_num + _PAGE_SIZE - 1) // _PAGE_SIZE

    async def entries(self, start: int = 0, end: int | None = None) -> AsyncIterator[ChunkMapEntry]:
        """Stream ``ChunkMapEntry`` values whose range overlaps
        ``[start, end)`` (file offsets, **not** record indices; ``end=None``
        runs to the last entry). The first entry is found by ``_locate``,
        then entries are walked forward page by page, the pages after the
        first read ahead in runs (``_walk_page``).
        """
        if self.map_num == 0:
            return
        page_idx, idx_in_page = await self._locate(start)
        walk = _Walk(end)
        try:
            while page_idx < self._page_count:
                page_bytes = await self._walk_page(walk, page_idx)
                count = len(page_bytes) // CHUNK_MAP_RECORD_LENGTH
                remaining = page_bytes[idx_in_page * CHUNK_MAP_RECORD_LENGTH :]
                for entry in iter_chunk_map_page(remaining, count - idx_in_page):
                    if end is not None and entry.file_offset >= end:
                        return
                    yield entry
                page_idx += 1
                idx_in_page = 0
        finally:
            await walk.drop_ahead()

    async def _locate(self, start: int) -> tuple[int, int]:
        """Return ``(page_idx, idx_in_page)`` of the first entry whose
        ``end_offset > start``; ``(_page_count, 0)`` when there is none."""
        if start <= 0:
            return 0, 0
        page_idx = await self._find_page(start)
        if page_idx == self._page_count:
            return page_idx, 0
        page_bytes, _ = await self._get_page(page_idx)
        count = len(page_bytes) // CHUNK_MAP_RECORD_LENGTH
        # Only the ~log2(count) records the search probes are decoded.
        idx_in_page = bisect.bisect_right(range(count), start, key=lambda i: chunk_map_end_offset(page_bytes, i))
        return page_idx, idx_in_page

    async def _find_page(self, offset: int) -> int:
        """The first page whose last entry ends past ``offset``;
        ``_page_count`` when there is none.

        An array of at most ``root.whole_index_pages`` pages is read whole
        first (``_index_all_pages``), so no page is searched for. A larger one
        is searched only between the pages already read
        (``_PageIndex.bracket``), in rounds: each reads up to
        ``_SEARCH_PROBES`` pages of the bracket at once (``_probes``) and
        narrows it to the gap between two of them, so a cold search takes
        about log(pages) / log(_SEARCH_PROBES) rounds however unevenly the
        file offsets spread over the pages.
        """
        lo, hi = self._index.bracket(offset, self._page_count)
        if lo < hi and self._page_count <= self.reader.root.whole_index_pages:
            await self._index_all_pages()
            lo, hi = self._index.bracket(offset, self._page_count)
        while lo < hi:
            hi_span = self._index.span(hi)
            if hi_span is not None and hi_span[0] <= offset:
                # Page hi holds offset; entries before it end at or before its first one.
                return hi
            probes = self._probes(offset, lo, hi)
            pages = await asyncio.gather(*(self._get_page(page_idx) for page_idx in probes))
            for page_idx, (_, (_, end)) in zip(probes, pages, strict=True):
                if end > offset:
                    hi = page_idx
                    break
                lo = page_idx + 1
        return lo

    async def _index_all_pages(self) -> None:
        """Note the span of every page, reading each run of pages whose span is
        not known in one read, every page read cached (``_read_pages``). A
        failed read leaves the rest to the next call.

        Raises:
            FormatError: The array is shorter than the record head says, or
                a page is out of file-offset order with the pages read.
        """
        async with self._indexing:
            page_idx = 0
            while page_idx < self._page_count:
                if self._index.span(page_idx) is not None:
                    page_idx += 1
                    continue
                run_end = page_idx + 1
                while run_end < self._page_count and self._index.span(run_end) is None:
                    run_end += 1
                await self._read_pages(page_idx, run_end - page_idx)
                page_idx = run_end

    def _probes(self, offset: int, lo: int, hi: int) -> list[int]:
        """The pages of ``[lo, hi)`` one round of a search reads, ascending:
        all of them when they are at most ``_SEARCH_PROBES``; otherwise the
        page ``_interpolate`` estimates and ``_SEARCH_PROBES - 1`` pages spread
        evenly over the bracket."""
        if hi - lo <= _SEARCH_PROBES:
            return list(range(lo, hi))
        spread = {lo + (i + 1) * (hi - lo) // _SEARCH_PROBES for i in range(_SEARCH_PROBES - 1)}
        return sorted(spread | {self._interpolate(offset, lo, hi)})

    def _interpolate(self, offset: int, lo: int, hi: int) -> int:
        """The page in ``[lo, hi)`` where ``offset`` would fall if file offsets
        grew evenly between the pages bounding the bracket; the middle when a
        bound is not known."""
        below = self._index.span(lo - 1) if lo > 0 else (0, 0)
        above = self._index.span(hi)
        if below is None or above is None or above[0] <= below[1]:
            return (lo + hi) // 2
        estimate = lo + (offset - below[1]) * (hi - lo) // (above[0] - below[1])
        return min(max(estimate, lo), hi - 1)

    async def _get_page(self, page_idx: int) -> tuple[bytes, tuple[int, int]]:
        """Page ``page_idx``'s raw bytes and its ``(first, end)`` span.

        Raises:
            FormatError: The page is out of file-offset order with the pages
                read before.
        """
        page_bytes = await self._source.page(page_idx)
        span = self._index.span(page_idx)
        if span is None:
            span = _span_of(page_bytes)
            self._index.note(page_idx, span)
        return page_bytes, span

    def prime_pages(self, array_raw: bytes, start: int, end: int) -> None:
        """Index every page of ``array_raw`` (this record's whole chunk-map
        array, already read and trusted by the caller), so no later search
        reads a page, and cache the pages overlapping the file-offset window
        ``[start, end)``; ``array_raw`` itself is not kept.

        Raises:
            FormatError: ``array_raw`` is not ``map_num *
                CHUNK_MAP_RECORD_LENGTH`` bytes, or its entries are out of
                file-offset order.
        """
        self._check_array_length(array_raw)
        for page_idx in range(self._page_count):
            page_bytes = array_raw[_page_slice(self.map_num, page_idx, 1)]
            first, last_end = _span_of(page_bytes)
            self._index.note(page_idx, (first, last_end))
            if first < end and last_end > start:
                self._source.keep(page_idx, page_bytes)

    def _check_array_length(self, array: bytes) -> None:
        expected_len = self.map_num * CHUNK_MAP_RECORD_LENGTH
        if len(array) != expected_len:
            raise FormatError(
                f"chunk-map array is {len(array)} bytes, expected {expected_len} (map_num={self.map_num})"
            )

    async def extent(self) -> tuple[int, int]:
        """``(start, end)``: the file-offset range this record covers, from
        its first entry's ``file_offset`` to its last entry's
        ``end_offset``; reads only the first and last pages.

        ``units/device_pcps.py`` uses it for a PC/PS disk fragment, whose
        ``file_meta.file_size`` is the whole disk's capacity
        (FORMAT-SPEC.md: PC/PS).
        """
        if self.map_num == 0:
            return (0, 0)
        _, (first, _) = await self._get_page(0)
        _, (_, end) = await self._get_page(self._page_count - 1)
        return first, end

    async def _read_pages(self, first: int, count: int) -> bytes:
        """Pages ``first`` to ``first + count`` (of the array), from
        ``_source.run``, each one's span noted.

        Raises:
            FormatError: The array is shorter than the record head says, or
                a page is out of file-offset order with the pages read.
        """
        raw = await self._source.run(first, count)
        for page_idx in range(first, first + count):
            self._index.note(page_idx, _span_of(_nth_page(raw, page_idx - first)))
        return raw

    async def _walk_page(self, walk: _Walk, page_idx: int) -> bytes:
        """Page ``page_idx`` of ``walk``: from the run it read, the run it is
        reading, the page cache, or else a run read from it now. Then starts
        reading the run after it, past any cached pages, when the walk goes on
        past the pages read. A run being read is dropped once the walk passes
        it."""
        page_bytes = self._in_run(walk, page_idx)
        if page_bytes is None:
            page_bytes = await self._walk_fetch(walk, page_idx)
        self._read_ahead(walk, page_idx)
        return page_bytes

    async def _walk_fetch(self, walk: _Walk, page_idx: int) -> bytes:
        if walk.ahead is not None:
            first, count, task = walk.ahead
            if first <= page_idx < first + count:
                walk.ahead = None
                walk.run = (first, count, await task)
                return self._page_in_run(walk, page_idx)
            if page_idx >= first + count:
                await walk.drop_ahead()
        if self._source.cached(page_idx):
            return (await self._get_page(page_idx))[0]
        count = self._run_len(page_idx, walk.take_run(), walk.end)
        walk.run = (page_idx, count, await self._read_pages(page_idx, count))
        return self._page_in_run(walk, page_idx)

    def _page_in_run(self, walk: _Walk, page_idx: int) -> bytes:
        page_bytes = self._in_run(walk, page_idx)
        assert page_bytes is not None, "the run holds the page"
        return page_bytes

    def _in_run(self, walk: _Walk, page_idx: int) -> bytes | None:
        """Page ``page_idx``'s bytes, when ``walk``'s run read holds it."""
        if walk.run is None:
            return None
        first, count, raw = walk.run
        if not first <= page_idx < first + count:
            return None
        return _nth_page(raw, page_idx - first)

    def _run_len(self, page_idx: int, most: int, end: int | None) -> int:
        """Pages a run from ``page_idx`` reads: ``most``, no more than a walk
        ending at file offset ``end`` needs when the page before tells how far
        a page reaches (as far as it does), and within the array."""
        n = most
        before = self._index.span(page_idx - 1) if page_idx else None
        if end is not None and before is not None:
            reach = max(before[1] - before[0], 1)
            n = min(n, max(-(-(end - before[1]) // reach), 1))
        return min(n, self._page_count - page_idx)

    def _read_ahead(self, walk: _Walk, page_idx: int) -> None:
        """Start reading the run after page ``page_idx``'s, when ``walk`` goes
        on past the pages read and cached."""
        if walk.ahead is not None:
            return
        if walk.run is not None and walk.run[0] <= page_idx < walk.run[0] + walk.run[1]:
            after = walk.run[0] + walk.run[1]
        else:
            after = page_idx + 1
        # The pages cached are read from the cache; the run starts after them.
        while after < self._page_count and self._source.cached(after):
            after += 1
        if after >= self._page_count:
            return
        last = self._index.span(after - 1)
        if walk.end is not None and last is not None and last[1] >= walk.end:
            return
        count = self._run_len(after, walk.take_run(), walk.end)
        walk.ahead = (after, count, asyncio.create_task(self._read_pages(after, count)))
