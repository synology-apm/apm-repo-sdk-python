"""Chunk pool: resolves chunks to plaintext bytes.

The only place chunk decrypt+decompress happens. Three collaborating
classes: ``BucketReader`` (``_bucket_reader.py``; one ``.buk`` file's
header/SizeStore/locators plus the per-chunk read), ``Pool`` (this module;
the repository-wide entry point, which resolves ``(streamID, bucketID)`` to a
``.buk`` path and caches ``BucketReader``\\ s and decoded chunks), and
``BucketReaderCache`` (``_cache.py``; the private cache a bulk sweep uses
instead of ``Pool``'s own).
"""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Callable, Iterable, Mapping

from cryptography.hazmat.primitives.ciphers import algorithms

from ...asynccache import Admit, AsyncKeyedCache, CacheStats
from ...cachemanager import DEFAULT_LIMITS, CacheLimits
from ...errors import DataCorruptError, DataMissingError, NotFoundError
from ...format.addressing import ChunkAddress, pool_layer_path, split_layer_leaf
from ...format.crypto import build_aes_algorithm
from ...identifiers import BucketId, ChunkIdx, StreamId
from ...storage.base import ObjectStore, join_path
from ...storage.dircache import DirCache
from ...storage.seqid import resolve_seq_path, resolve_seq_size
from ..fingerprint import FingerprintIndex
from ._bucket_reader import DECODE_BLOCK_CHUNKS, BucketReader, ChunkBlockCallback
from ._cache import BucketReaderCache

__all__ = [
    "DECODE_BLOCK_CHUNKS",
    "FULL_VERIFY",
    "NO_VERIFY",
    "BucketReader",
    "BucketReaderCache",
    "ChunkBlockCallback",
    "Pool",
    "VerifyPolicy",
]


@dataclasses.dataclass(frozen=True, slots=True)
class VerifyPolicy:
    """The per-chunk checks every read through a ``Pool`` runs. Browsing and
    export run neither (``NO_VERIFY``); ``VerifyLevel.FULL`` runs both
    (``FULL_VERIFY``) — see ``ARCHITECTURE.md``'s validation table."""

    ciphertext_crc: bool = False
    """Check each chunk's stored bytes against its bucket's ChunkCrcStore,
    before decrypting."""
    fingerprint: bool = False
    """Check each decoded chunk's SHA-256 against its stored ``.fgp``
    fingerprint: the bucket group's ``.inf`` table is read once, then one
    ``.fgp`` read per run of consecutive chunks checked."""


NO_VERIFY = VerifyPolicy()
FULL_VERIFY = VerifyPolicy(ciphertext_crc=True, fingerprint=True)


class Pool:
    """Repository-wide chunk pool entry point.

    Resolves chunks of a bucket to their 4096-byte plaintext
    (``place_chunks``), with two-level LRU caching: ``BucketReader``\\ s
    (cheap, kept many) and decoded plaintext chunks (kept fewer). Both are
    shared ``AsyncKeyedCache`` instances, so concurrent callers missing the
    same key share one fetch.

    Args:
        store: The repository's ``ObjectStore``.
        pool_root: Path of the ``@data/Pool`` directory.
        dir_cache: Shared ``DirCache`` for ``.<seqId>`` resolution.
        vault_key: The VaultKey for an encrypted repository, else ``None``.
        limits: Bounds of the bucket-reader (``bucket_readers``), plaintext
            chunk (``chunks``) and allocation-table (``allocation_tables``)
            caches.
        verify: The per-chunk checks every read runs.
    """

    def __init__(
        self,
        store: ObjectStore,
        pool_root: str,
        dir_cache: DirCache,
        *,
        vault_key: bytes | None = None,
        limits: CacheLimits = DEFAULT_LIMITS,
        verify: VerifyPolicy = NO_VERIFY,
    ) -> None:
        self._store = store
        self._pool_root = pool_root
        self._dir_cache = dir_cache
        self._vault_key = vault_key
        self._verify = verify
        self._limits = limits
        self._buckets = BucketReaderCache(maxsize=limits.bucket_readers)
        # Keyed by a plain int chunk index: building a ChunkIdx per chunk on
        # the batch paths would cost more than the lookup it labels.
        self._chunks: AsyncKeyedCache[tuple[StreamId, BucketId, int], bytes] = AsyncKeyedCache(maxsize=limits.chunks)
        # Shared by every fingerprint lookup, so a .inf group's table is read once.
        self._fingerprints = FingerprintIndex(store, dir_cache, pool_root, maxsize=limits.allocation_tables)
        self._aes_algorithm: algorithms.AES | None = None

    def release_caches(self) -> None:
        """Drop everything this pool holds in memory: decoded chunks, open
        bucket readers, and allocation tables. ``DirCache`` is untouched; it
        belongs to the store.
        """
        self._buckets.invalidate()
        self._chunks.invalidate()
        self._fingerprints.clear()

    def cache_stats(self) -> dict[str, CacheStats]:
        """Counters of this pool's three caches, keyed ``pool.buckets``,
        ``pool.chunks`` and ``pool.allocation_tables``."""
        return {
            "pool.buckets": self._buckets.stats(),
            "pool.chunks": self._chunks.stats(),
            "pool.allocation_tables": self._fingerprints.stats(),
        }

    @property
    def store(self) -> ObjectStore:
        """The ``ObjectStore`` this pool reads from (used by
        ``PoolDescriptor.from_pool``)."""
        return self._store

    @property
    def pool_root(self) -> str:
        return self._pool_root

    @property
    def vault_key(self) -> bytes | None:
        return self._vault_key

    @property
    def limits(self) -> CacheLimits:
        """The bounds this pool's caches were built with."""
        return self._limits

    @property
    def verify(self) -> VerifyPolicy:
        """The per-chunk checks every read through this pool runs."""
        return self._verify

    async def bucket_path(self, stream_id: StreamId, bucket_id: BucketId) -> str:
        """Resolve ``(stream_id, bucket_id)`` to its store-relative physical
        ``.buk`` path, including any ``.<seqId>`` generation suffix.

        Raises:
            NotFoundError: No such bucket file.
        """
        return await resolve_seq_path(self._dir_cache, *self._bucket_location(stream_id, bucket_id))

    async def bucket_size(self, stream_id: StreamId, bucket_id: BucketId) -> int | None:
        """The on-disk size of ``bucket_path(stream_id, bucket_id)`` as its
        directory listing reported it, with no ``size`` request; ``None`` if
        the backend lists no sizes (``store.size`` is then the way to ask).
        The listing is cached, so a store that changed after it was read needs
        ``Repository.invalidate_caches()``.

        Raises:
            NotFoundError: No such bucket file.
        """
        return await resolve_seq_size(self._dir_cache, *self._bucket_location(stream_id, bucket_id))

    def _bucket_location(self, stream_id: StreamId, bucket_id: BucketId) -> tuple[str, str]:
        """``(directory, logical .buk name)`` of a bucket, before seq-id resolution."""
        dir_part, leaf = split_layer_leaf(pool_layer_path(stream_id, bucket_id))
        return join_path(self._pool_root, dir_part), f"{leaf}.buk"

    async def bucket(
        self, stream_id: StreamId, bucket_id: BucketId, *, cache: BucketReaderCache | None = None
    ) -> BucketReader:
        """The ``BucketReader`` for ``(stream_id, bucket_id)``, opened on first
        access and cached in ``cache`` — a bulk sweep's private one — or, when
        ``None``, in this pool's own."""
        target = self._buckets if cache is None else cache
        return await target.resolve((stream_id, bucket_id), self._open_bucket_by_key)

    async def open_bucket_uncached(self, stream_id: StreamId, bucket_id: BucketId) -> BucketReader:
        """Open ``(stream_id, bucket_id)`` fresh, without touching this pool's
        bucket cache (no lookup, insert or eviction).

        Every ``bucket()`` cache miss, this pool's own cache or a sweep's
        ``BucketReaderCache``, opens through it, as does a verify run's
        bucket check.

        Raises:
            DataMissingError: The bucket is not in the store.
        """
        try:
            path = await self.bucket_path(stream_id, bucket_id)
            return await BucketReader.open(
                self._store,
                path,
                vault_key=self._vault_key,
                algorithm=self._cached_aes_algorithm(),
                verify_ciphertext_crc=self._verify.ciphertext_crc,
            )
        except NotFoundError as exc:
            raise DataMissingError(exc.safe_message, ref=exc.ref) from exc

    def _cached_aes_algorithm(self) -> algorithms.AES | None:
        """The AES-256 key schedule for ``vault_key``, built on first use and
        shared by every ``BucketReader`` this pool opens; ``None`` without a
        ``vault_key``. Held per pool, so it never outlives or crosses
        repositories.
        """
        if self._vault_key is None:
            return None
        if self._aes_algorithm is None:
            self._aes_algorithm = build_aes_algorithm(self._vault_key)
        return self._aes_algorithm

    async def _open_bucket_by_key(self, key: tuple[StreamId, BucketId]) -> BucketReader:
        return await self.open_bucket_uncached(*key)

    async def place_chunks(
        self,
        stream_id: StreamId,
        bucket_id: BucketId,
        chunk_indices: Iterable[int],
        on_chunk: Callable[[int, bytes], None],
        *,
        admit: Admit = Admit.CACHE,
    ) -> None:
        """``on_chunk(chunk_idx, plain)`` once for each of ``chunk_indices``
        (chunks of one bucket) with its 4096-byte plaintext, through the
        chunk cache. The chunks neither cached nor being fetched are decoded
        together, neighbouring ones in one read, a decode block at a time:
        each block's chunks are checked as this pool's ``verify`` says, cached
        and placed before the next block decodes, so a read holds one block's plaintext,
        not all of it. A cached chunk is not checked again; a chunk another
        caller is fetching is waited for, and decoded here when that caller
        fails or is cancelled, so an error is always about this call's own
        chunks. A dedup-backed file's export and verify FULL read bucket-major
        through ``chunk_walk.read_verified_blocks`` instead.

        ``Admit.PASS`` is for a read made once (``DedupFile.once``'s): cached
        chunks still serve it, but what it decodes is not kept by the store,
        nor cached unless an ``Admit.CACHE`` caller joins its fetch
        (``AsyncKeyedCache.resolve_each``'s ``admit``).

        Raises:
            DataMissingError: The bucket file is missing.
            ChunkCompactedError: A chunk was reclaimed by compaction.
            DataCorruptError: The bucket fails to decode, or a fingerprint or
                CRC check fails.
            NotFoundError: A fingerprint check's ``.inf`` or ``.fgp`` file is
                missing.
            FormatError: A fingerprint check's ``.inf`` or ``.fgp`` file is
                truncated.
        """

        async def decode(
            keys: list[tuple[StreamId, BucketId, int]],
            deliver: Callable[[Mapping[tuple[StreamId, BucketId, int], bytes]], None],
        ) -> None:
            reader = await self.bucket(stream_id, bucket_id)
            indices = sorted(key[2] for key in keys)
            # The stored digests of the whole request, read once, after the first block decodes.
            expected: list[dict[int, bytes] | None] = []

            async def on_block(_block: object, decoded: Mapping[int, bytes | memoryview]) -> None:
                if not expected:
                    expected.append(await self.expected_fingerprints(stream_id, bucket_id, indices))
                if (digests := expected[0]) is not None:
                    self.check_fingerprints(stream_id, bucket_id, decoded, digests)
                # Each its own bytes: a decoded chunk views a buffer its neighbours share.
                deliver({(stream_id, bucket_id, idx): bytes(plain) for idx, plain in decoded.items()})

            await reader.read_chunk_blocks(stream_id, bucket_id, _ascending_runs(indices), on_block, admit=admit)

        keys = ((stream_id, bucket_id, idx) for idx in chunk_indices)
        await self._chunks.resolve_each(keys, decode, lambda key, plain: on_chunk(key[2], plain), admit=admit)

    async def expected_fingerprints(
        self, stream_id: StreamId, bucket_id: BucketId, chunk_indices: Iterable[int]
    ) -> dict[int, bytes] | None:
        """The stored ``.fgp`` digest of every ``chunk_idx`` in
        ``chunk_indices``, for ``check_fingerprints``; ``None`` when this
        pool's ``verify.fingerprint`` is off. Consecutive indices share one
        read.

        Raises:
            DataCorruptError: A sidecar is corrupt.
            NotFoundError: The group's ``.inf`` or ``.fgp`` file is missing.
            FormatError: The ``.inf`` or ``.fgp`` file is truncated.
        """
        if not self._verify.fingerprint:
            return None
        return await self._fingerprints.digests(stream_id, bucket_id, chunk_indices)

    def check_fingerprints(
        self,
        stream_id: StreamId,
        bucket_id: BucketId,
        chunks: Mapping[int, bytes | memoryview],
        expected: Mapping[int, bytes],
    ) -> None:
        """Check every entry in ``chunks`` against its digest in ``expected``
        (from ``expected_fingerprints``), with no I/O.

        Raises:
            DataCorruptError: A chunk's plaintext SHA-256 doesn't match.
        """
        sha256 = hashlib.sha256
        for chunk_idx, plain in chunks.items():
            if sha256(plain).digest() != expected[chunk_idx]:
                addr = ChunkAddress(stream_id, bucket_id, ChunkIdx(chunk_idx))
                raise DataCorruptError(f"chunk fingerprint mismatch at {addr}", ref=self._pool_root)


def _ascending_runs(chunk_indices: list[int]) -> list[tuple[int, int]]:
    """Sorted, distinct ``chunk_indices`` as ``(start, length)`` runs of
    consecutive indices, ``BucketReader.read_chunk_blocks``' ``ranges``."""
    runs: list[tuple[int, int]] = []
    for idx in chunk_indices:
        if runs and runs[-1][0] + runs[-1][1] == idx:
            runs[-1] = (runs[-1][0], runs[-1][1] + 1)
        else:
            runs.append((idx, 1))
    return runs
