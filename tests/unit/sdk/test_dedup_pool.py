"""Unit tests for the ``synology_apm_repo.sdk.dedup.pool`` facade (``Pool``) — synthetic
buckets written to real files (so ``LocalFsStore``/``DirCache``
are exercised for real, not stubbed), no sample repositories required."""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from support.repo_builders import write_bucket, write_inf
from support.store_fakes import WrappingStore
from synology_apm_repo.sdk import Admit
from synology_apm_repo.sdk.cachemanager import DEFAULT_LIMITS
from synology_apm_repo.sdk.dedup.pool import (
    FULL_VERIFY,
    NO_VERIFY,
    BucketReader,
    BucketReaderCache,
    ChunkBlockCallback,
    Pool,
    VerifyPolicy,
    _ascending_runs,
)
from synology_apm_repo.sdk.errors import DataCorruptError, KeyRequiredError, NotFoundError
from synology_apm_repo.sdk.format.bucket import chunk_crc_store_region
from synology_apm_repo.sdk.identifiers import BucketId, StreamId
from synology_apm_repo.sdk.storage.base import Entry
from synology_apm_repo.sdk.storage.dircache import DirCache
from synology_apm_repo.sdk.storage.local import LocalFsStore
from unit.sdk.pool_fakes import (
    CIPHERTEXT_CRC,
    PLAINTEXTS,
    chunk_address,
    decode_chunks,
    encrypted_pool_at,
    plaintext_pool_at,
    pool_at,
    pool_chunk_addr,
    read_chunk,
    read_chunks,
    write_fgp,
)


class _CallLog(WrappingStore):
    """Logs every call's ``(method, path)`` in ``calls``."""

    def __init__(self, root: Path) -> None:
        super().__init__(LocalFsStore(root))
        self.calls: list[tuple[str, str]] = []

    async def read(self, path: str, offset: int = 0, length: int | None = None, *, admit: Admit = Admit.CACHE) -> bytes:
        self.calls.append(("read", path))
        return await super().read(path, offset, length, admit=admit)

    async def size(self, path: str) -> int:
        self.calls.append(("size", path))
        return await super().size(path)

    async def exists(self, path: str) -> bool:
        self.calls.append(("exists", path))
        return await super().exists(path)

    async def listdir(self, path: str) -> list[Entry]:
        self.calls.append(("listdir", path))
        return await super().listdir(path)


@pytest.fixture
def plaintext_pool(tmp_path: Path) -> Pool:
    return plaintext_pool_at(tmp_path)


@pytest.fixture
def encrypted_pool(tmp_path: Path) -> tuple[Pool, bytes]:
    return encrypted_pool_at(tmp_path)


_FINGERPRINT = VerifyPolicy(fingerprint=True)


class TestBucketPathResolution:
    @pytest.mark.parametrize(
        "filename",
        [
            pytest.param("0.buk", id="bare_bucket_file"),
            # Real buckets almost always carry a .<seqId> suffix.
            pytest.param("0.buk.7", id="sequence_suffixed_bucket_file"),
        ],
    )
    async def test_resolves(self, tmp_path: Path, filename: str) -> None:
        write_bucket(tmp_path / "Pool" / "5" / filename, PLAINTEXTS, stream_id=5, bucket_id=0, chunk_crc_store=False)
        store = LocalFsStore(tmp_path)
        pool = Pool(store, "Pool", DirCache(store))
        assert await pool.bucket_path(StreamId(5), BucketId(0)) == f"Pool/5/{filename}"


class TestReadChunkPlaintext:
    async def test_reads_all_chunks_correctly(self, plaintext_pool: Pool) -> None:
        for i, expected in enumerate(PLAINTEXTS):
            assert await read_chunk(plaintext_pool, pool_chunk_addr(i)) == expected

    async def test_bucket_reader_reports_correct_header(self, plaintext_pool: Pool) -> None:
        reader = await plaintext_pool.bucket(StreamId(5), BucketId(0))
        assert reader.header.is_compressed is True
        assert reader.header.is_vault_encrypted is False
        assert reader.header.chunk_num == len(PLAINTEXTS)

    async def test_bucket_reader_is_cached(self, plaintext_pool: Pool) -> None:
        first = await plaintext_pool.bucket(StreamId(5), BucketId(0))
        second = await plaintext_pool.bucket(StreamId(5), BucketId(0))
        assert first is second

    async def test_a_chunk_cache_hit_returns_the_same_bytes_object(self, plaintext_pool: Pool) -> None:
        a = await read_chunk(plaintext_pool, pool_chunk_addr(0))
        b = await read_chunk(plaintext_pool, pool_chunk_addr(0))
        assert a == PLAINTEXTS[0]
        assert a is b


_S, _B = StreamId(5), BucketId(0)


def _recording_decodes(
    monkeypatch: pytest.MonkeyPatch, gate: asyncio.Event | None = None
) -> tuple[list[list[int]], asyncio.Queue[None]]:
    """Every decode a ``BucketReader`` does, as the chunk indices it was asked
    for, and a queue that gets an item as each starts; each waits on ``gate``."""
    decoded: list[list[int]] = []
    started: asyncio.Queue[None] = asyncio.Queue()
    real_blocks = BucketReader.read_chunk_blocks

    async def blocks(
        self: BucketReader,
        stream_id: StreamId,
        bucket_id: BucketId,
        ranges: Sequence[tuple[int, int]],
        on_block: ChunkBlockCallback,
        **kwargs: Any,
    ) -> None:
        decoded.append([i for start, n in ranges for i in range(start, start + n)])
        started.put_nowait(None)
        if gate is not None:
            await gate.wait()
        await real_blocks(self, stream_id, bucket_id, ranges, on_block, **kwargs)

    monkeypatch.setattr(BucketReader, "read_chunk_blocks", blocks)
    return decoded, started


class _AdmitRecordingStore(WrappingStore):
    """Records each read's ``(path, admit)``."""

    def __init__(self, backing: LocalFsStore) -> None:
        super().__init__(backing)
        self.reads: list[tuple[str, Admit]] = []

    async def read(self, path: str, offset: int = 0, length: int | None = None, *, admit: Admit = Admit.CACHE) -> bytes:
        self.reads.append((path, admit))
        return await super().read(path, offset, length, admit=admit)


class TestPlaceChunks:
    """``Pool.place_chunks``: chunks of one bucket through the chunk cache,
    the chunks not cached decoded together."""

    async def test_cached_chunks_are_reused_and_the_rest_decoded_together(
        self, plaintext_pool: Pool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        decoded, _ = _recording_decodes(monkeypatch)
        await read_chunk(plaintext_pool, pool_chunk_addr(1))

        got = await read_chunks(plaintext_pool, _S, _B, [2, 0, 1])

        assert got == {0: PLAINTEXTS[0], 1: PLAINTEXTS[1], 2: PLAINTEXTS[2]}
        assert await read_chunks(plaintext_pool, _S, _B, [0, 2]) == {0: PLAINTEXTS[0], 2: PLAINTEXTS[2]}
        assert decoded == [[1], [0, 2]]

    async def test_concurrent_reads_of_a_bucket_decode_each_chunk_once(
        self, plaintext_pool: Pool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gate = asyncio.Event()
        decoded, started = _recording_decodes(monkeypatch, gate)
        first = asyncio.ensure_future(read_chunks(plaintext_pool, _S, _B, [0, 1]))
        await started.get()
        second = asyncio.ensure_future(read_chunks(plaintext_pool, _S, _B, [1, 2]))
        await started.get()
        # The second decodes only the chunk the first is not decoding, without waiting for it.
        assert decoded == [[0, 1], [2]]
        gate.set()

        assert await first == {0: PLAINTEXTS[0], 1: PLAINTEXTS[1]}
        assert await second == {1: PLAINTEXTS[1], 2: PLAINTEXTS[2]}

    async def test_a_read_made_once_caches_nothing_and_asks_the_store_to_keep_nothing(self, tmp_path: Path) -> None:
        plaintext_pool_at(tmp_path)  # the bucket
        store = _AdmitRecordingStore(LocalFsStore(tmp_path))
        pool = Pool(store, "Pool", DirCache(store))
        await pool.bucket(_S, _B)  # its header and index: metadata, kept
        store.reads.clear()

        assert await read_chunks(pool, _S, _B, [0, 1], admit=Admit.PASS) == {0: PLAINTEXTS[0], 1: PLAINTEXTS[1]}
        assert len(pool._chunks) == 0
        assert store.reads and {admit for _, admit in store.reads} == {Admit.PASS}

        store.reads.clear()
        await read_chunks(pool, _S, _B, [1])
        assert store.reads and {admit for _, admit in store.reads} == {Admit.CACHE}
        assert list(pool._chunks) == [(_S, _B, 1)]

    async def test_a_chunk_decoded_with_its_neighbours_is_cached_as_its_own_bytes(self, plaintext_pool: Pool) -> None:
        await read_chunks(plaintext_pool, _S, _B, [0, 1])
        for idx in (0, 1):
            cached = plaintext_pool._chunks[(_S, _B, idx)]
            assert type(cached) is bytes
            assert cached == PLAINTEXTS[idx]


class TestVerifyFingerprint:
    """A ``Pool`` built with ``VerifyPolicy(fingerprint=True)``. The check is
    not encryption-specific, so these use unencrypted buckets (``plaintext_pool``
    writes the bucket; ``pool_at`` reopens it with a policy)."""

    async def test_matching_fingerprint_succeeds(self, tmp_path: Path, plaintext_pool: Pool) -> None:
        digest = hashlib.sha256(PLAINTEXTS[0]).digest()
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 1)})
        write_fgp(tmp_path / "Pool" / "5" / "0_0.fgp", digest)
        pool = pool_at(tmp_path, verify=_FINGERPRINT)

        result = await read_chunk(pool, pool_chunk_addr(0))
        assert result == PLAINTEXTS[0]

    async def test_mismatched_fingerprint_raises_data_corrupt(self, tmp_path: Path, plaintext_pool: Pool) -> None:
        wrong_digest = hashlib.sha256(b"not the real plaintext").digest()
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 1)})
        write_fgp(tmp_path / "Pool" / "5" / "0_0.fgp", wrong_digest)
        pool = pool_at(tmp_path, verify=_FINGERPRINT)

        with pytest.raises(DataCorruptError, match="chunk fingerprint mismatch at"):
            await read_chunk(pool, pool_chunk_addr(0))

    async def test_every_decoded_chunk_is_checked_before_it_is_cached(
        self, tmp_path: Path, plaintext_pool: Pool
    ) -> None:
        digests = [hashlib.sha256(p).digest() for p in PLAINTEXTS]
        digests[2] = hashlib.sha256(b"wrong").digest()
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 3)})
        write_fgp(tmp_path / "Pool" / "5" / "0_0.fgp", b"".join(digests))
        pool = pool_at(tmp_path, verify=_FINGERPRINT)

        assert await read_chunks(pool, _S, _B, [0, 1]) == {0: PLAINTEXTS[0], 1: PLAINTEXTS[1]}
        with pytest.raises(DataCorruptError, match="chunk fingerprint mismatch at"):
            await read_chunks(pool, _S, _B, [0, 1, 2])
        assert set(pool._chunks) == {(_S, _B, 0), (_S, _B, 1)}

    async def test_a_corrupt_chunk_is_never_cached_nor_its_batch(self, tmp_path: Path, plaintext_pool: Pool) -> None:
        digests = [hashlib.sha256(p).digest() for p in PLAINTEXTS]
        digests[1] = hashlib.sha256(b"wrong").digest()
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 3)})
        write_fgp(tmp_path / "Pool" / "5" / "0_0.fgp", b"".join(digests))
        pool = pool_at(tmp_path, verify=_FINGERPRINT)

        with pytest.raises(DataCorruptError, match="chunk fingerprint mismatch at"):
            await read_chunks(pool, _S, _B, [0, 1, 2])
        assert len(pool._chunks) == 0

    async def test_off_by_default_never_touches_inf_or_fgp_at_all(self, plaintext_pool: Pool) -> None:
        # No .inf/.fgp exists under this fixture's Pool root, so any attempted check would fail.
        result = await read_chunk(plaintext_pool, pool_chunk_addr(0))
        assert result == PLAINTEXTS[0]

    def test_verify_property_reports_the_construction_policy(self, tmp_path: Path) -> None:
        assert pool_at(tmp_path).verify == NO_VERIFY
        assert pool_at(tmp_path, verify=FULL_VERIFY).verify == FULL_VERIFY

    async def test_a_cache_hit_is_not_checked_again(self, tmp_path: Path, plaintext_pool: Pool) -> None:
        # No .inf/.fgp exists: a check would fail; a cached chunk was checked when decoded.
        pool = pool_at(tmp_path, verify=_FINGERPRINT)
        pool._chunks.put((_S, _B, 0), PLAINTEXTS[0])

        assert await read_chunk(pool, pool_chunk_addr(0)) == PLAINTEXTS[0]


async def _verify(pool: Pool, chunks: dict[int, bytes]) -> None:
    """``chunks`` of stream 5's bucket 0 checked as ``Pool.place_chunks``
    checks what it decodes."""
    expected = await pool.expected_fingerprints(StreamId(5), BucketId(0), chunks)
    if expected is not None:
        pool.check_fingerprints(StreamId(5), BucketId(0), chunks, expected)


class TestVerifyFingerprints:
    """``Pool.expected_fingerprints`` and ``check_fingerprints``: the check
    ``Pool.place_chunks`` makes of what it decodes, since the bucket reader
    checks no fingerprint."""

    async def test_matching_fingerprints_across_multiple_chunks_succeeds(
        self, tmp_path: Path, plaintext_pool: Pool
    ) -> None:
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 3)})
        write_fgp(
            tmp_path / "Pool" / "5" / "0_0.fgp",
            b"".join(hashlib.sha256(p).digest() for p in PLAINTEXTS),
        )
        chunks = dict(enumerate(PLAINTEXTS))
        store = _CallLog(tmp_path)
        pool = Pool(store, "Pool", DirCache(store), verify=_FINGERPRINT)

        await _verify(pool, chunks)
        assert {path for method, path in store.calls if method == "read"} == {"Pool/5/0.inf", "Pool/5/0_0.fgp"}

    async def test_one_wrong_fingerprint_among_several_raises_data_corrupt(
        self, tmp_path: Path, plaintext_pool: Pool
    ) -> None:
        digests = [hashlib.sha256(p).digest() for p in PLAINTEXTS]
        digests[1] = hashlib.sha256(b"wrong").digest()  # chunk 1's stored fingerprint is corrupt
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 3)})
        write_fgp(tmp_path / "Pool" / "5" / "0_0.fgp", b"".join(digests))
        chunks = dict(enumerate(PLAINTEXTS))
        pool = pool_at(tmp_path, verify=_FINGERPRINT)

        with pytest.raises(DataCorruptError, match="chunk fingerprint mismatch at"):
            await _verify(pool, chunks)

    async def test_off_by_default_never_touches_inf_or_fgp_at_all(self, plaintext_pool: Pool, tmp_path: Path) -> None:
        chunks = dict(enumerate(PLAINTEXTS))
        store = _CallLog(tmp_path)
        await _verify(Pool(store, "Pool", DirCache(store)), chunks)
        assert store.calls == []

    async def test_ciphertext_crc_alone_does_not_turn_on_fingerprints(
        self, tmp_path: Path, plaintext_pool: Pool
    ) -> None:
        chunks = dict(enumerate(PLAINTEXTS))
        store = _CallLog(tmp_path)
        pool = Pool(store, "Pool", DirCache(store), verify=CIPHERTEXT_CRC)
        await _verify(pool, chunks)
        assert store.calls == []

    async def test_the_bucket_reader_checks_no_fingerprint_and_place_chunks_does(
        self, tmp_path: Path, plaintext_pool: Pool
    ) -> None:
        """``BucketReader.read_chunk_blocks`` never checks fingerprints;
        ``Pool.place_chunks`` checks each block it decodes."""
        digests = [hashlib.sha256(p).digest() for p in PLAINTEXTS]
        digests[2] = hashlib.sha256(b"wrong").digest()  # chunk 2's stored fingerprint is corrupt
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 3)})
        write_fgp(tmp_path / "Pool" / "5" / "0_0.fgp", b"".join(digests))
        pool = pool_at(tmp_path, verify=_FINGERPRINT)

        reader = await pool.bucket(StreamId(5), BucketId(0))
        requests = [(0, len(PLAINTEXTS))]
        decoded = await decode_chunks(reader, StreamId(5), BucketId(0), requests)
        assert decoded == dict(enumerate(PLAINTEXTS))

        with pytest.raises(DataCorruptError, match="chunk fingerprint mismatch at"):
            await read_chunks(pool, _S, _B, range(len(PLAINTEXTS)))

    async def test_inf_header_and_allocation_table_are_read_once_for_every_chunk_in_one_bucket(
        self, tmp_path: Path, plaintext_pool: Pool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``expected_fingerprints`` reads a bucket's ``.inf`` header and
        allocation table once, however many of its chunks are checked."""
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 3)})
        write_fgp(
            tmp_path / "Pool" / "5" / "0_0.fgp",
            b"".join(hashlib.sha256(p).digest() for p in PLAINTEXTS),
        )
        chunks = dict(enumerate(PLAINTEXTS))
        pool = pool_at(tmp_path, verify=_FINGERPRINT)

        inf_reads = 0
        original_read = pool._store.read

        async def counting_read(
            path: str, offset: int = 0, length: int | None = None, *, admit: Admit = Admit.CACHE
        ) -> bytes:
            nonlocal inf_reads
            if path.endswith(".inf"):
                inf_reads += 1
            return await original_read(path, offset, length, admit=admit)

        monkeypatch.setattr(pool._store, "read", counting_read)

        await _verify(pool, chunks)

        # Header + the group's allocation table, not 2 per chunk.
        assert inf_reads == 2


class TestVerifyCiphertextCrc:
    """A ``Pool`` built with ``VerifyPolicy(ciphertext_crc=True)`` (or a
    ``BucketReader`` opened with ``verify_ciphertext_crc=True``): the
    ``ChunkCrcStore`` check (FORMAT-SPEC.md: ChunkCrcStore), against a chunk's raw stored
    bytes before any decrypt/decompress. It needs no vault key, so these use
    unencrypted buckets."""

    async def test_matching_ciphertext_crc_succeeds(self, tmp_path: Path) -> None:
        write_bucket(tmp_path / "Pool" / "5" / "0.buk", PLAINTEXTS, stream_id=5, bucket_id=0, chunk_crc_store=True)
        pool = pool_at(tmp_path, verify=CIPHERTEXT_CRC)

        result = await read_chunk(pool, pool_chunk_addr(0))
        assert result == PLAINTEXTS[0]

    async def test_mismatched_ciphertext_crc_raises_data_corrupt(self, tmp_path: Path) -> None:
        write_bucket(
            tmp_path / "Pool" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            chunk_crc_store=True,
            corrupt_chunk_crc_idx=0,
        )
        pool = pool_at(tmp_path, verify=CIPHERTEXT_CRC)

        with pytest.raises(DataCorruptError, match="chunk ciphertext CRC mismatch"):
            await read_chunk(pool, pool_chunk_addr(0))

    async def test_off_by_default_never_reads_the_trailer_at_all(self, plaintext_pool: Pool) -> None:
        # plaintext_pool writes its bucket with chunk_crc_store=False, so its
        # trailer is random filler and any attempted check would raise.
        result = await read_chunk(plaintext_pool, pool_chunk_addr(0))
        assert result == PLAINTEXTS[0]

    async def test_bucket_reader_opened_with_it_checks_read_chunks(self, tmp_path: Path) -> None:
        write_bucket(
            tmp_path / "Pool" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            chunk_crc_store=True,
            corrupt_chunk_crc_idx=1,
        )
        store = LocalFsStore(tmp_path)
        reader = await BucketReader.open(store, "Pool/5/0.buk", verify_ciphertext_crc=True)

        assert await decode_chunks(reader, _S, _B, [(0, 1)]) == {0: PLAINTEXTS[0]}
        with pytest.raises(DataCorruptError, match="chunk ciphertext CRC mismatch"):
            await decode_chunks(reader, _S, _B, [(1, 1)])

    async def test_independent_of_fingerprint_each_togglable_alone_or_together(self, tmp_path: Path) -> None:
        write_bucket(tmp_path / "Pool" / "5" / "0.buk", PLAINTEXTS, stream_id=5, bucket_id=0, chunk_crc_store=True)
        write_inf(tmp_path / "Pool" / "5" / "0.inf", {0: (0, 1)})
        write_fgp(tmp_path / "Pool" / "5" / "0_0.fgp", hashlib.sha256(PLAINTEXTS[0]).digest())

        for policy in (CIPHERTEXT_CRC, _FINGERPRINT, FULL_VERIFY):
            assert await read_chunk(pool_at(tmp_path, verify=policy), pool_chunk_addr(0)) == PLAINTEXTS[0]

    async def test_read_chunks_batch_form_checks_every_requested_chunk(self, tmp_path: Path) -> None:
        write_bucket(
            tmp_path / "Pool" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            chunk_crc_store=True,
            corrupt_chunk_crc_idx=2,
        )
        reader = await pool_at(tmp_path, verify=CIPHERTEXT_CRC).bucket(StreamId(5), BucketId(0))

        requests = [(0, len(PLAINTEXTS))]
        with pytest.raises(DataCorruptError, match="chunk ciphertext CRC mismatch"):
            await decode_chunks(reader, StreamId(5), BucketId(0), requests)

    async def test_costs_exactly_one_trailer_read_regardless_of_chunk_count(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        write_bucket(tmp_path / "Pool" / "5" / "0.buk", PLAINTEXTS, stream_id=5, bucket_id=0, chunk_crc_store=True)
        store = LocalFsStore(tmp_path)
        pool = Pool(store, "Pool", DirCache(store), verify=CIPHERTEXT_CRC)
        reader = await pool.bucket(StreamId(5), BucketId(0))
        trailer_offset, trailer_length = chunk_crc_store_region(reader.header, reader.index)

        trailer_reads = 0
        original_read = store.read

        async def counting_read(
            path: str, offset: int = 0, length: int | None = None, *, admit: Admit = Admit.CACHE
        ) -> bytes:
            nonlocal trailer_reads
            if offset == trailer_offset and length == trailer_length:
                trailer_reads += 1
            return await original_read(path, offset, length, admit=admit)

        monkeypatch.setattr(store, "read", counting_read)

        requests = [(0, len(PLAINTEXTS))]
        await decode_chunks(reader, StreamId(5), BucketId(0), requests)

        assert trailer_reads == 1

    async def test_raw_batch_form_checks_every_requested_chunk(self, tmp_path: Path) -> None:
        """The ``read_raw_chunks`` + ``verify_raw_chunk_ciphertext_crc`` pairing
        ``verify_checks.check_chunk_ciphertext_crcs`` uses (no decrypt/decompress)."""
        write_bucket(
            tmp_path / "Pool" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            chunk_crc_store=True,
            corrupt_chunk_crc_idx=2,
        )
        store = LocalFsStore(tmp_path)
        pool = Pool(store, "Pool", DirCache(store))
        reader = await pool.bucket(StreamId(5), BucketId(0))

        raw_by_chunk = await reader.read_raw_chunks(list(range(len(PLAINTEXTS))))
        await reader.verify_raw_chunk_ciphertext_crc(0, raw_by_chunk[0])
        await reader.verify_raw_chunk_ciphertext_crc(1, raw_by_chunk[1])
        with pytest.raises(DataCorruptError, match="chunk ciphertext CRC mismatch"):
            await reader.verify_raw_chunk_ciphertext_crc(2, raw_by_chunk[2])


class TestReadChunkEncrypted:
    async def test_reads_all_chunks_correctly(self, encrypted_pool: tuple[Pool, bytes]) -> None:
        pool, _vault_key = encrypted_pool
        for i, expected in enumerate(PLAINTEXTS):
            assert await read_chunk(pool, pool_chunk_addr(i)) == expected

    async def test_missing_vault_key_raises_key_required(self, tmp_path: Path) -> None:
        vault_key = os.urandom(32)
        write_bucket(
            tmp_path / "Pool" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            vault_key=vault_key,
            chunk_crc_store=False,
        )
        store = LocalFsStore(tmp_path)
        pool = Pool(store, "Pool", DirCache(store))  # no vault_key supplied

        with pytest.raises(KeyRequiredError, match="is encrypted but no vault key was provided"):
            await read_chunk(pool, pool_chunk_addr(0))

    async def test_a_wrong_vault_key_surfaces_as_a_zstd_decode_failure(self, tmp_path: Path) -> None:
        # AES-CTR has no integrity check, so a wrong key yields garbage that
        # lacks a zstd frame magic. Fixed keys: with random ones the garbage
        # could, rarely, start with that magic.
        write_bucket(
            tmp_path / "Pool" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            vault_key=bytes(range(32)),
            chunk_crc_store=False,
        )
        store = LocalFsStore(tmp_path)
        pool = Pool(store, "Pool", DirCache(store), vault_key=bytes(range(1, 33)))

        with pytest.raises(DataCorruptError, match="zstd decompress failed"):
            await read_chunk(pool, pool_chunk_addr(0))


class TestCachedAesAlgorithm:
    """``Pool._cached_aes_algorithm``: built lazily on first use, reused by every
    ``BucketReader`` that ``Pool`` opens, and never shared with another ``Pool``,
    even one holding the same ``vault_key``."""

    async def test_not_built_until_first_needed(self, encrypted_pool: tuple[Pool, bytes]) -> None:
        pool, _vault_key = encrypted_pool
        assert pool._aes_algorithm is None

    async def test_the_same_algorithm_object_is_reused_across_bucket_opens(
        self, encrypted_pool: tuple[Pool, bytes]
    ) -> None:
        # open_bucket_uncached bypasses Pool's BucketReader cache: two separate readers.
        pool, _vault_key = encrypted_pool
        first_reader = await pool.open_bucket_uncached(StreamId(5), BucketId(0))
        built = pool._aes_algorithm
        assert built is not None
        assert first_reader._algorithm is built

        second_reader = await pool.open_bucket_uncached(StreamId(5), BucketId(0))
        assert second_reader._algorithm is built
        assert pool._aes_algorithm is built

    async def test_two_pools_never_share_an_algorithm_object_even_with_the_same_key(self, tmp_path: Path) -> None:
        vault_key = os.urandom(32)
        write_bucket(
            tmp_path / "A" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            vault_key=vault_key,
            chunk_crc_store=False,
        )
        write_bucket(
            tmp_path / "B" / "5" / "0.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=0,
            vault_key=vault_key,
            chunk_crc_store=False,
        )
        store = LocalFsStore(tmp_path)
        pool_a = Pool(store, "A", DirCache(store), vault_key=vault_key)
        pool_b = Pool(store, "B", DirCache(store), vault_key=vault_key)

        reader_a = await pool_a.open_bucket_uncached(StreamId(5), BucketId(0))
        reader_b = await pool_b.open_bucket_uncached(StreamId(5), BucketId(0))

        assert reader_a._algorithm is not None
        assert reader_b._algorithm is not None
        assert reader_a._algorithm is not reader_b._algorithm
        assert await read_chunk(pool_a, pool_chunk_addr(0)) == PLAINTEXTS[0]
        assert await read_chunk(pool_b, pool_chunk_addr(0)) == PLAINTEXTS[0]

    async def test_an_unencrypted_pool_never_builds_an_algorithm(self, plaintext_pool: Pool) -> None:
        reader = await plaintext_pool.open_bucket_uncached(StreamId(5), BucketId(0))
        assert reader._algorithm is None
        assert plaintext_pool._aes_algorithm is None


class TestLruEviction:
    async def test_bucket_cache_evicts_least_recently_used(self, tmp_path: Path) -> None:
        for bucket_id in range(3):
            write_bucket(
                tmp_path / "Pool" / "5" / f"{bucket_id}.buk",
                PLAINTEXTS,
                stream_id=5,
                bucket_id=bucket_id,
                chunk_crc_store=False,
            )
        store = LocalFsStore(tmp_path)
        pool = Pool(store, "Pool", DirCache(store), limits=dataclasses.replace(DEFAULT_LIMITS, bucket_readers=2))

        r0 = await pool.bucket(StreamId(5), BucketId(0))
        await pool.bucket(StreamId(5), BucketId(1))
        await pool.bucket(StreamId(5), BucketId(2))  # evicts bucket 0 (LRU), cache size stays at 2

        assert len(pool._buckets) == 2
        r0_again = await pool.bucket(StreamId(5), BucketId(0))
        assert r0_again is not r0  # had to be reopened

    async def test_bucket_and_chunk_cache_maxsize_round_trip(self, plaintext_pool: Pool) -> None:
        pool = plaintext_pool
        assert pool._buckets.maxsize == 16  # the constructor's own default
        assert pool._chunks.maxsize == 4096
        pool._buckets.maxsize = 2
        pool._chunks.maxsize = 1
        assert pool._buckets.maxsize == 2
        assert pool._chunks.maxsize == 1

    async def test_chunk_cache_respects_size_limit(self, plaintext_pool: Pool) -> None:
        small_pool = plaintext_pool
        small_pool._chunks.maxsize = 1
        await read_chunk(small_pool, pool_chunk_addr(0))
        await read_chunk(small_pool, pool_chunk_addr(1))
        assert len(small_pool._chunks) <= 1


async def test_concurrent_bucket_opens_for_the_same_key_only_open_the_file_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two concurrent misses on the *same* bucket must not both pay for
    opening it — the second joins the first's in-flight open instead of
    issuing its own (``_buckets`` is an ``AsyncKeyedCache``)."""
    for bucket_id in range(3):
        write_bucket(
            tmp_path / "Pool" / "5" / f"{bucket_id}.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=bucket_id,
            chunk_crc_store=False,
        )
    store = LocalFsStore(tmp_path)
    pool = Pool(store, "Pool", DirCache(store))

    opens = 0
    real_open_uncached = pool.open_bucket_uncached

    async def counting_open_uncached(stream_id: StreamId, bucket_id: BucketId) -> BucketReader:
        nonlocal opens
        opens += 1
        return await real_open_uncached(stream_id, bucket_id)

    monkeypatch.setattr(pool, "open_bucket_uncached", counting_open_uncached)

    readers = await asyncio.gather(*(pool.bucket(StreamId(5), BucketId(0)) for _ in range(10)))
    assert opens == 1
    assert all(r is readers[0] for r in readers)


async def test_bucket_reader_open_is_safe_under_concurrent_access(tmp_path: Path) -> None:
    for bucket_id in range(5):
        write_bucket(
            tmp_path / "Pool" / "5" / f"{bucket_id}.buk",
            PLAINTEXTS,
            stream_id=5,
            bucket_id=bucket_id,
            chunk_crc_store=False,
        )
    store = LocalFsStore(tmp_path)
    pool = Pool(store, "Pool", DirCache(store), limits=dataclasses.replace(DEFAULT_LIMITS, bucket_readers=3, chunks=10))

    async def work(i: int) -> bytes:
        return await read_chunk(pool, chunk_address(5, i % 5, i % 3))

    results = await asyncio.gather(*(work(i) for i in range(200)))

    assert len(results) == 200
    assert all(r in PLAINTEXTS for r in results)


class TestReleaseCaches:
    """``release_caches`` hands back the decoded chunks, open bucket readers and
    allocation tables a ``Pool`` otherwise holds for its whole lifetime."""

    async def test_release_caches_drops_what_real_reads_populated(self, plaintext_pool: Pool) -> None:
        for chunk_idx in range(len(PLAINTEXTS)):
            await read_chunk(plaintext_pool, chunk_address(5, 0, chunk_idx))
        assert len(plaintext_pool._chunks) > 0
        assert len(plaintext_pool._buckets) > 0

        plaintext_pool.release_caches()

        assert len(plaintext_pool._chunks) == 0
        assert len(plaintext_pool._buckets) == 0
        assert plaintext_pool._fingerprints.stats().size == 0

    async def test_release_caches_drops_chunks_decoded_together_too(self, plaintext_pool: Pool) -> None:
        await read_chunks(plaintext_pool, _S, _B, [0, 1])
        assert len(plaintext_pool._chunks) > 0

        plaintext_pool.release_caches()

        assert len(plaintext_pool._chunks) == 0

    async def test_the_pool_still_works_after_a_release(self, plaintext_pool: Pool) -> None:
        """Releasing is not closing: the next read re-opens what it needs."""
        addr = chunk_address(5, 0, 0)
        assert await read_chunk(plaintext_pool, addr) == PLAINTEXTS[0]
        plaintext_pool.release_caches()
        assert await read_chunk(plaintext_pool, addr) == PLAINTEXTS[0]


class TestCacheStatsAndLimits:
    def test_cache_stats_names_the_three_caches_with_the_configured_bounds(self) -> None:
        store = LocalFsStore(Path("."))
        pool = Pool(
            store, "Pool", DirCache(store), limits=dataclasses.replace(DEFAULT_LIMITS, bucket_readers=3, chunks=5)
        )

        stats = pool.cache_stats()

        assert set(stats) == {"pool.buckets", "pool.chunks", "pool.allocation_tables"}
        assert stats["pool.buckets"].maxsize == 3
        assert stats["pool.chunks"].maxsize == 5
        assert stats["pool.allocation_tables"].maxsize == DEFAULT_LIMITS.allocation_tables

    def test_a_pool_built_without_limits_is_bounded_by_default_limits(self) -> None:
        store = LocalFsStore(Path("."))
        stats = Pool(store, "Pool", DirCache(store)).cache_stats()

        assert stats["pool.buckets"].maxsize == DEFAULT_LIMITS.bucket_readers
        assert stats["pool.chunks"].maxsize == DEFAULT_LIMITS.chunks

    def test_a_scan_bucket_cache_is_bounded_by_default(self) -> None:
        assert BucketReaderCache().maxsize == DEFAULT_LIMITS.bucket_readers


class TestBucketSize:
    async def test_the_size_of_the_resolved_generation_comes_from_the_directory_listing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / "Pool" / "0").mkdir(parents=True)
        (tmp_path / "Pool" / "0" / "0.buk").write_bytes(b"x" * 11)
        (tmp_path / "Pool" / "0" / "0.buk.2").write_bytes(b"x" * 22)
        store = LocalFsStore(tmp_path)
        pool = Pool(store, "Pool", DirCache(store))

        async def no_size(self: LocalFsStore, path: str) -> int:
            raise AssertionError("bucket_size must not stat the file")

        monkeypatch.setattr(LocalFsStore, "size", no_size)

        assert await pool.bucket_size(StreamId(0), BucketId(0)) == 22
        assert await pool.bucket_path(StreamId(0), BucketId(0)) == "Pool/0/0.buk.2"

    async def test_a_missing_bucket_raises_not_found(self, tmp_path: Path) -> None:
        (tmp_path / "Pool" / "0").mkdir(parents=True)
        store = LocalFsStore(tmp_path)

        with pytest.raises(NotFoundError, match="no file matches logical name"):
            await Pool(store, "Pool", DirCache(store)).bucket_size(StreamId(0), BucketId(0))


def test_ascending_runs_groups_consecutive_indices() -> None:
    assert _ascending_runs([]) == []
    assert _ascending_runs([0]) == [(0, 1)]
    assert _ascending_runs([0, 1, 2, 5, 6, 9]) == [(0, 3), (5, 2), (9, 1)]
