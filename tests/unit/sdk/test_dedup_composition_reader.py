"""Unit tests for ``synology_apm_repo.sdk.dedup.composition_reader``."""

from __future__ import annotations

import asyncio
import math
from collections import Counter
from collections.abc import AsyncGenerator, Callable
from pathlib import Path
from typing import cast

import pytest

from support.composition import composition_root
from support.fakes import faithful_to
from support.format_builders import (
    chunk_map_record_bytes,
    composition_header_bytes,
    record_head_bytes,
    zero_record,
)
from support.store_fakes import CountingStore
from synology_apm_repo.sdk.dedup import composition_reader
from synology_apm_repo.sdk.dedup.composition_reader import (
    _PAGE_SIZE,
    _SEARCH_PROBES,
    CompositionReader,
    CompositionRecord,
    _PageIndex,
)
from synology_apm_repo.sdk.errors import DataCorruptError, FormatError, UnsupportedVersionError
from synology_apm_repo.sdk.format.chunkmap import ChunkMapKind, parse_chunk_map_record
from synology_apm_repo.sdk.format.composition import CompositionStatus, RecordHead, chunk_map_array_offset
from synology_apm_repo.sdk.format.const import CHUNK_MAP_RECORD_LENGTH, SUB_FILE_SIZE
from synology_apm_repo.sdk.identifiers import SessionId, StreamId
from synology_apm_repo.sdk.storage.base import ObjectStore
from synology_apm_repo.sdk.storage.dircache import DirCache
from synology_apm_repo.sdk.storage.local import LocalFsStore


def _mapping_record(file_offset: int, addr_int: int, map_num: int, repeat: int = 0) -> bytes:
    return chunk_map_record_bytes(
        kind_value=ChunkMapKind.MAPPING.value,
        file_chunk_idx=file_offset >> 12,
        addr_int=addr_int,
        tail_u32=(map_num << 16) | repeat,
    )


def _write_composition_subfile(path: Path, records_bytes: bytes, *, is_sub_zero: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    prefix = composition_header_bytes() if is_sub_zero else b""
    path.write_bytes(prefix + records_bytes)


@pytest.fixture
def reader(tmp_path: Path) -> CompositionReader:
    store = LocalFsStore(tmp_path)
    return CompositionReader(composition_root(store, DirCache(store)), stream_id=StreamId(7), session_id=SessionId(3))


class TestReadAt:
    async def test_reads_within_a_single_subfile(self, tmp_path: Path, reader: CompositionReader) -> None:
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", b"hello world")
        assert await reader.read_at(64, 5) == b"hello"
        assert await reader.read_at(69, 6) == b" world"

    async def test_zero_length_read_returns_empty_without_touching_storage(self, reader: CompositionReader) -> None:
        # No sub-file exists: n=0 returns before any path resolution.
        assert await reader.read_at(64, 0) == b""

    async def test_truncated_subfile_raises_format_error(self, tmp_path: Path, reader: CompositionReader) -> None:
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", b"short")
        with pytest.raises(FormatError, match="composition sub-file"):
            await reader.read_at(64, 100)

    async def test_resolves_sequence_suffixed_subfile(self, tmp_path: Path, reader: CompositionReader) -> None:
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0.42", b"payload-data")
        assert await reader.read_at(64, 7) == b"payload"

    async def test_crosses_16mib_subfile_boundary(self, tmp_path: Path, reader: CompositionReader) -> None:
        sub0 = tmp_path / "Composition" / "7" / "3.com" / "c0"
        sub1 = tmp_path / "Composition" / "7" / "3.com" / "c1"
        sub0.parent.mkdir(parents=True)

        marker_end = b"TAIL0123"  # 8 bytes, ends exactly at the 16 MiB boundary
        with sub0.open("wb") as f:
            f.seek(SUB_FILE_SIZE - len(marker_end) - 1)
            f.write(b"\x00" + marker_end)  # sparse file; only the tail is materialized

        marker_start = b"HEAD4567"
        sub1.write_bytes(marker_start)

        result = await reader.read_at(SUB_FILE_SIZE - len(marker_end), len(marker_end) + len(marker_start))
        assert result == marker_end + marker_start


class TestVerifyHeader:
    async def test_valid_header(self, tmp_path: Path, reader: CompositionReader) -> None:
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", b"")
        header = await reader.verify_header()
        assert header.major == 1
        assert header.minor == 1

    async def test_wrong_sub_file_size_raises(self, tmp_path: Path, reader: CompositionReader) -> None:
        path = tmp_path / "Composition" / "7" / "3.com" / "c0"
        path.parent.mkdir(parents=True)
        path.write_bytes(composition_header_bytes(sub_file_size=1234))
        with pytest.raises(DataCorruptError, match="subFileSize"):
            await reader.verify_header()


class TestRecord:
    async def test_open_record_and_read_head_fields(self, tmp_path: Path, reader: CompositionReader) -> None:
        entries = _mapping_record(0, (1 << 56) | (0 << 16) | 0, map_num=1)
        record_bytes = record_head_bytes(status=0, map_num=1) + entries
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)

        record = await reader.record(64)
        assert record.map_num == 1
        assert record.attr_leng == 0

    async def test_missing_redundancy_bit_raises(self, tmp_path: Path, reader: CompositionReader) -> None:
        record_bytes = record_head_bytes(status=0, map_num=0, mode=0x0000)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        with pytest.raises(UnsupportedVersionError, match="RecordHead lacks the Redundancy mode bit"):
            await reader.record(64)

    async def test_a_given_head_is_used_without_reading_it(self, reader: CompositionReader) -> None:
        head = RecordHead(status=CompositionStatus.COMPLETE, map_num=3, map_crc=0, mode=0, attr_leng=0, attr_crc=0)
        record = await reader.record(64, record_head=head)  # no sub-file exists: any read would raise
        assert record.record_head is head


class TestRecordCache:
    """``record()`` goes through ``root.records``, the repo-wide record LRU
    every reader of one root shares."""

    async def test_readers_of_one_root_get_the_identical_record(self, tmp_path: Path) -> None:
        record_bytes = record_head_bytes(status=0, map_num=1) + _mapping_record(0, (1 << 56) | (0 << 16) | 0, 1)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        root = composition_root(LocalFsStore(tmp_path))

        first = await CompositionReader(root, StreamId(7), SessionId(3)).record(64)
        second = await CompositionReader(root, StreamId(7), SessionId(3)).record(64)

        assert first is second

    async def test_readers_of_separate_roots_get_separate_records(self, tmp_path: Path) -> None:
        record_bytes = record_head_bytes(status=0, map_num=1) + _mapping_record(0, (1 << 56) | (0 << 16) | 0, 1)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        store = LocalFsStore(tmp_path)

        first = await CompositionReader(composition_root(store), StreamId(7), SessionId(3)).record(64)
        second = await CompositionReader(composition_root(store), StreamId(7), SessionId(3)).record(64)

        assert first is not second

    async def test_concurrent_resolves_for_the_same_key_fetch_only_once(self, tmp_path: Path) -> None:
        record_bytes = record_head_bytes(status=0, map_num=1) + _mapping_record(0, (1 << 56) | (0 << 16) | 0, 1)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        counting_store = CountingStore(LocalFsStore(tmp_path))
        root = composition_root(counting_store)
        readers = [CompositionReader(root, StreamId(7), SessionId(3)) for _ in range(5)]

        results = await asyncio.gather(*(r.record(64) for r in readers))

        assert all(r is results[0] for r in results)
        # One RecordHead read for all five concurrent resolvers.
        assert counting_store.read_count == 1

    async def test_an_evicted_key_is_built_again(self, tmp_path: Path) -> None:
        """``record()``'s ``(stream_id, session_id, head_off)`` key takes
        part in the cache's LRU eviction (the LRU itself is tested in
        ``test_asynccache.py``)."""
        head = RecordHead(status=CompositionStatus.COMPLETE, map_num=0, map_crc=0, mode=0, attr_leng=0, attr_crc=0)
        root = composition_root(LocalFsStore(tmp_path), records=2)
        reader = CompositionReader(root, StreamId(7), SessionId(3))

        first = await reader.record(64, record_head=head)
        await reader.record(128, record_head=head)
        await reader.record(192, record_head=head)  # evicts (7, 3, 64), the oldest of 3 keys under records=2

        assert (StreamId(7), SessionId(3), 64) not in root.records
        assert await reader.record(64, record_head=head) is not first


def _fake_page(start_entry: int, count: int) -> bytes:
    """``count`` consecutive MAPPING records, 4096 bytes apart, starting at
    entry index ``start_entry``: an array's bytes for ``_ArrayReader``."""
    return b"".join(_mapping_record(i * 4096, addr_int=1, map_num=1) for i in range(start_entry, start_entry + count))


@faithful_to(CompositionReader)
class _ArrayReader:
    """A reader of a record at ``head_off=0`` whose chunk-map array holds
    ``page(start_entry, count)`` for any entries, under a root whose page
    cache holds ``pages`` pages. ``fetched`` collects every page each read
    covers, in read order; ``runs`` each read as ``(first page, pages)``.
    Each read yields once; ``rounds`` counts the reads that start with none
    in flight, so reads issued together count as one."""

    def __init__(self, page: Callable[[int, int], bytes] = _fake_page, *, pages: int = 128) -> None:
        self._page = page
        self.root = composition_root(cast(ObjectStore, object()), cast(DirCache, object()), pages=pages)
        self.stream_id = StreamId(7)
        self.session_id = SessionId(3)
        self.fetched: list[int] = []
        self.runs: list[tuple[int, int]] = []
        self.rounds = 0
        self._in_flight = 0

    def key(self, head_off: int) -> tuple[StreamId, SessionId, int]:
        return (self.stream_id, self.session_id, head_off)

    async def read_at(self, global_offset: int, n: int) -> bytes:
        first = (global_offset - chunk_map_array_offset(0)) // CHUNK_MAP_RECORD_LENGTH
        count = n // CHUNK_MAP_RECORD_LENGTH
        pages = range(first // _PAGE_SIZE, -(-(first + count) // _PAGE_SIZE))
        self.fetched.extend(pages)
        self.runs.append((pages.start, len(pages)))
        self.rounds += self._in_flight == 0
        self._in_flight += 1
        try:
            await asyncio.sleep(0)
        finally:
            self._in_flight -= 1
        return self._page(first, count)


def _record_over(reader: _ArrayReader, map_num: int, head_off: int = 0) -> CompositionRecord:
    """A record of ``map_num`` entries at ``head_off``, read through ``reader``."""
    return CompositionRecord(
        head_off=head_off,
        record_head=RecordHead(
            status=CompositionStatus.COMPLETE, map_num=map_num, map_crc=0, mode=0, attr_leng=0, attr_crc=0
        ),
        reader=cast(CompositionReader, reader),
    )


def _cached_pages(record: CompositionRecord) -> set[int]:
    """The pages of ``record`` its root's page cache holds."""
    return {key[3] for key in record.reader.root.pages if key[:3] == record.reader.key(record.head_off)}


def _paged_record(
    map_num: int, page: Callable[[int, int], bytes] = _fake_page, *, pages: int = 128
) -> tuple[CompositionRecord, list[int]]:
    """A record of ``map_num`` entries whose array holds ``page(start_entry,
    count)``; the list collects each page read, in read order."""
    reader = _ArrayReader(page, pages=pages)
    return _record_over(reader, map_num), reader.fetched


def _skewed_page(start_entry: int, count: int) -> bytes:
    """Like ``_fake_page`` for the first 90% of 200 pages' entries; the rest
    lie 1 GiB apart, so file offsets grow unevenly over the pages."""
    dense = 180 * _PAGE_SIZE
    return b"".join(
        _mapping_record(i * 4096 if i < dense else dense * 4096 + (i - dense) * 2**30, addr_int=1, map_num=1)
        for i in range(start_entry, start_entry + count)
    )


def _two_chunk_page(start_entry: int, count: int) -> bytes:
    """Like ``_fake_page``, but every entry covers two chunks with a
    one-chunk hole after it: entry ``i`` is ``[i * 12288, i * 12288 + 8192)``."""
    return b"".join(
        _mapping_record(i * 3 * 4096, addr_int=1, map_num=2) for i in range(start_entry, start_entry + count)
    )


@pytest.fixture
def searched(monkeypatch: pytest.MonkeyPatch) -> None:
    """No array is read whole: its pages are searched for."""
    monkeypatch.setattr(composition_reader, "_WHOLE_INDEX_PAGES", 0)


class TestLocateSearch:
    """``_locate`` finds the page holding a file offset in an array not read
    whole by searching between the pages already read, never
    by scanning the pages before it."""

    pytestmark = pytest.mark.usefixtures("searched")

    _PAGES = 200

    _ROUNDS = math.ceil(math.log(_PAGES, _SEARCH_PROBES)) + 1

    @pytest.mark.parametrize("target_entry", [0, 1, 2047, 2048, 100 * 2048 + 7, 199 * 2048, 200 * 2048 - 1])
    async def test_a_cold_locate_takes_log_rounds_of_pages_read_at_once(self, target_entry: int) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        page_idx, idx_in_page = await record._locate(target_entry * 4096 + 1)

        assert (page_idx, idx_in_page) == divmod(target_entry, _PAGE_SIZE)
        assert reader.rounds <= self._ROUNDS
        assert len(reader.fetched) <= reader.rounds * _SEARCH_PROBES

    @pytest.mark.parametrize("target_entry", [5, 179 * 2048 + 3, 180 * 2048, 190 * 2048 + 1000, 200 * 2048 - 1])
    async def test_unevenly_spread_offsets_take_no_more_rounds(self, target_entry: int) -> None:
        reader = _ArrayReader(_skewed_page)
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)
        await record.extent()  # reads the first and last pages
        offset = parse_chunk_map_record(_skewed_page(target_entry, 1)).file_offset
        reader.rounds = 0

        assert await record._locate(offset) == divmod(target_entry, _PAGE_SIZE)
        assert reader.rounds <= self._ROUNDS

    async def test_evenly_spread_offsets_are_found_in_one_round(self) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)
        await record.extent()  # reads the first and last pages
        reader.rounds = 0

        assert (await record._locate(123 * _PAGE_SIZE * 4096))[0] == 123
        assert reader.rounds == 1

    async def test_an_offset_past_the_last_entry_locates_nothing(self) -> None:
        record, _ = _paged_record(3 * _PAGE_SIZE + 1)
        assert await record._locate(3 * _PAGE_SIZE * 4096 + 4096) == (record._page_count, 0)
        assert [e async for e in record.entries(start=10**15)] == []

    async def test_a_short_last_page_is_located(self) -> None:
        record, _ = _paged_record(3 * _PAGE_SIZE + 1)
        assert await record._locate(3 * _PAGE_SIZE * 4096) == (3, 0)

    async def test_an_offset_in_a_hole_locates_the_entry_after_it(self) -> None:
        record, _ = _paged_record(3 * _PAGE_SIZE, _two_chunk_page)
        # Entry 2047 (page 0's last) covers [2047 * 12288, +8192); the hole after it ends at page 1's first entry.
        hole = 2047 * 12288 + 8192

        assert await record._locate(hole) == (1, 0)
        assert [e.file_offset async for e in record.entries(hole, hole + 4096)] == []
        assert [e.file_offset async for e in record.entries(hole, hole + 4097)] == [2048 * 12288]

    async def test_pages_read_out_of_order_bound_later_searches(self) -> None:
        record, fetched = _paged_record(self._PAGES * _PAGE_SIZE)
        for page_idx in (150, 3, 77, 151):
            await record._get_page(page_idx)
        fetched.clear()

        # Between pages 150 and 151, and inside 77: no read but the target page.
        assert await record._locate(151 * _PAGE_SIZE * 4096) == (151, 0)
        assert await record._locate(77 * _PAGE_SIZE * 4096 + 4096) == (77, 1)
        assert fetched == []
        assert (await record._locate(76 * _PAGE_SIZE * 4096))[0] == 76
        assert fetched[-1] == 76
        assert all(3 < page_idx < 77 for page_idx in fetched)


class TestReadAhead:
    """A walk reads the pages after its first in runs, one read each,
    doubling up to ``_RUN_PAGES`` and cut where its end is."""

    pytestmark = pytest.mark.usefixtures("searched")

    _PAGES = 200

    async def test_a_long_walk_reads_pages_in_growing_runs(self) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        offsets = [e.file_offset async for e in record.entries()]

        assert offsets == [i * 4096 for i in range(self._PAGES * _PAGE_SIZE)]
        assert [pages for _, pages in reader.runs] == [1, 2, 4, 8, 16, 32, 64, 64, 9]

    async def test_a_bounded_walk_reads_no_page_past_its_end(self) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)
        start, end = 10 * _PAGE_SIZE * 4096, 13 * _PAGE_SIZE * 4096 + 4096
        await record._get_page(10)
        reader.runs.clear()

        walked = [e async for e in record.entries(start, end)]

        assert len(walked) == 3 * _PAGE_SIZE + 1
        assert reader.runs == [(11, 1), (12, 2)]

    async def test_the_next_run_is_read_while_a_page_is_handed(self) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, 4 * _PAGE_SIZE)
        walk = record.entries()
        assert isinstance(walk, AsyncGenerator)

        await anext(walk)
        assert reader.runs == [(0, 1)]
        for _ in range(100):
            if len(reader.runs) > 1:
                break
            await asyncio.sleep(0)

        assert reader.runs == [(0, 1), (1, 2)]
        await walk.aclose()


class TestWholeIndex:
    """An array of at most ``root.whole_index_pages`` pages is read whole by
    its first search, so no later lookup searches; a larger one is searched."""

    _PAGES = 200
    _CACHE = 2 * _PAGES
    """A page cache holding two arrays: each is read whole."""

    async def test_scattered_lookups_cost_one_read(self) -> None:
        reader = _ArrayReader(pages=self._CACHE)
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        for page_idx in (150, 3, 77, 199, 0, 120):
            assert (await record._locate(page_idx * _PAGE_SIZE * 4096 + 4096))[0] == page_idx

        assert reader.runs == [(0, self._PAGES)]
        assert _cached_pages(record) == set(range(self._PAGES))

    async def test_concurrent_first_lookups_share_one_read(self) -> None:
        reader = _ArrayReader(pages=self._CACHE)
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        found = await asyncio.gather(*(record._locate(p * _PAGE_SIZE * 4096 + 4096) for p in (10, 90, 170)))

        assert [page_idx for page_idx, _ in found] == [10, 90, 170]
        assert len(reader.runs) == 1

    async def test_only_the_pages_not_yet_known_are_read(self) -> None:
        reader = _ArrayReader(pages=self._CACHE)
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)
        await record.extent()  # reads the first and last pages
        reader.runs.clear()

        await record._locate(100 * _PAGE_SIZE * 4096 + 1)

        assert reader.runs == [(1, self._PAGES - 2)]

    async def test_an_array_over_the_limit_is_searched(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(composition_reader, "_WHOLE_INDEX_PAGES", self._PAGES - 1)
        reader = _ArrayReader(pages=self._CACHE)
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        await record._locate(100 * _PAGE_SIZE * 4096 + 1)

        assert all(pages == 1 for _, pages in reader.runs)

    async def test_an_array_over_half_the_page_cache_is_searched(self) -> None:
        reader = _ArrayReader(pages=self._CACHE - 2)
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        await record._locate(100 * _PAGE_SIZE * 4096 + 1)

        assert all(pages == 1 for _, pages in reader.runs)

    async def test_an_array_read_whole_evicts_the_pages_least_recently_used(self) -> None:
        reader = _ArrayReader(pages=self._CACHE)
        older, newer, last = (
            _record_over(reader, self._PAGES * _PAGE_SIZE, head_off) for head_off in (0, 1 << 30, 2 << 30)
        )
        await older._index_all_pages()
        await newer._index_all_pages()
        await older._get_page(0)  # used again: the least recently used are now older's other pages

        await last._locate(100 * _PAGE_SIZE * 4096 + 1)

        assert _cached_pages(last) == set(range(self._PAGES))
        assert _cached_pages(older) == {0}
        assert len(_cached_pages(newer)) == self._PAGES - 1

    async def test_extent_reads_only_the_first_and_last_pages(self) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        await record.extent()

        assert reader.runs == [(0, 1), (self._PAGES - 1, 1)]

    async def test_a_failed_read_is_retried_by_the_next_lookup(self) -> None:
        failures = [OSError("synthetic")]

        def page(start_entry: int, count: int) -> bytes:
            if failures:
                raise failures.pop()
            return _fake_page(start_entry, count)

        reader = _ArrayReader(page, pages=self._CACHE)
        record = _record_over(reader, self._PAGES * _PAGE_SIZE)

        with pytest.raises(OSError, match="synthetic"):
            await record._locate(4096 * _PAGE_SIZE * 50)
        assert (await record._locate(4096 * _PAGE_SIZE * 50 + 1))[0] == 50
        assert len(reader.runs) == 2


class TestPageIndex:
    def test_a_page_out_of_file_offset_order_is_a_format_error(self) -> None:
        index = _PageIndex()
        index.note(0, (0, 100))
        index.note(2, (200, 300))
        for bad in [(250, 350), (150, 120), (0, 50)]:
            with pytest.raises(FormatError, match="out of file-offset order"):
                index.note(1, bad)
        index.note(1, (100, 200))
        assert index.span(1) == (100, 200)
        assert index.bracket(150, 3) == (1, 1)
        assert index.bracket(300, 3) == (3, 3)

    def test_a_noted_span_is_replaced_within_the_order(self) -> None:
        index = _PageIndex()
        index.note(0, (0, 100))
        index.note(1, (100, 200))
        index.note(1, (100, 190))
        assert index.span(1) == (100, 190)
        with pytest.raises(FormatError, match="out of file-offset order"):
            index.note(0, (0, 250))


class TestPageCache:
    """``root.pages`` is a bounded LRU of page bytes shared by every record,
    beside each record's never-evicted page index: eviction only costs a
    re-fetch, never ``_locate()``/``entries()`` correctness."""

    def _record(self) -> tuple[CompositionRecord, _ArrayReader]:
        reader = _ArrayReader(pages=2)
        return _record_over(reader, 2 * 2048 + 5), reader

    async def test_evicted_page_is_dropped_but_its_end_offset_survives(self) -> None:
        record, reader = self._record()

        await record._get_page(0)
        await record._get_page(1)
        await record._get_page(2)  # pages=2: evicts page 0 (oldest)

        assert _cached_pages(record) == {1, 2}
        assert record._index.span(0) == (0, 2048 * 4096)
        assert Counter(reader.fetched) == {0: 1, 1: 1, 2: 1}

    async def test_locate_finds_a_later_page_without_touching_an_evicted_earlier_one(self) -> None:
        record, reader = self._record()
        await record._get_page(0)
        await record._get_page(1)
        await record._get_page(2)  # evicts page 0

        # Entry 4097 = page 2, index 1.
        assert await record._locate(4097 * 4096) == (2, 1)
        assert Counter(reader.fetched)[0] == 1

    async def test_entries_transparently_refetches_an_evicted_page_with_correct_content(self) -> None:
        record, reader = self._record()
        await record._get_page(0)
        await record._get_page(1)
        await record._get_page(2)  # evicts page 0

        # Entry index 1 (of the now-evicted page 0) covers [4096, 8192).
        result = [e async for e in record.entries(start=4096, end=8192)]
        assert [e.file_offset for e in result] == [4096]
        assert Counter(reader.fetched)[0] == 2

    async def test_a_page_read_while_its_run_is_being_read_shares_that_read(self) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, 3 * 2048)

        run = asyncio.ensure_future(record._read_pages(0, 3))
        await asyncio.sleep(0)  # the run's read is in flight
        page, _ = await record._get_page(1)

        assert await run == _fake_page(0, 3 * 2048)
        assert page == _fake_page(2048, 2048)
        assert reader.runs == [(0, 3)]

    async def test_a_run_waits_for_a_page_being_read_and_reads_only_the_rest(self) -> None:
        reader = _ArrayReader()
        record = _record_over(reader, 3 * 2048)

        page = asyncio.ensure_future(record._get_page(1))
        await asyncio.sleep(0)  # page 1's read is in flight

        assert await record._read_pages(0, 3) == _fake_page(0, 3 * 2048)
        await page
        assert sorted(reader.runs) == [(0, 1), (1, 1), (2, 1)]

    async def test_records_share_one_bound(self) -> None:
        reader = _ArrayReader(pages=2)
        first = _record_over(reader, 2 * 2048)
        second = _record_over(reader, 2 * 2048, 1 << 20)

        await first._get_page(0)
        await first._get_page(1)
        await second._get_page(0)  # evicts the first record's page 0

        assert len(reader.root.pages) == 2
        assert _cached_pages(first) == {1}
        assert _cached_pages(second) == {0}


def _array_record(map_num: int, array: bytes) -> tuple[CompositionRecord, _ArrayReader]:
    """A record over ``array`` at ``head_off=0``, beside a reader
    that collects every read."""
    reader = _ArrayReader()
    head = _record_over(reader, map_num).record_head
    return CompositionRecord.repaired(0, head, cast(CompositionReader, reader), array), reader


class TestOverAnArray:
    """A record given ``array`` takes every page from it: it reads and
    caches nothing."""

    _MAP_NUM = 2 * 2048 + 5  # three pages

    async def test_the_record_reads_and_caches_nothing(self) -> None:
        record, reader = _array_record(self._MAP_NUM, _fake_page(1, self._MAP_NUM))

        entries = [e.file_offset async for e in record.entries()]
        assert await record._locate(4096 * 2049) == (1, 0)

        assert entries == [i * 4096 for i in range(1, self._MAP_NUM + 1)]
        assert await record.extent() == (4096, (self._MAP_NUM + 1) * 4096)
        assert reader.fetched == []
        assert len(reader.root.pages) == 0

    def test_an_array_of_the_wrong_length_raises(self) -> None:
        with pytest.raises(FormatError, match="chunk-map array is"):
            _array_record(self._MAP_NUM, _fake_page(0, self._MAP_NUM - 1))

    def test_an_array_out_of_file_offset_order_raises(self) -> None:
        array = _fake_page(0, self._MAP_NUM)
        with pytest.raises(FormatError, match="out of file-offset order"):
            _array_record(self._MAP_NUM, array[2048 * 20 : 4096 * 20] + array[: 2048 * 20] + array[4096 * 20 :])


class TestPrimePages:
    """``prime_pages`` indexes every page of an array the caller already
    read and caches the window's pages."""

    _MAP_NUM = 2 * 2048 + 5  # three pages

    def _record(self, *, pages: int) -> tuple[CompositionRecord, _ArrayReader]:
        reader = _ArrayReader(pages=pages)
        return _record_over(reader, self._MAP_NUM), reader

    async def test_a_primed_record_walks_with_no_fetch(self) -> None:
        record, reader = self._record(pages=8)
        record.prime_pages(_fake_page(0, self._MAP_NUM), 0, self._MAP_NUM * 4096)

        entries = [e async for e in record.entries(start=4097 * 4096)]

        assert len(entries) == self._MAP_NUM - 4097
        assert Counter(reader.fetched) == {}

    async def test_primed_pages_evict_the_least_recently_used(self) -> None:
        record, _ = self._record(pages=2)
        await record._get_page(0)

        record.prime_pages(_fake_page(0, self._MAP_NUM), 0, self._MAP_NUM * 4096)

        assert _cached_pages(record) == {1, 2}

    async def test_only_pages_overlapping_the_window_are_cached(self) -> None:
        record, reader = self._record(pages=8)
        window_start = 2048 * 4096  # page 1's first entry

        record.prime_pages(_fake_page(0, self._MAP_NUM), window_start, window_start + 4096)

        assert _cached_pages(record) == {1}
        assert [e.file_offset async for e in record.entries(window_start, window_start + 4096)] == [window_start]
        assert Counter(reader.fetched) == {}

    async def test_a_primed_record_locates_an_uncached_page_by_reading_only_it(self) -> None:
        record, reader = self._record(pages=8)
        record.prime_pages(_fake_page(0, self._MAP_NUM), 0, 4096)  # caches page 0 only

        assert await record._locate(2 * 2048 * 4096 + 4096) == (2, 1)
        assert Counter(reader.fetched) == {2: 1}

    def test_an_array_of_the_wrong_length_raises(self) -> None:
        record, _ = self._record(pages=8)
        with pytest.raises(FormatError, match="chunk-map array is"):
            record.prime_pages(_fake_page(0, self._MAP_NUM - 1), 0, self._MAP_NUM * 4096)


class TestEntries:
    def _build_multi_entry_record(self, tmp_path: Path, reader: CompositionReader) -> None:
        # MAPPING [0,8192), MAPPING [8192,16384), ZERO [16384,20480),
        # HOLE (no entry) [20480,24576), MAPPING [24576,28672).
        addr0 = (1 << 56) | (10 << 16) | 0
        addr1 = (1 << 56) | (11 << 16) | 0
        addr4 = (1 << 56) | (12 << 16) | 0
        entries = (
            _mapping_record(0, addr0, map_num=2)
            + _mapping_record(8192, addr1, map_num=2)
            + zero_record(16384, zero_num=1)
            + _mapping_record(24576, addr4, map_num=1)
        )
        record_bytes = record_head_bytes(status=0, map_num=4) + entries
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)

    async def test_full_sequential_iteration(self, tmp_path: Path, reader: CompositionReader) -> None:
        self._build_multi_entry_record(tmp_path, reader)
        record = await reader.record(64)
        entries = [e async for e in record.entries()]
        assert len(entries) == 4
        assert entries[0].kind is ChunkMapKind.MAPPING
        assert entries[0].file_offset == 0
        assert entries[2].kind is ChunkMapKind.ZERO
        assert entries[2].file_offset == 16384
        assert entries[3].file_offset == 24576

    @pytest.mark.parametrize(
        ("start", "expected_count", "expected_first_offset"),
        [
            pytest.param(8192, 3, 8192, id="exactly_at_an_entry_boundary"),
            # Inside the [8192,16384) entry: the entry itself, not skipped.
            pytest.param(9000, 3, 8192, id="in_the_middle_of_an_entry"),
            # Inside the [20480,24576) hole.
            pytest.param(22000, 1, 24576, id="inside_a_hole_lands_on_next_entry"),
        ],
    )
    async def test_entries_from_a_start_offset(
        self,
        tmp_path: Path,
        reader: CompositionReader,
        start: int,
        expected_count: int,
        expected_first_offset: int,
    ) -> None:
        self._build_multi_entry_record(tmp_path, reader)
        record = await reader.record(64)
        entries = [e async for e in record.entries(start=start)]
        assert len(entries) == expected_count
        assert entries[0].file_offset == expected_first_offset

    async def test_end_excludes_entries_starting_at_or_after_it(
        self, tmp_path: Path, reader: CompositionReader
    ) -> None:
        self._build_multi_entry_record(tmp_path, reader)
        record = await reader.record(64)
        entries = [e async for e in record.entries(end=16384)]
        assert len(entries) == 2
        assert entries[-1].file_offset == 8192

    async def test_start_and_end_bound_a_middle_range(self, tmp_path: Path, reader: CompositionReader) -> None:
        self._build_multi_entry_record(tmp_path, reader)
        record = await reader.record(64)
        entries = [e async for e in record.entries(start=9000, end=17000)]
        assert [e.file_offset for e in entries] == [8192, 16384]

    async def test_start_past_every_entry_yields_nothing(self, tmp_path: Path, reader: CompositionReader) -> None:
        self._build_multi_entry_record(tmp_path, reader)
        record = await reader.record(64)
        entries = [e async for e in record.entries(start=999_999)]
        assert entries == []

    async def test_zero_map_num_yields_nothing(self, tmp_path: Path, reader: CompositionReader) -> None:
        record_bytes = record_head_bytes(status=0, map_num=0)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        record = await reader.record(64)
        assert [e async for e in record.entries()] == []

    async def test_locating_the_last_entry_of_a_page_reads_that_page_once(self, tmp_path: Path) -> None:
        # 1000 one-chunk MAPPING entries, all within one page (_PAGE_SIZE=2048).
        n = 1000
        parts = []
        for i in range(n):
            addr = (1 << 56) | (i << 16) | 0
            parts.append(_mapping_record(i * 4096, addr, map_num=1))
        record_bytes = record_head_bytes(status=0, map_num=n) + b"".join(parts)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)

        counting_store = CountingStore(LocalFsStore(tmp_path))
        counting_reader = CompositionReader(
            composition_root(counting_store, DirCache(counting_store)), StreamId(7), SessionId(3)
        )
        record = await counting_reader.record(64)
        target_offset = (n - 1) * 4096

        reads_before = counting_store.read_count
        entries = [e async for e in record.entries(start=target_offset)]
        reads_after = counting_store.read_count

        assert len(entries) == 1
        assert entries[0].file_offset == target_offset
        assert reads_after - reads_before == 1

    async def test_page_boundary_is_crossed_transparently(self, tmp_path: Path) -> None:
        # 2500 entries span pages 0 and 1 (_PAGE_SIZE=2048).
        n = 2500
        parts = []
        for i in range(n):
            addr = (1 << 56) | (i << 16) | 0
            parts.append(_mapping_record(i * 4096, addr, map_num=1))
        record_bytes = record_head_bytes(status=0, map_num=n) + b"".join(parts)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)

        store = LocalFsStore(tmp_path)
        reader = CompositionReader(composition_root(store, DirCache(store)), StreamId(7), SessionId(3))
        record = await reader.record(64)

        # Inside page 1 (entries 2048..2499).
        start_offset = 2200 * 4096
        entries = [e async for e in record.entries(start=start_offset)]
        assert len(entries) == n - 2200
        assert entries[0].file_offset == start_offset
        assert entries[-1].file_offset == (n - 1) * 4096

        full = [e async for e in record.entries()]
        assert len(full) == n
        assert full[-1].file_offset == (n - 1) * 4096
        assert full[2048].file_offset == 2048 * 4096  # first entry of page 1

    async def test_second_lookup_in_an_already_cached_page_does_no_further_io(self, tmp_path: Path) -> None:
        n = 500  # comfortably within one page
        parts = []
        for i in range(n):
            addr = (1 << 56) | (i << 16) | 0
            parts.append(_mapping_record(i * 4096, addr, map_num=1))
        record_bytes = record_head_bytes(status=0, map_num=n) + b"".join(parts)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)

        counting_store = CountingStore(LocalFsStore(tmp_path))
        counting_reader = CompositionReader(
            composition_root(counting_store, DirCache(counting_store)), StreamId(7), SessionId(3)
        )
        record = await counting_reader.record(64)

        first = [e async for e in record.entries(start=100 * 4096)]
        assert len(first) == n - 100

        reads_before = counting_store.read_count
        second = [e async for e in record.entries(start=250 * 4096)]
        reads_after = counting_store.read_count

        assert len(second) == n - 250
        assert reads_after == reads_before


class TestExtent:
    """``CompositionRecord.extent()`` -- needed by PC/PS disk fragments,
    whose ``file_meta.file_size`` is the whole disk's capacity, not the
    fragment's length."""

    async def test_empty_record_is_zero_to_zero(self, tmp_path: Path, reader: CompositionReader) -> None:
        record_bytes = record_head_bytes(status=0, map_num=0)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        record = await reader.record(64)
        assert await record.extent() == (0, 0)

    async def test_single_entry_extent_matches_its_own_span(self, tmp_path: Path, reader: CompositionReader) -> None:
        # A fragment starting 4 chunks into the disk (file_offset is
        # always chunk-aligned).
        addr = (1 << 56) | (10 << 16) | 0
        entries = _mapping_record(16384, addr, map_num=1)
        record_bytes = record_head_bytes(status=0, map_num=1) + entries
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        record = await reader.record(64)
        assert await record.extent() == (16384, 16384 + 4096)

    async def test_multi_entry_extent_spans_first_to_last_ignoring_the_gap(
        self, tmp_path: Path, reader: CompositionReader
    ) -> None:
        # TestEntries._build_multi_entry_record's layout, HOLE at [20480,24576) included.
        addr0 = (1 << 56) | (10 << 16) | 0
        addr1 = (1 << 56) | (11 << 16) | 0
        addr4 = (1 << 56) | (12 << 16) | 0
        entries = (
            _mapping_record(0, addr0, map_num=2)
            + _mapping_record(8192, addr1, map_num=2)
            + zero_record(16384, zero_num=1)
            + _mapping_record(24576, addr4, map_num=1)
        )
        record_bytes = record_head_bytes(status=0, map_num=4) + entries
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)
        record = await reader.record(64)
        assert await record.extent() == (0, 28672)

    async def test_extent_of_a_multi_page_record_only_reads_first_and_last_pages(self, tmp_path: Path) -> None:
        # 2500 entries span pages 0 and 1 (_PAGE_SIZE=2048).
        n = 2500
        parts = []
        for i in range(n):
            addr = (1 << 56) | (i << 16) | 0
            parts.append(_mapping_record(i * 4096, addr, map_num=1))
        record_bytes = record_head_bytes(status=0, map_num=n) + b"".join(parts)
        _write_composition_subfile(tmp_path / "Composition" / "7" / "3.com" / "c0", record_bytes)

        counting_store = CountingStore(LocalFsStore(tmp_path))
        counting_reader = CompositionReader(
            composition_root(counting_store, DirCache(counting_store)), StreamId(7), SessionId(3)
        )
        record = await counting_reader.record(64)

        reads_before = counting_store.read_count
        extent = await record.extent()
        reads_after = counting_store.read_count

        assert extent == (0, n * 4096)
        assert reads_after - reads_before == 2  # first page + last page, nothing in between
