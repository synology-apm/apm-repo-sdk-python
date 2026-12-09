"""``units.base.ContentSource.read_into``'s contract, and
``RandomAccessContent``'s, checked against every implementation over the same
logical content (``_EXPECTED``):

- ``[0, 8192)``: two mapped chunks (``0xA1``, ``0xA2``);
- ``[8192, 12288)``: a ``ZERO`` record;
- ``[12288, 16384)``: a mapped chunk (``0xA3``);
- ``[16384, 20480)``: past the composition's last record (a hole).

The dedup-backed implementations read it from one synthetic composition; the
others hold the same bytes. A guest file (``GuestFile``) needs a file system to
hold it: ``test_units_volumes_tree.py`` reads it from the ``tiny_*`` images.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from support.composition import composition_root
from support.format_builders import mapping_record, zero_record
from support.repo_builders import write_bucket, write_composition_entries
from synology_apm_repo.sdk.asynccache import Admit
from synology_apm_repo.sdk.dedup.composition_reader import CompositionReader
from synology_apm_repo.sdk.dedup.dedup_file import ByteRangeView, DedupFile
from synology_apm_repo.sdk.dedup.pool import Pool
from synology_apm_repo.sdk.identifiers import SessionId, StreamId
from synology_apm_repo.sdk.storage.dircache import DirCache
from synology_apm_repo.sdk.storage.local import LocalFsStore
from synology_apm_repo.sdk.units.base import ContentSource, RandomAccessContent
from synology_apm_repo.sdk.units.content.local_file import LocalFileContentSource
from synology_apm_repo.sdk.units.content.pcps_disk import DiskFragment, VirtualDiskContentSource
from synology_apm_repo.sdk.units.content.saas_artifact import LazyArtifact

_CHUNK = 4096
_CHUNKS = [bytes([0xA1]) * _CHUNK, bytes([0xA2]) * _CHUNK, bytes([0xA3]) * _CHUNK]
_EXPECTED = _CHUNKS[0] + _CHUNKS[1] + bytes(_CHUNK) + _CHUNKS[2] + bytes(_CHUNK)
_DATA_RANGES = [(0, 2 * _CHUNK), (3 * _CHUNK, _CHUNK)]
_VIEW_START, _VIEW_LEN = 4000, 10000


def _dedup_file(root: Path) -> DedupFile:
    entries = mapping_record(0, 0, 0, map_num=2) + zero_record(2 * _CHUNK, zero_num=1)
    entries += mapping_record(3 * _CHUNK, 0, 2, map_num=1)
    write_composition_entries(root / "Composition", entries, stream_id=10, session_id=1)
    write_bucket(root / "Pool" / "0" / "0.buk", _CHUNKS)
    store = LocalFsStore(root)
    dir_cache = DirCache(store)
    reader = CompositionReader(composition_root(store, dir_cache), StreamId(10), SessionId(1))
    return DedupFile(reader, Pool(store, "Pool", dir_cache), 64, size=len(_EXPECTED))


def _virtual_disk(root: Path) -> VirtualDiskContentSource:
    file = _dedup_file(root)
    fragments = [
        DiskFragment(fid=1, start=0, end=2 * _CHUNK, dedup_file=file, src_file_path="D(x)O(0)S(0).img"),
        DiskFragment(fid=2, start=3 * _CHUNK, end=4 * _CHUNK, dedup_file=file, src_file_path="D(x)O(12288)S(0).img"),
    ]
    return VirtualDiskContentSource(size=len(_EXPECTED), fragments=fragments)


async def _local_file(root: Path) -> LocalFileContentSource:
    (root / "plain.bin").write_bytes(_EXPECTED)
    return await LocalFileContentSource.create(LocalFsStore(root), "plain.bin", None)


async def _built(_: Admit) -> bytes:
    return _EXPECTED


_Case = tuple[ContentSource, bytes, list[tuple[int, int]] | None]


async def _case(kind: str, root: Path) -> _Case:
    """``(content, its bytes, its data ranges or None if it is not RandomAccessContent)``."""
    if kind == "dedup-file":
        return _dedup_file(root), _EXPECTED, _DATA_RANGES
    if kind == "byte-range-view":
        view = ByteRangeView(_dedup_file(root), _VIEW_START, _VIEW_LEN)
        return view, _EXPECTED[_VIEW_START : _VIEW_START + _VIEW_LEN], [(0, 4192), (8288, 1712)]
    if kind == "virtual-disk":
        return _virtual_disk(root), _EXPECTED, _DATA_RANGES
    if kind == "local-file":
        return await _local_file(root), _EXPECTED, None
    assert kind == "lazy-artifact"
    return LazyArtifact(_built), _EXPECTED, None


_KINDS = ["dedup-file", "byte-range-view", "virtual-disk", "local-file", "lazy-artifact"]


@pytest.fixture(params=_KINDS)
async def case(request: pytest.FixtureRequest, tmp_path: Path) -> _Case:
    return await _case(request.param, tmp_path)


async def _concat(
    blocks: AsyncIterator[tuple[int, memoryview]] | AsyncIterator[tuple[int, bytes | bytearray]],
) -> bytes:
    out = bytearray()
    async for pos, block in blocks:
        assert pos == len(out)
        out += block
    return bytes(out)


async def test_read_into_a_dirty_buffer_writes_every_byte_zeros_included(case: _Case) -> None:
    content, expected, _ = case
    buf = bytearray(b"\xaa" * len(expected))
    assert await content.read_into(0, buf) == len(expected)
    assert buf == expected


@pytest.mark.parametrize(("offset", "length"), [(0, 1), (4095, 2), (8000, 5000), (9000, 100), (-3, 10), (0, 0)])
async def test_read_into_fills_the_range_and_counts_short_only_at_eof(case: _Case, offset: int, length: int) -> None:
    content, expected, _ = case
    if offset < 0:
        offset += len(expected)
    buf = bytearray(b"\xaa" * length)
    n = await content.read_into(offset, buf)
    want = expected[offset : offset + length]
    assert n == len(want)
    assert buf[:n] == want
    assert buf[n:] == b"\xaa" * (length - n)


async def test_read_into_at_or_past_eof_reads_nothing(case: _Case) -> None:
    content, expected, _ = case
    buf = bytearray(8)
    assert await content.read_into(len(expected), buf) == 0
    assert await content.read_into(len(expected) + 100, buf) == 0


async def test_read_into_agrees_with_read(case: _Case) -> None:
    content, _, _ = case
    buf = bytearray(5000)
    n = await content.read_into(3000, buf)
    assert bytes(buf[:n]) == bytes(await content.read(3000, 5000))


async def test_read_into_rejects_a_negative_offset_and_a_readonly_buffer(case: _Case) -> None:
    content, _, _ = case
    with pytest.raises(ValueError, match="non-negative"):
        await content.read_into(-1, bytearray(4))
    with pytest.raises(TypeError, match="writable"):
        await content.read_into(0, bytes(4))


@pytest.mark.parametrize("block", [1000, 5000, 1 << 20])
async def test_views_and_stream_concatenate_to_the_whole_content(case: _Case, block: int) -> None:
    content, expected, _ = case
    assert await _concat(content.views(block)) == expected
    assert await _concat(content.stream(block)) == expected


async def test_only_the_dedup_backed_contents_are_random_access(case: _Case) -> None:
    content, _, ranges = case
    assert isinstance(content, RandomAccessContent) == (ranges is not None)


async def test_data_ranges_cover_every_non_zero_byte(case: _Case) -> None:
    content, expected, ranges = case
    if not isinstance(content, RandomAccessContent):
        pytest.skip("not RandomAccessContent")
    got = await content.data_ranges(0, len(expected))
    assert got == ranges
    covered = bytearray(len(expected))
    for start, length in got:
        covered[start : start + length] = expected[start : start + length]
    assert covered == expected
    assert await content.data_ranges(100, 100) == []


async def test_read_ranges_fills_each_buffer_in_any_order_empty_ones_included(case: _Case) -> None:
    content, expected, _ = case
    if not isinstance(content, RandomAccessContent):
        pytest.skip("not RandomAccessContent")
    ranges = [(9850, len(expected) - 9850), (50, 10), (300, 0), (4050, 5000), (70, 20)]
    bufs = [bytearray(b"\xaa" * length) for _, length in ranges]
    await content.read_ranges([(offset, buf) for (offset, _), buf in zip(ranges, bufs, strict=True)])
    assert bufs == [expected[offset : offset + length] for offset, length in ranges]


async def test_read_ranges_fills_slices_of_one_buffer(case: _Case) -> None:
    content, expected, _ = case
    if not isinstance(content, RandomAccessContent):
        pytest.skip("not RandomAccessContent")
    buf = bytearray(b"\xaa" * 100)
    view = memoryview(buf)
    await content.read_ranges([(5000, view[60:100]), (10, view[0:20])])
    assert buf == expected[10:30] + b"\xaa" * 40 + expected[5000:5040]


async def test_read_ranges_far_apart_each_read_from_their_own_records(tmp_path: Path) -> None:
    # Chunk records 100 and 200 chunks apart, a ZERO record and holes between: parts
    # that far apart are planned apart (dedup_file._PLAN_SEEK_GAP), each found anew.
    entries = mapping_record(0, 0, 0, map_num=1) + zero_record(100 * _CHUNK, zero_num=1)
    entries += mapping_record(200 * _CHUNK, 0, 1, map_num=2)
    write_composition_entries(tmp_path / "Composition", entries, stream_id=10, session_id=1)
    write_bucket(tmp_path / "Pool" / "0" / "0.buk", _CHUNKS)
    store = LocalFsStore(tmp_path)
    dir_cache = DirCache(store)
    reader = CompositionReader(composition_root(store, dir_cache), StreamId(10), SessionId(1))
    size = 203 * _CHUNK
    file = DedupFile(reader, Pool(store, "Pool", dir_cache), 64, size=size)
    expected = bytearray(size)
    expected[0:_CHUNK] = _CHUNKS[0]
    expected[200 * _CHUNK : 202 * _CHUNK] = _CHUNKS[1] + _CHUNKS[2]
    ranges = [(201 * _CHUNK - 10, 20), (10, 100), (50 * _CHUNK, 8), (100 * _CHUNK - 4, 8), (202 * _CHUNK, _CHUNK)]
    bufs = [bytearray(b"\xaa" * length) for _, length in ranges]
    await file.read_ranges([(offset, buf) for (offset, _), buf in zip(ranges, bufs, strict=True)])
    assert bufs == [expected[offset : offset + length] for offset, length in ranges]


async def test_read_ranges_rejects_a_read_outside_the_content_or_a_read_only_buffer(case: _Case) -> None:
    content, expected, _ = case
    if not isinstance(content, RandomAccessContent):
        pytest.skip("not RandomAccessContent")
    with pytest.raises(ValueError, match="not inside"):
        await content.read_ranges([(0, bytearray(10)), (len(expected) - 5, bytearray(10))])
    with pytest.raises(ValueError, match="not inside"):
        await content.read_ranges([(-1, bytearray(1))])
    with pytest.raises(TypeError, match="writable buffer"):
        await content.read_ranges([(0, b"0123")])
