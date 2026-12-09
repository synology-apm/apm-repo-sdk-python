"""``UsedRangesContent`` (``units/content/used_ranges.py``): a disk read as only the
blocks its file systems use, over an in-memory disk."""

from __future__ import annotations

from collections.abc import Buffer, Sequence
from typing import Self, cast, override

import pytest

from support.disk_images import RandomAccessMemoryContent
from support.fakes import faithful_to
from synology_apm_repo.sdk.dedup.export_sink import ExportWriter
from synology_apm_repo.sdk.dedup.extent import ExportResult, Spans
from synology_apm_repo.sdk.export import ExportContext, ExportOptions, Holes, run_export
from synology_apm_repo.sdk.units.base import RandomAccessContent
from synology_apm_repo.sdk.units.content.used_ranges import UsedRangesContent, used_spans
from unit.sdk.dedup_export_fakes import RecordingWriter, SegmentCollector

_K = 4096
_SIZE = 16 * _K
#: Every block non-zero but block 5, which reads as zeros (no data there).
_DISK = bytes((i % 251) + 1 if not 5 * _K <= i < 6 * _K else 0 for i in range(_SIZE))
#: What the file systems use, unaligned: widened to [1, 2), [4, 8) and [14, 15) in blocks.
_USED = [(_K + 100, 10), (20000, 9000), (60000, 100)]
_SPANS = [(_K, 2 * _K), (4 * _K, 8 * _K), (14 * _K, 15 * _K)]


def _used_only(start: int = 0, end: int = _SIZE) -> bytes:
    """``_DISK[start:end]`` with every byte outside ``_SPANS`` zero."""
    out = bytearray(end - start)
    for a, b in _SPANS:
        lo, hi = max(a, start), min(b, end)
        if lo < hi:
            out[lo - start : hi - start] = _DISK[lo:hi]
    return bytes(out)


def _content() -> UsedRangesContent:
    return UsedRangesContent(RandomAccessMemoryContent(_DISK), _USED)


@faithful_to(RandomAccessContent)
class _TwoWays(RandomAccessMemoryContent):
    """A disk whose ``once()`` is another ``_TwoWays`` over the same bytes, recording the
    ``(offset, length)`` reads of each ``read_ranges`` call through it (``calls``)."""

    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.calls: list[list[tuple[int, int]]] = []
        self._once: _TwoWays | None = None

    @override
    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        self.calls.append([(offset, len(memoryview(buf))) for offset, buf in reads])
        await super().read_ranges(reads)

    @override
    def once(self) -> Self:
        if self._once is None:
            self._once = _TwoWays(_DISK)
        return cast("Self", self._once)


async def test_read_once_it_reads_the_same_blocks_of_the_disk_read_once() -> None:
    disk = _TwoWays(_DISK)
    once = UsedRangesContent(disk, _USED).once()

    assert await once.read(0, _SIZE) == _used_only()
    assert await once.data_ranges(0, _SIZE) == await _content().data_ranges(0, _SIZE)
    assert disk.once().calls
    assert disk.calls == []


def test_used_ranges_are_widened_to_4096_cut_at_the_size_and_merged() -> None:
    assert used_spans(_USED, _SIZE) == _SPANS
    assert used_spans([(0, 10), (4000, 200), (_SIZE - 10, 100), (_SIZE + _K, _K)], _SIZE) == [
        (0, 2 * _K),
        (_SIZE - _K, _SIZE),
    ]


async def test_what_the_file_systems_do_not_use_reads_as_zeros() -> None:
    content = _content()

    assert await content.read(0, _SIZE) == _used_only()
    buf = bytearray(b"\xaa" * (3 * _K))
    view = memoryview(buf)
    await content.read_ranges([(3 * _K + 10, view[2 * _K + 10 : 2 * _K + 110]), (_K, view[: 2 * _K])])
    assert buf[: 2 * _K] == _used_only(_K, 3 * _K)
    assert buf[2 * _K : 2 * _K + 10] == b"\xaa" * 10  # outside the reads: left as it was
    assert buf[2 * _K + 10 : 2 * _K + 110] == _used_only(3 * _K + 10, 3 * _K + 110)


async def test_a_vectored_read_reads_the_used_pieces_of_all_its_reads_as_one() -> None:
    disk = _TwoWays(_DISK)
    content = UsedRangesContent(disk, _USED)

    bufs = [bytearray(_K), bytearray(4 * _K)]
    await content.read_ranges([(14 * _K, bufs[0]), (3 * _K, bufs[1])])

    assert bufs == [_used_only(14 * _K, 15 * _K), _used_only(3 * _K, 7 * _K)]
    assert disk.calls == [[(14 * _K, _K), (4 * _K, 3 * _K)]]


async def test_its_data_is_the_disks_within_the_used_blocks() -> None:
    content = _content()

    assert await content.data_ranges(0, _SIZE) == [(_K, _K), (4 * _K, _K), (6 * _K, 2 * _K), (14 * _K, _K)]
    assert await content.planned_bytes(0, _SIZE) == 5 * _K
    assert await content.data_ranges(6 * _K + 1, 7 * _K) == [(6 * _K + 1, _K - 1)]
    with pytest.raises(ValueError, match="not a range"):
        await content.data_ranges(5, 4)


async def _export(writer: RecordingWriter, start: int, end: int, holes: Holes) -> ExportResult:
    async with ExportContext(ExportOptions(holes=holes)) as ctx:
        return await _content().export_range(writer, start, end, ctx)


def _assembled(writer: RecordingWriter, length: int) -> bytes:
    out = bytearray(length)
    for offset, data in writer.data.items():
        out[offset : offset + len(data)] = data
    return bytes(out)


@pytest.mark.parametrize("holes", list(Holes))
@pytest.mark.parametrize(
    ("supports_sparse", "preallocated"),
    [
        pytest.param(True, False, id="sparse_writer"),
        pytest.param(False, False, id="writer_that_cannot_leave_holes"),
        pytest.param(True, True, id="preallocated_writer"),
    ],
)
async def test_an_export_writes_only_the_used_data_and_the_rest_as_holes_says(
    holes: Holes, supports_sparse: bool, preallocated: bool
) -> None:
    writer = RecordingWriter(supports_sparse=supports_sparse, preallocated=preallocated)

    result = await _export(writer, 0, _SIZE, holes)

    assert _assembled(writer, _SIZE) == _used_only()
    assert all(
        any(a <= offset and offset + n <= b for a, b in _SPANS) for kind, offset, n in writer.calls if kind == "data"
    )
    zeroed = not preallocated and (holes is Holes.ZERO or not supports_sparse)
    zero_bytes = sum(n for kind, _, n in writer.calls if kind == "zero")
    assert zero_bytes == (_SIZE - 5 * _K if zeroed else 0)
    assert (result.bytes_written, result.logical_size, result.holes, result.zeros) == (5 * _K, _SIZE, _SIZE - 5 * _K, 0)


async def test_a_sub_range_is_written_at_offsets_relative_to_its_start() -> None:
    writer = RecordingWriter(supports_sparse=False)

    result = await _export(writer, 2 * _K, 10 * _K, Holes.LEAVE)

    assert _assembled(writer, 8 * _K) == _used_only(2 * _K, 10 * _K)
    assert sorted((offset, n) for kind, offset, n in writer.calls if kind == "zero") == [
        (0, 2 * _K),
        (3 * _K, _K),
        (6 * _K, 2 * _K),
    ]
    assert result.bytes_written == 3 * _K


@pytest.mark.parametrize("holes", list(Holes))
async def test_a_segmented_export_holds_the_same_bytes(holes: Holes) -> None:
    sink = SegmentCollector(3 * _K)

    result = await run_export(_content(), sink, ExportOptions(holes=holes))

    assert bytes(sink.output) == _used_only()
    assert result.bytes_written == 5 * _K


async def test_a_range_outside_the_disk_is_refused() -> None:
    with pytest.raises(ValueError, match="is not inside"):
        await _export(RecordingWriter(), 0, _SIZE + 1, Holes.LEAVE)


async def test_a_segmented_zeroed_export_into_a_writer_that_cannot_leave_holes_writes_every_byte() -> None:
    content = _content()
    out = bytearray(_SIZE * b"Z")
    zeroed = 0
    async with ExportContext(ExportOptions(holes=Holes.ZERO)) as ctx:
        for start in range(0, _SIZE, 3 * _K):
            end = min(start + 3 * _K, _SIZE)
            writer = RecordingWriter(supports_sparse=False)
            await content.export_range(writer, start, end, ctx)
            for kind, offset, n in writer.calls:
                if kind == "zero":
                    out[start + offset : start + offset + n] = bytes(n)
                    zeroed += n
            for offset, data in writer.data.items():
                out[start + offset : start + offset + len(data)] = data

    assert bytes(out) == _used_only()
    assert zeroed == _SIZE - 5 * _K


async def test_the_disk_is_exported_in_one_call_with_the_used_spans_as_its_mask(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[int, int, object]] = []
    real = RandomAccessMemoryContent.export_range

    async def spy(
        self: RandomAccessMemoryContent,
        writer: ExportWriter,
        start: int,
        end: int,
        ctx: ExportContext,
        /,
        *,
        within: Spans | None = None,
    ) -> ExportResult:
        calls.append((start, end, within))
        return await real(self, writer, start, end, ctx, within=within)

    monkeypatch.setattr(RandomAccessMemoryContent, "export_range", spy)

    await _export(RecordingWriter(), 0, _SIZE, Holes.LEAVE)

    assert calls == [(0, _SIZE, _SPANS)]
