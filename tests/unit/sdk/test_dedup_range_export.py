"""Unit tests for ``synology_apm_repo.sdk.dedup.range_export``: the export of content
that says where its data is."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Buffer, Sequence
from unittest import mock

import pytest

from support.fakes import faithful_to
from synology_apm_repo.sdk.dedup import range_export as range_export_module
from synology_apm_repo.sdk.dedup.extent import ExportResult
from synology_apm_repo.sdk.dedup.range_export import (
    RangeReadable,
    block_size,
    data_spans,
    export_data_ranges,
    planned_data_bytes,
)
from synology_apm_repo.sdk.export import ExportContext, ExportOptions, ExportTuning, Holes
from synology_apm_repo.sdk.units.base import RandomAccessContent
from unit.sdk.dedup_export_fakes import RecordingWriter

_K = 4096


def _byte_at(offset: int) -> int:
    return offset % 251


@faithful_to(RangeReadable, RandomAccessContent)
class _Content:
    """``size`` bytes, byte ``i`` being ``i % 251``, whose data is ``ranges``. Its
    vectored read (``read_ranges``) reads all its ranges at once and records them
    (``calls``); ``gate``, when given, holds every read until it is set."""

    def __init__(
        self, size: int, ranges: list[tuple[int, int]], *, depth: int = 1, gate: asyncio.Event | None = None
    ) -> None:
        self.size = size
        self._ranges = ranges
        self._depth = depth
        self._gate = gate
        self.calls: list[list[tuple[int, int]]] = []
        self.reading = 0  # vectored reads in flight
        self.most_reading = 0
        self.cancelled = 0
        self.in_flight = asyncio.Event()  # set once two vectored reads are in flight

    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        self.calls.append([(offset, len(memoryview(buf))) for offset, buf in reads])
        self.reading += 1
        self.most_reading = max(self.most_reading, self.reading)
        if self.reading >= 2:
            self.in_flight.set()
        try:
            if self._gate is not None:
                await self._gate.wait()
            await asyncio.sleep(0)  # lets the next window start before this one returns
            for offset, buf in reads:
                view = memoryview(buf).cast("B")
                if offset + len(view) > self.size:
                    raise ValueError(f"read_ranges(): {len(view)} bytes at {offset} are not inside [0, {self.size})")
                view[:] = bytes(_byte_at(offset + i) for i in range(len(view)))
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.reading -= 1

    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        return [(o, n) for o, n in self._ranges if o < end and o + n > start]

    def queue_depth(self) -> int:
        return self._depth


async def _export(
    content: _Content,
    writer: RecordingWriter,
    start: int,
    end: int,
    *,
    holes: Holes = Holes.LEAVE,
    block: int | None = None,
    window: int | None = None,
    within: list[tuple[int, int]] | None = None,
) -> tuple[ExportResult, list[tuple[int, int]]]:
    reports: list[tuple[int, int]] = []

    async def progress(done: int, total: int) -> None:
        reports.append((done, total))

    tuning = ExportTuning(read_block=window) if window is not None else ExportTuning()
    options = ExportOptions(holes=holes, progress=progress, tuning=tuning)
    # A block floor below 1 MiB, so a small content is read in several blocks: a window of
    # ``window`` bytes holds ``window / queue_depth``-byte blocks.
    floor = (
        mock.patch.object(range_export_module, "_MIN_BLOCK", block) if block is not None else contextlib.nullcontext()
    )
    with floor:
        async with ExportContext(options, total=end - start) as ctx:
            result = await export_data_ranges(content, writer, start, end, ctx, within)
    return result, reports


class TestDataSpans:
    @pytest.mark.parametrize(
        ("ranges", "start", "end", "expected"),
        [
            pytest.param([(100, 10), (9000, 100)], 0, 4 * _K, [(0, _K), (2 * _K, 3 * _K)], id="widened_to_4096"),
            pytest.param([(100, 10), (5000, 100)], 0, 4 * _K, [(0, 2 * _K)], id="touching_spans_merge"),
            pytest.param([(1100, 10)], 1000, 1000 + 4 * _K, [(1000, 1000 + _K)], id="aligned_from_the_start"),
            pytest.param([(3 * _K, 2 * _K)], 0, 3 * _K + 100, [(3 * _K, 3 * _K + 100)], id="cut_at_the_end"),
            pytest.param([(_K, 0)], 0, 4 * _K, [], id="an_empty_range_is_no_data"),
        ],
    )
    async def test_data_ranges_become_aligned_merged_spans(
        self, ranges: list[tuple[int, int]], start: int, end: int, expected: list[tuple[int, int]]
    ) -> None:
        content = _Content(1 << 20, ranges)
        assert await data_spans(content, start, end) == expected
        assert await planned_data_bytes(content, start, end) == sum(b - a for a, b in expected)


class TestExportDataRanges:
    @pytest.mark.parametrize(
        ("holes", "supports_sparse", "preallocated", "zeroed"),
        [
            pytest.param(Holes.LEAVE, True, False, False, id="left_in_a_sparse_writer"),
            pytest.param(Holes.ZERO, True, False, True, id="zeroed"),
            pytest.param(Holes.LEAVE, False, False, True, id="a_writer_that_cannot_leave_holes_gets_zeros"),
            pytest.param(Holes.ZERO, True, True, False, id="a_preallocated_writer_reads_zero_already"),
        ],
    )
    async def test_data_is_written_and_the_rest_is_a_hole_zeroed_as_the_writer_needs(
        self, holes: Holes, supports_sparse: bool, preallocated: bool, zeroed: bool
    ) -> None:
        content = _Content(8 * _K, [(2 * _K, _K), (5 * _K, 2 * _K)])
        writer = RecordingWriter(supports_sparse=supports_sparse, preallocated=preallocated)

        result, reports = await _export(content, writer, _K, 8 * _K, holes=holes)

        data = [("data", _K, _K), ("data", 4 * _K, 2 * _K)]
        gaps = [("zero", 0, _K), ("zero", 2 * _K, 2 * _K), ("zero", 6 * _K, _K)]
        assert writer.calls == (sorted(data + gaps, key=lambda c: c[1]) if zeroed else data)
        assert writer.data[_K] == bytes(_byte_at(2 * _K + i) for i in range(_K))
        assert (result.bytes_written, result.logical_size, result.holes, result.zeros) == (3 * _K, 7 * _K, 4 * _K, 0)
        assert reports[-1] == (3 * _K, 7 * _K)

    async def test_a_window_s_blocks_are_one_vectored_read_and_holes_are_not_read(self) -> None:
        content = _Content(16 * _K, [(0, 3 * _K), (5 * _K, 3 * _K), (12 * _K, 2 * _K)], depth=4)
        writer = RecordingWriter(supports_sparse=False)

        result, _ = await _export(content, writer, 0, 16 * _K, block=_K, window=4 * _K)

        assert content.calls == [
            [(0, _K), (_K, _K), (2 * _K, _K), (5 * _K, _K)],
            [(6 * _K, _K), (7 * _K, _K), (12 * _K, _K), (13 * _K, _K)],
        ]
        offsets = [offset for _, offset, _ in writer.calls]
        assert offsets == sorted(offsets)
        assert ("zero", 8 * _K, 4 * _K) in writer.calls
        assert result.bytes_written == 8 * _K
        assert all(data == bytes(_byte_at(o + i) for i in range(len(data))) for o, data in writer.data.items())

    async def test_two_windows_are_read_at_once_and_written_in_order(self) -> None:
        content = _Content(16 * _K, [(0, 16 * _K)], depth=2)
        writer = RecordingWriter()

        result, _ = await _export(content, writer, 0, 16 * _K, block=_K, window=2 * _K)

        assert len(content.calls) == 8
        assert content.most_reading == 2
        assert [offset for _, offset, _ in writer.calls] == [i * _K for i in range(16)]
        assert result.bytes_written == 16 * _K

    async def test_content_shorter_than_its_data_fails_the_export(self) -> None:
        content = _Content(_K + 100, [(0, 2 * _K)])

        with pytest.raises(ValueError, match="not inside"):
            await _export(content, RecordingWriter(), 0, 2 * _K)

    async def test_cancelling_the_export_cancels_every_read_in_flight(self) -> None:
        gate = asyncio.Event()
        content = _Content(8 * _K, [(0, 8 * _K)], depth=2, gate=gate)
        writer = RecordingWriter()
        task = asyncio.ensure_future(_export(content, writer, 0, 8 * _K, block=_K, window=2 * _K))
        await content.in_flight.wait()

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert (len(content.calls), content.cancelled, content.reading) == (2, 2, 0)
        assert writer.calls == []

    async def test_only_the_data_inside_the_mask_is_data_the_rest_holes(self) -> None:
        content = _Content(8 * _K, [(0, 8 * _K)])
        writer = RecordingWriter(supports_sparse=False)

        result, _ = await _export(content, writer, 0, 8 * _K, within=[(2 * _K, 3 * _K), (5 * _K, 7 * _K)])

        assert writer.calls == [
            ("zero", 0, 2 * _K),
            ("data", 2 * _K, _K),
            ("zero", 3 * _K, 2 * _K),
            ("data", 5 * _K, 2 * _K),
            ("zero", 7 * _K, _K),
        ]
        assert (result.bytes_written, result.holes) == (3 * _K, 5 * _K)


class TestBlockSize:
    @pytest.mark.parametrize(
        ("depth", "expected"),
        [
            pytest.param(1, 8 << 20, id="one_read_in_flight_reads_8_mib"),
            pytest.param(4, 2 << 20, id="shared_among_the_reads_in_flight"),
            pytest.param(64, 1 << 20, id="at_least_1_mib"),
        ],
    )
    def test_the_default_shares_8_mib_among_the_reads_in_flight(self, depth: int, expected: int) -> None:
        assert block_size(ExportTuning(), depth) == expected

    def test_the_tunings_budget_is_shared_too(self) -> None:
        assert block_size(ExportTuning(read_block=16 << 20), 4) == 4 << 20

    def test_no_read_asks_for_less_than_1_mib(self) -> None:
        assert block_size(ExportTuning(read_block=3 * _K), 1) == 1 << 20

    @pytest.mark.parametrize("block", [0, 100, -_K])
    def test_a_block_off_4096_is_refused(self, block: int) -> None:
        with pytest.raises(ValueError, match="read_block must be a positive multiple of 4096"):
            ExportTuning(read_block=block)
