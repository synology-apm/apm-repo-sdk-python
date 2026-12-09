"""The export of content that says where its data is: ``ReadIntoContent.export_range``,
which every content source without an engine of its own shares (dedup-backed content
has ``export_scheduler``).

The content's ``data_ranges`` decide what is read, a window of ``ExportTuning.read_block``
bytes at a time (``export_data_ranges``); ``ExportOptions.holes`` decides how the rest is
written.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections import deque
from collections.abc import Buffer, Iterator, Sequence
from typing import TYPE_CHECKING, Protocol

from .export_sink import ExportWriter, needs_zero_fill
from .extent import ExportResult, Spans, intersect_spans

if TYPE_CHECKING:
    from .export_scheduler import ExportContext, ExportTuning

#: The smallest block a window is cut into.
_MIN_BLOCK = 1 << 20

#: Every writer's alignment (``ExportWriter``): data spans are widened to it.
_ALIGN = 4096

#: The windows read at once, so one is read while the one before it is written.
_WINDOWS_IN_FLIGHT = 2


class RangeReadable(Protocol):
    """What ``export_data_ranges`` reads: content that says where its data is, how
    many reads are worth having in flight, and reads scattered ranges at once
    (``ReadIntoContent.read_ranges``)."""

    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]: ...

    def queue_depth(self) -> int: ...

    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None: ...


def block_size(tuning: ExportTuning, depth: int) -> int:
    """The bytes each block of a window asks for, of content with ``depth`` reads in
    flight: the tuning's ``read_block`` shared among them (a multiple of 4096, at least
    ``_MIN_BLOCK``)."""
    return max(_MIN_BLOCK, tuning.read_block // max(1, depth) // _ALIGN * _ALIGN)


async def data_spans(
    content: RangeReadable, start: int, end: int, within: Spans | None = None
) -> list[tuple[int, int]]:
    """The ``[a, b)`` spans of ``[start, end)`` an export writes as data: ``content``'s
    data ranges, widened to 4096-byte boundaries counted from ``start`` (and cut at
    ``end``), merged where they touch; only their parts inside ``within`` when given."""
    spans: list[tuple[int, int]] = []
    for offset, length in await content.data_ranges(start, end):
        if length <= 0:
            continue
        a = start + (offset - start) // _ALIGN * _ALIGN
        b = min(end, start + -(-(offset + length - start) // _ALIGN) * _ALIGN)
        if spans and a <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(spans[-1][1], b))
        else:
            spans.append((a, b))
    return intersect_spans(spans, within) if within is not None else spans


async def planned_data_bytes(content: RangeReadable, start: int, end: int) -> int:
    """The bytes ``export_data_ranges`` over ``[start, end)`` writes as data, which is what
    its progress counts."""
    return sum(b - a for a, b in await data_spans(content, start, end))


#: One item of a window: ``(offset, length, is_data)``.
type _Item = tuple[int, int, bool]


def _windows(spans: list[tuple[int, int]], start: int, end: int, block: int, budget: int) -> Iterator[list[_Item]]:
    """``[start, end)`` in offset order as windows of items: each gap whole, each data
    span cut into ``block``-byte blocks; a window holds at most ``budget`` bytes of
    blocks (at least one block), and a gap goes with the window it falls in."""
    window: list[_Item] = []
    held = 0
    pos = start
    for a, b in [*spans, (end, end)]:
        if a > pos:
            window.append((pos, a - pos, False))
        for offset in range(a, b, block):
            n = min(block, b - offset)
            if held and held + n > budget:
                yield window
                window, held = [], 0
            window.append((offset, n, True))
            held += n
        pos = max(pos, b)
    yield window


async def export_data_ranges(
    content: RangeReadable,
    writer: ExportWriter,
    start: int,
    end: int,
    ctx: ExportContext,
    within: Spans | None = None,
) -> ExportResult:
    """Writes ``content``'s ``[start, end)`` into ``writer`` at offsets relative to
    ``start``: its data spans (``data_spans``, only inside ``within`` when given) cut into
    ``block_size`` blocks and read in windows of ``ctx.options.tuning.read_block`` bytes,
    each window one ``content.read_ranges``, two windows at once, each
    block a buffer of its own (a writer may hold on to it past ``write_at``); the rest
    written as ``ctx.options.holes`` says and counted as holes. The writer sees every call
    in offset order. ``ctx`` counts the data bytes as progress. The caller checks the
    range."""
    tuning = ctx.options.tuning
    block = block_size(tuning, max(1, content.queue_depth()))
    fill = needs_zero_fill(writer, ctx.options.holes)
    spans = await data_spans(content, start, end, within)
    pending: deque[tuple[list[_Item], asyncio.Future[list[bytearray]]]] = deque()
    written = holes = 0

    async def read(items: list[_Item]) -> list[bytearray]:
        reads = [(offset, bytearray(n)) for offset, n, data in items if data]
        if reads:
            await content.read_ranges(reads)
        return [buf for _, buf in reads]

    async def write_next() -> None:
        nonlocal written, holes
        items, reading = pending.popleft()
        bufs = iter(await reading)
        for offset, length, data in items:
            if not data:
                holes += length
                if fill:
                    await writer.write_zero(offset - start, length)
                continue
            await writer.write_at(offset - start, memoryview(next(bufs)))
            written += length
            await ctx.wrote(length)

    try:
        for items in _windows(spans, start, end, block, tuning.read_block):
            while len(pending) >= _WINDOWS_IN_FLIGHT:
                await write_next()
            pending.append((items, asyncio.ensure_future(read(items))))
        while pending:
            await write_next()
    finally:
        reads = [reading for _, reading in pending]
        for reading in reads:
            reading.cancel()
        for reading in reads:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await reading
    return ExportResult(bytes_written=written, logical_size=end - start, holes=holes, zeros=0)
