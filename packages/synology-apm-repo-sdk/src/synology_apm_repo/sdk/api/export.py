"""``run_export``: the one way to export a restorable unit's content to an
``ExportSink``."""

from __future__ import annotations

import time

from ..dedup.export_scheduler import ExportContext, ExportOptions
from ..dedup.export_sink import ExportSink, run_sink_export
from ..dedup.extent import ExportResult
from ..dedup.pool_descriptor import SupportsWorkerPool
from ..errors import NotRestorableError
from ..units.base import ContentSource

_SEGMENT_ALIGN = 4096


async def run_export(
    content: ContentSource,
    sink: ExportSink,
    options: ExportOptions | None = None,
    *,
    start: int = 0,
    end: int | None = None,
) -> ExportResult:
    """Exports ``content``, or its ``[start, end)`` range, into ``sink``:
    opens the sink at the range's size, writes every byte of the range into
    it (at offsets relative to ``start``), then commits it. On any failure —
    cancellation included — the sink is aborted and the error re-raised;
    call the sink's ``abort()`` again (idempotent) for its ``AbortOutcome``.

    What holds data is written (``RandomAccessContent.data_ranges``, or a
    dedup-backed content's ``DATA``); the rest is written as
    ``options.holes`` says. A sink with a ``segment_size`` is fed one segment
    at a time, each written in full and then completed before the next is
    requested, so the sink decides when the export may go on.

    Args:
        content: The content to export.
        sink: The destination; a fresh one, not yet opened.
        options: How the export runs (default ``ExportOptions()``: ranges
            holding no data left as holes where the sink allows it, no
            progress, default tuning). Its ``progress`` total is
            ``content.planned_bytes`` over the range.
        start: Where the range starts, a multiple of 4096 no further than the
            content's end.
        end: Where the range ends; ``None``, or past the content's end, for
            the content's end.

    Returns:
        What was written, and how much of the content was holes or zeros.

    Raises:
        NotRestorableError: The content's size is unknown even after a read (the
            backup records none for it), so it cannot be written whole.
        ValueError: The sink's ``segment_size`` is not a positive multiple of
            4096, or ``start`` is not a multiple of 4096, lies past the
            content's end or past ``end``.
        ApmRepoError: Reading the content failed.
        OSError: The sink failed (for a ``LocalFileSink``, ``FileExistsError``
            when its destination's name is taken and nothing renames it).
    """
    options = options if options is not None else ExportOptions()
    size = content.size
    if size is None:
        # A lazily assembled source only knows its size once built.
        await content.read(0, 0)
        size = content.size
    if size is None:
        raise NotRestorableError("the content's size is not recorded in the backup, so it cannot be exported")
    if start % _SEGMENT_ALIGN or not 0 <= start <= size:
        raise ValueError(f"start must be a multiple of {_SEGMENT_ALIGN} within the content's {size} bytes, got {start}")
    end = size if end is None else min(end, size)
    if end < start:
        raise ValueError(f"end {end} is before start {start}")
    segment_size = sink.segment_size
    if segment_size is not None and (segment_size <= 0 or segment_size % _SEGMENT_ALIGN):
        raise ValueError(f"segment_size must be a positive multiple of {_SEGMENT_ALIGN}, got {segment_size}")

    total = await content.planned_bytes(start, end) if options.progress is not None else 0

    async def body() -> ExportResult:
        async with ExportContext(options, total=total) as ctx:
            if segment_size is None:
                writer = await sink.begin_segment(0, 0, end - start)
                result = await content.export_range(writer, start, end, ctx)
                await writer.complete()
                return result
            return await _export_segments(content, sink, start, end, segment_size, ctx)

    return await run_sink_export(sink, end - start, holes=options.holes, body=body)


async def _export_segments(
    content: ContentSource, sink: ExportSink, first: int, last: int, segment_size: int, ctx: ExportContext
) -> ExportResult:
    """Exports ``content``'s ``[first, last)`` one ``segment_size`` slice at a
    time and totals the results. The slices share ``ctx``: its reader cache and, when the
    content can be rebuilt in a worker and the sink's writer takes worker writes, one pool
    of worker processes (``ExportContext.share_workers``)."""
    size = last - first
    ranges = [(start, min(start + segment_size, size)) for start in range(0, size, segment_size)]
    bytes_written = holes = zeros = 0
    waited = 0.0
    for index, (start, end) in enumerate(ranges):
        waiting_since = time.perf_counter()
        writer = await sink.begin_segment(index, start, end - start)
        waited += time.perf_counter() - waiting_since
        if index == 0 and len(ranges) > 1 and isinstance(content, SupportsWorkerPool):
            ctx.share_workers(content.pool_descriptor(), writer.worker_target())
        result = await content.export_range(writer, first + start, first + end, ctx)
        await writer.complete()
        bytes_written += result.bytes_written
        holes += result.holes
        zeros += result.zeros
    return ExportResult(
        bytes_written=bytes_written, logical_size=size, holes=holes, zeros=zeros, sink_wait_seconds=waited
    )
