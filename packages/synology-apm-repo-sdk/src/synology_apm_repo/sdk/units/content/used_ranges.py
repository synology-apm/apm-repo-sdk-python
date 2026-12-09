"""``UsedRangesContent``: a disk image read as only the blocks its guest file systems use
(``Unused.OMIT``)."""

from __future__ import annotations

from collections.abc import Buffer, Sequence
from typing import override

from ...dedup.dedup_file import (
    RandomAccessContent,
    checked_reads,
    read_into_length,
    validate_export_range,
    writable_view,
    zero_fill,
)
from ...dedup.export_scheduler import ExportContext
from ...dedup.export_sink import ExportWriter
from ...dedup.extent import ExportResult, Spans, intersect_spans, spans_within
from ...dedup.pool_descriptor import PoolDescriptor, SupportsWorkerPool

#: Every writer's alignment, and a dedup file's chunk: the used ranges are widened to it.
_ALIGN = 4096


def used_spans(used: Sequence[tuple[int, int]], size: int) -> list[tuple[int, int]]:
    """The ``[a, b)`` spans of ``used`` (``(offset, length)`` ranges, ascending) widened to
    4096-byte boundaries, cut at ``size`` and merged where they touch."""
    spans: list[tuple[int, int]] = []
    for offset, length in used:
        if length <= 0 or offset >= size:
            continue
        a = offset // _ALIGN * _ALIGN
        b = min(size, -(-(offset + length) // _ALIGN) * _ALIGN)
        if spans and a <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(spans[-1][1], b))
        else:
            spans.append((a, b))
    return spans


class UsedRangesContent(RandomAccessContent):
    """A disk image's content in which only the blocks its guest file systems use hold
    data: ``used`` (fs-inspect's map of the disk, widened to 4096 bytes) reads as the
    disk, the rest as zeros. Its data ranges are the disk's within ``used``; an export
    is the disk's own with ``used`` as its mask, so it reads and writes only those, and
    writes the rest as ``ExportOptions.holes`` says."""

    def __init__(self, disk: RandomAccessContent, used: Sequence[tuple[int, int]]) -> None:
        """
        Args:
            disk: The disk image's content, of a known size.
            used: The ``(offset, length)`` ranges of the disk its file systems use,
                ascending and disjoint.

        Raises:
            ValueError: ``disk``'s size is not known.
        """
        size = disk.size
        if size is None:
            raise ValueError("reading a disk's used blocks needs its size")
        self._disk = disk
        self._size = size
        self._spans = used_spans(used, size)

    @property
    @override
    def size(self) -> int:
        """The disk's size."""
        return self._size

    @property
    def disk(self) -> RandomAccessContent:
        """The disk image's own content, every block of it."""
        return self._disk

    @override
    def once(self) -> UsedRangesContent:
        """See ``units.base.ContentSource.once``: the same blocks of ``disk.once()``."""
        return UsedRangesContent(self._disk.once(), [(a, b - a) for a, b in self._spans])

    def spans(self, start: int, end: int) -> list[tuple[int, int]]:
        """The ``[a, b)`` spans of ``[start, end)`` that read as the disk."""
        return spans_within(self._spans, start, end)

    async def _fill(self, targets: Sequence[tuple[int, memoryview]], *, zeroed: bool) -> None:
        """Fill each ``(offset, view)`` of ``targets`` with the content at
        ``offset``: the used pieces read from the disk as one
        ``read_ranges``, the rest zeros (written unless ``zeroed``)."""
        used: list[tuple[int, memoryview]] = []
        for offset, view in targets:
            if not zeroed:
                zero_fill(view, 0, len(view))
            used.extend((a, view[a - offset : b - offset]) for a, b in self.spans(offset, offset + len(view)))
        if used:
            await self._disk.read_ranges(used)

    @override
    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        """``ContentSource.read_into``; what the file systems do not use reads as zeros."""
        view = writable_view(buf)
        n = read_into_length(offset, view, self._size)
        await self._fill([(offset, view[:n])], zeroed=False)
        return n

    @override
    async def _read_fresh(self, offset: int, view: memoryview) -> int:
        n = read_into_length(offset, view, self._size)
        await self._fill([(offset, view[:n])], zeroed=True)
        return n

    @override
    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        """``RandomAccessContent.read_ranges``: the used pieces of all the
        reads as one ``read_ranges`` of the disk.

        Raises:
            ValueError: A read starts before 0 or reaches past the disk's end.
            TypeError: A ``buf`` is read-only.
        """
        await self._fill(checked_reads(reads, self._size), zeroed=False)

    @override
    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        """``RandomAccessContent.data_ranges``: the disk's data within the used blocks.

        Raises:
            ValueError: ``[start, end)`` is not a range.
        """
        if not 0 <= start <= end:
            raise ValueError(f"data_ranges({start}, {end}): not a range")
        out: list[tuple[int, int]] = []
        for a, b in self.spans(start, end):
            out.extend(await self._disk.data_ranges(a, b))
        return out

    @override
    def queue_depth(self) -> int:
        """The disk's."""
        return self._disk.queue_depth()

    def pool_descriptor(self) -> PoolDescriptor | None:
        """The disk's (``SupportsWorkerPool``), or ``None`` when it has none."""
        return self._disk.pool_descriptor() if isinstance(self._disk, SupportsWorkerPool) else None

    @override
    async def export_range(
        self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /, *, within: Spans | None = None
    ) -> ExportResult:
        """Exports ``[start, end)`` into ``writer`` at offsets relative to ``start``:
        the disk's own export with the used spans (and only their parts inside
        ``within``, when given) as the data it holds, in one plan; the rest is
        holes, written as ``ctx.options.holes`` says.

        Raises:
            ValueError: The range is not inside the disk.
        """
        validate_export_range(start, end, self._size)
        used = self.spans(start, end)
        if within is not None:
            used = intersect_spans(used, within)
        return await self._disk.export_range(writer, start, end, ctx, within=used)

    @override
    async def planned_bytes(self, start: int, end: int, /) -> int:
        """The disk's planned bytes within the used spans.

        Raises:
            ValueError: The range is not inside the disk.
        """
        validate_export_range(start, end, self._size)
        return sum([await self._disk.planned_bytes(a, b) for a, b in self.spans(start, end)])
