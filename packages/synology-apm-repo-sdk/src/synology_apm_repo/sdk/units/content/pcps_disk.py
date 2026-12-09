"""``VirtualDiskContentSource`` reassembles a PC/PS physical disk's
per-region dedup objects ("fragments", FORMAT-SPEC.md: PC/PS) into one
``ContentSource`` that behaves like a single disk image.

Two facts it depends on: a fragment's chunk-map offsets are
disk-absolute, so its ``DedupFile`` opened with the whole disk's size is
already a correctly-sparse whole-disk view; and ``db/file_meta.file_size``
is the whole disk's capacity, not one fragment's length (that comes from
``CompositionRecord.extent``).
"""

from __future__ import annotations

import dataclasses
import heapq
import itertools
from collections.abc import Buffer, Sequence
from typing import override

from ...concurrency import bounded_gather_first_error
from ...dedup import export_scheduler
from ...dedup.chunk_walk import count_planned_bytes
from ...dedup.dedup_file import (
    DedupFile,
    RandomAccessContent,
    checked_reads,
    read_into_length,
    validate_export_range,
    writable_view,
    zero_fill,
)
from ...dedup.export_scheduler import ExportContext
from ...dedup.export_sink import ExportWriter
from ...dedup.extent import ExportResult, Spans
from ...dedup.pool_descriptor import PoolDescriptor

#: Fragments one read reads from at once; each fragment's
#: ``DedupFile.read()`` in turn fetches several buckets at once.
_FRAGMENTS_IN_FLIGHT = 4


@dataclasses.dataclass(frozen=True, slots=True)
class DiskFragment:
    """One PC/PS per-region object, resolved to a ready-to-read
    ``DedupFile`` and the disk-absolute ``[start, end)`` its composition
    covers (``CompositionRecord.extent``)."""

    fid: int
    start: int
    end: int
    dedup_file: DedupFile
    src_file_path: str
    """For diagnostics only, never for addressing."""


def _winning_segments(fragments: list[DiskFragment]) -> list[tuple[DiskFragment, int, int]]:
    """Splits the disk into disjoint ``(fragment, start, end)`` segments,
    ascending, each owned by the fragment that wins there: where fragments
    overlap, the one with the higher ``start`` (a later one wins a tie).
    Empty fragments own nothing. ``fragments`` must be sorted by ``start``."""
    bounds = sorted({point for f in fragments for point in (f.start, f.end)})
    # Fragments starting at or before the current interval, the winner on top;
    # one that ended (an empty one included) is discarded when it surfaces.
    active: list[tuple[int, int]] = []
    upcoming = 0
    segments: list[tuple[DiskFragment, int, int]] = []
    for start, end in itertools.pairwise(bounds):
        while upcoming < len(fragments) and fragments[upcoming].start <= start:
            heapq.heappush(active, (-fragments[upcoming].start, -upcoming))
            upcoming += 1
        while active and fragments[-active[0][1]].end <= start:
            heapq.heappop(active)
        if not active:
            continue
        winner = fragments[-active[0][1]]
        if segments and segments[-1][0] is winner and segments[-1][2] == start:
            segments[-1] = (winner, segments[-1][1], end)
        else:
            segments.append((winner, start, end))
    return segments


class VirtualDiskContentSource(RandomAccessContent):
    """A PC/PS physical disk's fragments as one ``ContentSource`` spanning
    ``[0, size)``.

    Fragments overlap in real data: a fragment's composition covers whole
    4096-byte chunks, so the chunk straddling a region boundary can hold
    real data in the later region while the earlier one pads it with a
    ``ZERO`` declaration. Where more than one fragment covers a byte, the
    one with the higher ``start`` wins. The disk is split once into
    disjoint winning segments (``_winning_segments``) that reads and
    ``export_range`` both use, so neither depends on write order.
    """

    def __init__(self, size: int, fragments: list[DiskFragment]) -> None:
        self._size = size
        self.fragments = sorted(fragments, key=lambda f: f.start)
        self._segments = _winning_segments(self.fragments)

    @property
    @override
    def size(self) -> int:
        """The whole disk's capacity."""
        return self._size

    @override
    def once(self) -> VirtualDiskContentSource:
        """See ``units.base.ContentSource.once``: each fragment's ``DedupFile.once()``."""
        return VirtualDiskContentSource(
            self._size, [dataclasses.replace(f, dedup_file=f.dedup_file.once()) for f in self.fragments]
        )

    async def _fill(self, targets: Sequence[tuple[int, memoryview]], *, zeroed: bool) -> None:
        """Fill each ``(offset, view)`` of ``targets`` with the disk at
        ``offset``: each winning segment's piece read from its fragment
        straight into ``view``, the rest zeros (written unless ``zeroed``).
        Each fragment gets one ``read_ranges`` with all its pieces."""
        pieces: dict[int, tuple[DiskFragment, list[tuple[int, memoryview]]]] = {}
        for lo, view in targets:
            hi = lo + len(view)
            covered = lo
            for frag, seg_start, seg_end in self._segments:
                if seg_end <= lo:
                    continue
                if seg_start >= hi:
                    break
                a, b = max(seg_start, lo), min(seg_end, hi)
                if not zeroed and a > covered:
                    zero_fill(view, covered - lo, a - lo)
                pieces.setdefault(id(frag), (frag, []))[1].append((a, view[a - lo : b - lo]))
                covered = b
            if not zeroed and covered < hi:
                zero_fill(view, covered - lo, hi - lo)

        async def fill(item: tuple[DiskFragment, list[tuple[int, memoryview]]]) -> None:
            frag, reads = item
            await frag.dedup_file.read_ranges(reads)

        await bounded_gather_first_error(pieces.values(), fill, max_concurrent=_FRAGMENTS_IN_FLIGHT)

    @override
    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        """``ContentSource.read_into``; a range no fragment covers reads as zeros."""
        view = writable_view(buf)
        n = read_into_length(offset, view, self.size)
        await self._fill([(offset, view[:n])], zeroed=False)
        return n

    @override
    async def _read_fresh(self, offset: int, view: memoryview) -> int:
        n = read_into_length(offset, view, self.size)
        await self._fill([(offset, view[:n])], zeroed=True)
        return n

    @override
    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        """``RandomAccessContent.read_ranges``: each fragment's pieces of all
        the reads as one ``DedupFile.read_ranges``.

        Raises:
            ValueError: A read starts before 0 or reaches past the disk's end.
            TypeError: A ``buf`` is read-only.
        """
        await self._fill(checked_reads(reads, self.size), zeroed=False)

    @override
    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        """``RandomAccessContent.data_ranges``: each winning segment's
        fragment's data there; what no fragment covers is a hole.

        Raises:
            ValueError: ``[start, end)`` is not a range.
        """
        if not 0 <= start <= end:
            raise ValueError(f"data_ranges({start}, {end}): not a range")
        out: list[tuple[int, int]] = []
        for frag, seg_start, seg_end in self._segments:
            a, b = max(seg_start, start), min(seg_end, end)
            if b <= a:
                continue
            for off, length in await frag.dedup_file.data_ranges(a, b):
                if out and out[-1][0] + out[-1][1] == off:
                    out[-1] = (out[-1][0], off + length - out[-1][0])
                else:
                    out.append((off, length))
        return out

    @override
    async def export_range(
        self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /, *, within: Spans | None = None
    ) -> ExportResult:
        """Exports the disk's ``[start, end)`` into ``writer`` at offsets
        relative to ``start``, one winning segment at a time through the
        dedup export engine, so overlaps are neither written nor counted
        twice. Gaps between fragments, and with ``within`` the data outside
        its spans, are holes, written as ``ctx.options.holes`` says.

        Raises:
            ValueError: The range is not inside the disk.
        """
        validate_export_range(start, end, self.size)
        segments = [
            (frag.dedup_file, max(seg_start, start), min(seg_end, end))
            for frag, seg_start, seg_end in self._segments
            if seg_start < end and seg_end > start
        ]
        return await export_scheduler.export_fragments_to_writer(
            segments, writer, ctx, span=(start, end), within=within
        )

    def pool_descriptor(self) -> PoolDescriptor | None:
        """How a worker process rebuilds the fragments' ``Pool``: ``None``
        unless every fragment's file is backed by the same rebuildable one."""
        descriptors = {frag.dedup_file.pool_descriptor() for frag in self.fragments}
        return descriptors.pop() if len(descriptors) == 1 else None

    @override
    async def planned_bytes(self, start: int, end: int, /) -> int:
        validate_export_range(start, end, self.size)
        return sum(
            [
                await count_planned_bytes(frag.dedup_file, max(seg_start, start), min(seg_end, end))
                for frag, seg_start, seg_end in self._segments
                if seg_start < end and seg_end > start
            ]
        )
