"""``DedupFile``: the sole cross-layer read contract.

Any workload — VM disk image, FS file, SaaS raw object — ultimately
reduces to a ``(stream_id, session_id, comp_offset)`` triple plus a size.
Everything above this module (catalog, units, CLI, TUI) reads content
through ``read_into()``/``read()``/``views()``/``stream()``/``export_range()``,
never a bucket or chunk. ``ReadIntoContent`` is the base every content source
shares: it builds ``read``/``views``/``stream``/``read_ranges``/``export_range``
on the source's own ``read_into``; ``RandomAccessContent`` is its subclass for
content that says where its data is. ``ByteRangeView`` is the second shared
primitive: FS's ``content_dedup_id`` + ``file_size`` and SaaS's
``object_table.(offset, length)`` are both a named sub-range of a bigger
dedup file.

Every ``read()`` locates its starting chunk-map record by
``CompositionRecord.entries``'s search, never a linear scan.
"""

from __future__ import annotations

import abc
import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Awaitable, Buffer, Callable, Iterable, Iterator, Sequence
from typing import Self, override

from .._util.turns import Turns
from ..asynccache import Admit
from ..concurrency import bounded_gather_first_error
from ..errors import ResourceLimitExceededError
from ..format.chunkmap import ChunkMapKind
from ..format.composition import RecordHead
from ..format.const import FIXED_CHUNK_LENGTH
from ..identifiers import BucketId, SessionId, StreamId
from . import export_scheduler
from .chunk_walk import (
    count_planned_bytes,
    data_extent_k_bounds,
    iter_chunk_runs,
)
from .composition_reader import CompositionReader, CompositionRecord
from .export_scheduler import ExportContext
from .export_sink import ExportWriter
from .extent import DataExtent, ExportResult, Extent, ExtentKind, GapExtent, Spans, spans_within
from .pool import Pool
from .pool_descriptor import PoolDescriptor
from .range_export import export_data_ranges, planned_data_bytes

DEFAULT_STREAM_BLOCK = 8 << 20  # 8 MiB
"""Default block size of every ``ContentSource`` implementer's ``stream()``."""

#: Ceiling on one ``ReadIntoContent.read()`` call's ``bytearray(length)``
#: allocation, since ``length`` traces back to repository-declared metadata
#: with no bound of its own. A caller needing more uses ``views()`` or
#: ``stream()``, which hold at most two ``block``-sized buffers at a time.
MAX_SINGLE_READ_SIZE = 1 << 30  # 1 GiB

#: How far apart (in bytes) two targets of one read may lie and still be
#: planned in one walk over the chunk map (``_plan_runs``); farther, the next
#: is found by its own search. A gap holds up to one chunk-map entry
#: per chunk, each decoded on the walk; a search costs about as much as
#: walking seven entries.
_PLAN_SEEK_GAP = 8 * FIXED_CHUNK_LENGTH

#: Buckets one ``read()`` fetches from at once, so a read spanning several
#: costs about one storage round trip rather than one per bucket. Times
#: ``VirtualDiskContentSource``'s 4 fragments, a PC/PS disk read has up to
#: 32 store reads in flight, S3's whole connection pool; on SMB's 16
#: sessions the rest queue.
_READ_BUCKETS_IN_FLIGHT = 8

#: Chunks (16 MiB) one ``read()`` plans before fetching them, so a large
#: read holds the plan and tasks of one batch at a time.
_READ_BATCH_CHUNKS = 4096


def validate_read_args(offset: int, length: int | None) -> None:
    """Rejects a negative ``offset``/``length`` — the ``ValueError`` half of
    ``ContentSource.read``'s contract, shared by every implementer that
    doesn't need ``DedupFile``'s own per-argument messages.

    Raises:
        ValueError: ``offset`` or ``length`` is negative.
    """
    if offset < 0 or (length is not None and length < 0):
        raise ValueError(f"read(offset={offset}, length={length}): offset/length must be non-negative")


def clamp_read_length(offset: int, length: int | None, size: int) -> int:
    """Resolve a ``read(offset, length)`` request against a known
    ``size``: fills in the default length (``offset`` to ``size``) and
    clamps a request extending past ``size`` down to what's actually
    there. Every ``ContentSource`` implementer shares this contract:
    reading past the end returns fewer bytes, never an error — only a
    negative ``offset``/``length`` is left for the caller to reject before
    calling this.

    Returns:
        The byte count to read, ``>= 0``.
    """
    available = size - offset
    if length is None:
        length = available
    return max(0, min(length, available))


def validate_export_range(start: int, end: int, size: int) -> None:
    """Checks ``0 <= start <= end <= size`` — the range a
    ``ContentSource.export_range`` call may ask for.

    Raises:
        ValueError: The range is not inside ``[0, size]``.
    """
    if not 0 <= start <= end <= size:
        raise ValueError(f"export range [{start}, {end}) is not inside [0, {size})")


def _require_chunk_aligned(offset: int) -> None:
    if offset % FIXED_CHUNK_LENGTH:
        raise ValueError(f"export range must start at a multiple of {FIXED_CHUNK_LENGTH}, got {offset}")


_ZEROS = memoryview(bytes(1 << 20))


def zero_fill(view: memoryview, start: int, end: int) -> None:
    """Writes zeros over ``view[start:end]``."""
    while start < end:
        n = min(end - start, len(_ZEROS))
        view[start : start + n] = _ZEROS[:n]
        start += n


def writable_view(buf: Buffer) -> memoryview:
    """``buf`` as a flat, writable byte view.

    Raises:
        TypeError: ``buf`` is read-only or not contiguous.
    """
    view = memoryview(buf)
    if view.readonly:
        raise TypeError("read_into() needs a writable buffer")
    if not view.c_contiguous:
        raise TypeError("read_into() needs a contiguous buffer")
    return view if view.ndim == 1 and view.format == "B" else view.cast("B")


def read_into_length(offset: int, view: memoryview, size: int | None) -> int:
    """The bytes a ``read_into(offset, view)`` fills: all of ``view``, less
    what lies past a known ``size``.

    Raises:
        ValueError: ``offset`` is negative.
    """
    if offset < 0:
        raise ValueError(f"read_into(offset={offset}): offset must be non-negative")
    return len(view) if size is None else clamp_read_length(offset, len(view), size)


def checked_reads(reads: Sequence[tuple[int, Buffer]], size: int | None) -> list[tuple[int, memoryview]]:
    """Each ``(offset, buf)`` of a ``read_ranges`` call as ``(offset, view)``.

    Raises:
        ValueError: A read starts before 0 or reaches past ``size``.
        TypeError: A ``buf`` is read-only.
    """
    out = []
    for offset, buf in reads:
        view = writable_view(buf)
        if offset < 0 or (size is not None and offset + len(view) > size):
            raise ValueError(f"read_ranges(): {len(view)} bytes at {offset} are not inside [0, {size})")
        out.append((offset, view))
    return out


class ReadIntoContent(metaclass=abc.ABCMeta):
    """``ContentSource``'s ``read``, ``views``, ``stream``, ``read_ranges`` and
    ``export_range``, built on the implementer's ``read_into`` and ``size``. Its
    ``data_ranges`` says the whole content holds data and its ``queue_depth``
    is 1: content that knows better overrides them, and its exports follow.
    Every implementer states its own ``once``."""

    @property
    def size(self) -> int | None:
        """The content's size; ``None`` when not known up front."""
        raise NotImplementedError

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        """See ``units.base.ContentSource.read_into``."""
        raise NotImplementedError

    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        """See ``RandomAccessContent.data_ranges``: all of
        ``[start, end)``.

        Raises:
            ValueError: ``[start, end)`` is not a range.
        """
        if not 0 <= start <= end:
            raise ValueError(f"data_ranges({start}, {end}): not a range")
        return [(start, end - start)] if end > start else []

    def queue_depth(self) -> int:
        """The reads worth having in flight at once (at least 1): how many
        blocks an export cuts each window into. Here 1."""
        return 1

    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        """Fill each ``(offset, buf)`` of ``reads`` whole with the content at
        ``offset``: a vectored read. The reads may come in any order and may
        overlap, unless the content says otherwise. Here each read is one ``read_into``, at most
        ``queue_depth`` at once; ``RandomAccessContent`` plans them together.

        Raises:
            ValueError: A read starts before 0 or reaches past the end.
            TypeError: A ``buf`` is read-only.
        """

        async def read(item: tuple[int, memoryview]) -> None:
            offset, view = item
            n = await self.read_into(offset, view)
            if n < len(view):
                raise ValueError(f"read_ranges(): the content ends at {offset + n}, inside the read at {offset}")

        await bounded_gather_first_error(
            checked_reads(reads, self.size), read, max_concurrent=max(1, self.queue_depth())
        )

    @abc.abstractmethod
    def once(self) -> Self:
        """See ``units.base.ContentSource.once``: the content itself where it
        keeps nothing in a cache."""

    def _export_size(self) -> int:
        """The size an export checks its range against.

        Raises:
            ValueError: The size is unknown.
        """
        size = self.size
        if size is None:
            raise ValueError("exporting requires a known size")
        return size

    async def export_range(
        self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /, *, within: Spans | None = None
    ) -> ExportResult:
        """See ``units.base.ContentSource.export_range``: the data ranges are
        read in windows, each one ``read_ranges``, and written in order; the
        rest is written as ``ctx.options.holes`` says (``range_export``). With
        ``within`` (``[a, b)`` spans of the content, ascending, disjoint and on
        4096-byte boundaries), only the data inside them is written as data,
        the rest of the range as holes, in one export.

        Raises:
            ValueError: The size is unknown, or the range is not inside it.
        """
        validate_export_range(start, end, self._export_size())
        return await export_data_ranges(self, writer, start, end, ctx, within)

    async def planned_bytes(self, start: int, end: int, /) -> int:
        """See ``units.base.ContentSource.planned_bytes``: the data ranges'
        bytes, as an export writes them.

        Raises:
            ValueError: The size is unknown, or the range is not inside it.
        """
        validate_export_range(start, end, self._export_size())
        return await planned_data_bytes(self, start, end)

    async def _read_fresh(self, offset: int, view: memoryview) -> int:
        """``read_into`` a zero-filled buffer of this object's own: an
        implementer may leave its zero ranges unwritten."""
        return await self.read_into(offset, view)

    async def read(self, offset: int = 0, length: int | None = None) -> bytes | bytearray:
        """See ``units.base.ContentSource.read``.

        Raises:
            ValueError: ``offset`` or ``length`` is negative, or ``length``
                is ``None`` while ``size`` is unknown.
            ResourceLimitExceededError: The resolved read size exceeds
                ``MAX_SINGLE_READ_SIZE``; use ``views()`` or ``stream()``.
        """
        validate_read_args(offset, length)
        size = self.size
        if length is None and size is None:
            raise ValueError("read() needs a length when the size is unknown")
        n = clamp_read_length(offset, length, size) if size is not None else length
        assert n is not None
        if n <= 0:
            return b""
        if n > MAX_SINGLE_READ_SIZE:
            raise ResourceLimitExceededError(
                f"read() resolved to {n} bytes, exceeding the {MAX_SINGLE_READ_SIZE}-byte "
                "single-read safety ceiling -- use views() or stream() for a large read"
            )
        out = bytearray(n)
        with memoryview(out) as view:
            got = await self._read_fresh(offset, view)
        if got < n:
            del out[got:]
        # Handed over, not copied: nothing else holds ``out``.
        return out

    async def _blocks[T](self, block: int, fill: Callable[[int, int], Awaitable[T]]) -> AsyncIterator[tuple[int, T]]:
        """``(offset, fill(offset, n))`` over the content in ``block``-sized
        steps, the next block's ``fill`` running while the caller holds the
        current one.

        Raises:
            ValueError: The size is unknown, or ``block`` is not positive.
        """
        size = self.size
        if size is None:
            raise ValueError("reading by blocks needs a known size")
        if block <= 0:
            raise ValueError(f"block must be positive, got {block}")

        def start(offset: int) -> asyncio.Future[T] | None:
            return asyncio.ensure_future(fill(offset, min(block, size - offset))) if offset < size else None

        offset, pending = 0, start(0)
        try:
            while pending is not None:
                current = await pending
                # Advance by the requested length, so a short read cannot stall the loop.
                following = offset + min(block, size - offset)
                pending = start(following)
                yield offset, current
                offset = following
        finally:
            if pending is not None:
                pending.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await pending

    async def views(self, block: int = DEFAULT_STREAM_BLOCK) -> AsyncIterator[tuple[int, memoryview]]:
        """See ``units.base.ContentSource.views``: two buffers of ``block``
        bytes, reused; the next block is read while the caller holds one."""
        size = self.size if self.size is not None else 0
        buffers = (bytearray(min(block, size)), bytearray(min(block, max(size - block, 0))))

        async def fill(offset: int, n: int) -> memoryview:
            view = memoryview(buffers[offset // block % 2])[:n]
            return view[: await self.read_into(offset, view)]

        async for item in self._blocks(block, fill):
            yield item

    async def stream(self, block: int = DEFAULT_STREAM_BLOCK) -> AsyncIterator[tuple[int, bytes | bytearray]]:
        """See ``units.base.ContentSource.stream``: each block a buffer of
        its own, the next one read while the caller holds one."""

        async def fill(offset: int, n: int) -> bytearray:
            out = bytearray(n)
            with memoryview(out) as view:
                got = await self._read_fresh(offset, view)
            del out[got:]
            return out

        async for item in self._blocks(block, fill):
            yield item


class RandomAccessContent(ReadIntoContent):
    """Content that says where its data is and reads scattered ranges together:
    what a file system reader over it (a disk image's) needs to skip what holds
    no data and to plan the reads it needs together. Membership is by
    subclassing, so ``isinstance`` tells it from content that only has
    ``ReadIntoContent``'s defaults."""

    @abc.abstractmethod
    @override
    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        """The ``(offset, length)`` ranges of ``[start, end)`` holding data,
        ascending and disjoint; the rest reads as zeros.

        Raises:
            ValueError: ``[start, end)`` is not a range.
        """

    @abc.abstractmethod
    @override
    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        """``ReadIntoContent.read_ranges``, planned together (dedup-backed
        content fetches each bucket the reads need once).

        Raises:
            ValueError: A read starts before 0 or reaches past the content's
                end.
            TypeError: A ``buf`` is read-only.
        """


@dataclasses.dataclass(frozen=True, slots=True)
class _BucketGroup:
    """The chunks one DATA extent needs from one bucket to fill
    ``[seg_start, seg_end)``, a sub-range of the extent's span."""

    stream_id: StreamId
    bucket_id: BucketId
    #: ``(chunk_idx_start, length, k_start)`` runs; a repeat region maps
    #: several k's onto one physical chunk.
    runs: tuple[tuple[int, int, int], ...]
    extent_offset: int
    seg_start: int
    seg_end: int

    @property
    def chunks(self) -> int:
        """Chunk slots the group fills, repeats counted."""
        return sum(length for _, length, _ in self.runs)


def _bucket_groups(extent: DataExtent, seg_start: int, seg_end: int) -> list[_BucketGroup]:
    """``extent``'s chunks for ``[seg_start, seg_end)``, grouped by
    ``(stream_id, bucket_id)``. No I/O."""
    assert extent.map_num > 0
    first_k, last_k = data_extent_k_bounds(extent, seg_start, seg_end)
    runs_by_bucket: dict[tuple[StreamId, BucketId], list[tuple[int, int, int]]] = {}
    for start_addr, run_len, k_start in iter_chunk_runs(extent.addr, extent.map_num, first_k, last_k):
        runs_by_bucket.setdefault((start_addr.stream_id, start_addr.bucket_id), []).append(
            (start_addr.chunk_idx, run_len, k_start)
        )
    return [
        _BucketGroup(stream_id, bucket_id, tuple(runs), extent.offset, seg_start, seg_end)
        for (stream_id, bucket_id), runs in runs_by_bucket.items()
    ]


def _chunk_targets(
    group: _BucketGroup, out: memoryview, out_base: int
) -> Iterator[tuple[int, tuple[int, int, int, memoryview, int]]]:
    """Where ``group``'s chunks go: for each chunk slot (repeats each their
    own), its chunk index and ``(chunk_start, seg_start, seg_end, out,
    out_base)``, its file offset, the segment it is clipped to and ``out``
    (file offset ``out_base`` at index 0)."""
    for chunk_idx_start, length, k_start in group.runs:
        chunk_start = group.extent_offset + k_start * FIXED_CHUNK_LENGTH
        for chunk_idx in range(chunk_idx_start, chunk_idx_start + length):
            yield chunk_idx, (chunk_start, group.seg_start, group.seg_end, out, out_base)
            chunk_start += FIXED_CHUNK_LENGTH


def _copy_chunk(chunk: bytes, target: tuple[int, int, int, memoryview, int], *, zero_tails: bool) -> None:
    """Copy ``chunk`` into its ``target`` (``_chunk_targets``), clipped to
    the segment. The rest of a chunk shorter than ``FIXED_CHUNK_LENGTH``
    reads as zeros: written as such when ``zero_tails``, else left as
    ``out`` holds it (zeros already)."""
    chunk_start, seg_start, seg_end, out, out_base = target
    chunk_end = chunk_start + len(chunk)
    if seg_start <= chunk_start and chunk_end <= seg_end:
        # The whole chunk lies inside the segment: the common case.
        dest = chunk_start - out_base
        out[dest : dest + len(chunk)] = chunk
    else:
        lo = max(seg_start - chunk_start, 0)
        hi = min(seg_end - chunk_start, len(chunk))
        if hi > lo:
            dest = chunk_start + lo - out_base
            out[dest : dest + hi - lo] = chunk[lo:hi]
    if zero_tails and len(chunk) < FIXED_CHUNK_LENGTH:
        tail_start = max(chunk_end, seg_start)
        tail_end = min(chunk_start + FIXED_CHUNK_LENGTH, seg_end)
        if tail_end > tail_start:
            zero_fill(out, tail_start - out_base, tail_end - out_base)


def _plan_runs(targets: Iterable[tuple[int, memoryview]]) -> list[list[tuple[int, memoryview]]]:
    """``targets`` with bytes to read, by offset, split into runs ``DedupFile._fill``
    plans in one walk over the chunk map each: a run ends where the next target
    starts more than ``_PLAN_SEEK_GAP`` past every target before it."""
    runs: list[list[tuple[int, memoryview]]] = []
    end = 0
    for offset, view in sorted((t for t in targets if len(t[1])), key=lambda t: t[0]):
        if not runs or offset > end + _PLAN_SEEK_GAP:
            runs.append([])
            end = offset
        runs[-1].append((offset, view))
        end = max(end, offset + len(view))
    return runs


async def _fill_groups(
    pool: Pool, groups: list[tuple[_BucketGroup, memoryview, int]], *, zero_tails: bool, admit: Admit
) -> None:
    """Fetch every group's chunks and copy each into its ``(out, out_base)``
    targets (``_copy_chunk``) as its decode block decodes, admitted as
    ``Pool.place_chunks``' ``admit`` says.

    One bucket's groups are fetched together, their chunks merged into the
    fewest reads (scattered parts of a file, such as a file system's records,
    often lie in neighbouring chunks); different buckets are fetched side by
    side, at most ``_READ_BUCKETS_IN_FLIGHT`` at once. Groups fill
    disjoint parts of their targets. A failure is raised as a serial loop would
    raise it: the error of the first failing bucket in file order, bare.
    """
    by_bucket: dict[tuple[StreamId, BucketId], list[tuple[_BucketGroup, memoryview, int]]] = {}
    for item in groups:
        by_bucket.setdefault((item[0].stream_id, item[0].bucket_id), []).append(item)

    async def fill_bucket(bucket_groups: list[tuple[_BucketGroup, memoryview, int]]) -> None:
        first = bucket_groups[0][0]
        targets: dict[int, list[tuple[int, int, int, memoryview, int]]] = {}
        for group, out, out_base in bucket_groups:
            for chunk_idx, target in _chunk_targets(group, out, out_base):
                targets.setdefault(chunk_idx, []).append(target)

        def place(chunk_idx: int, chunk: bytes) -> None:
            for target in targets[chunk_idx]:
                _copy_chunk(chunk, target, zero_tails=zero_tails)

        await pool.place_chunks(first.stream_id, first.bucket_id, targets, place, admit=admit)

    if len(by_bucket) <= 1:
        for bucket_groups in by_bucket.values():
            await fill_bucket(bucket_groups)
        return
    await bounded_gather_first_error(by_bucket.values(), fill_bucket, max_concurrent=_READ_BUCKETS_IN_FLIGHT)


class DedupContent(RandomAccessContent):
    """The content methods ``DedupFile`` and ``ByteRangeView`` share, in
    the coordinates of the window ``_window()`` names within its base file:
    the whole file for a ``DedupFile``, the view's range for a
    ``ByteRangeView``."""

    def _window(self) -> tuple[DedupFile, int]:
        """``(base file, window start)``."""
        raise NotImplementedError

    @override
    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        """See ``units.base.ContentSource.read_into``; ``ZERO``/``HOLE``
        ranges are written as zeros.

        Raises:
            ValueError: ``offset`` is negative.
            TypeError: ``buf`` is read-only.
            DataMissingError: A composition sub-file or bucket is missing.
            ChunkCompactedError: A chunk in range was reclaimed by compaction.
            DataCorruptError: The record or a chunk fails to decode or verify.
        """
        view = writable_view(buf)
        n = read_into_length(offset, view, self.size)
        base, window_start = self._window()
        await base._fill([(window_start + offset, view[:n])], zeroed=False)  # noqa: SLF001 -- a window reads through its base file
        return n

    @override
    async def _read_fresh(self, offset: int, view: memoryview) -> int:
        n = read_into_length(offset, view, self.size)
        base, window_start = self._window()
        await base._fill([(window_start + offset, view[:n])], zeroed=True)  # noqa: SLF001 -- as in read_into
        return n

    @override
    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        """See ``RandomAccessContent.read_ranges``: the buckets of
        all the reads are fetched together, each once.

        Raises:
            ValueError: A read starts before 0 or reaches past ``size``.
            TypeError: A ``buf`` is read-only.
        """
        base, window_start = self._window()
        targets = [(window_start + offset, view) for offset, view in checked_reads(reads, self.size) if len(view)]
        await base._fill(targets, zeroed=False)  # noqa: SLF001 -- as in read_into

    @override
    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        """See ``RandomAccessContent.data_ranges``: the ``DATA``
        extents' parts of ``[start, end)``, adjacent ones merged.

        Raises:
            ValueError: ``[start, end)`` is not a range.
        """
        if not 0 <= start <= end:
            raise ValueError(f"data_ranges({start}, {end}): not a range")
        base, window_start = self._window()
        lo, hi = window_start + start, window_start + end
        out: list[tuple[int, int]] = []
        async for extent in base._extents(lo, hi):  # noqa: SLF001 -- as in read_into
            if extent.kind is not ExtentKind.DATA:
                continue
            a, b = max(extent.offset, lo) - window_start, min(extent.end, hi) - window_start
            if b <= a:
                continue
            if out and out[-1][0] + out[-1][1] == a:
                out[-1] = (out[-1][0], b - out[-1][0])
            else:
                out.append((a, b - a))
        return out

    def export_window(self) -> tuple[DedupFile, int, int]:
        """``(base file, window start, size)`` — the range an export of this
        content covers.

        Raises:
            ValueError: The size is unknown.
        """
        if self.size is None:
            raise ValueError("exporting requires a known size")
        base, window_start = self._window()
        return base, window_start, self.size

    @override
    async def export_range(
        self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /, *, within: Spans | None = None
    ) -> ExportResult:
        """Write this content's ``[start, end)`` into ``writer``, at offsets
        relative to ``start``, through the dedup export engine
        (``export_scheduler.export_to_writer``, whose errors it raises too), in
        one plan; with ``within``, its ``DATA`` outside those spans is holes.
        ``start`` must fall on a 4096-byte boundary of the base file.

        Raises:
            ValueError: The range is not inside this content, ``start`` is
                not chunk-aligned, or the size is unknown.
        """
        base, window_start, size = self.export_window()
        validate_export_range(start, end, size)
        _require_chunk_aligned(window_start + start)
        target = self if (start, end) == (0, size) else base.view(window_start + start, end - start)
        mask = [(a - start, b - start) for a, b in spans_within(within, start, end)] if within is not None else None
        return await export_scheduler.export_to_writer(target, writer, ctx, within=mask)

    @override
    async def planned_bytes(self, start: int, end: int, /) -> int:
        """The real ``DATA`` bytes an export of ``[start, end)`` writes, which
        is what its progress counts."""
        base, window_start = self._window()
        return await count_planned_bytes(base, window_start + start, window_start + end)

    def pool_descriptor(self) -> PoolDescriptor | None:
        """How a worker process rebuilds the base file's ``Pool``, or ``None``
        when its store cannot be rebuilt in another process."""
        base, _ = self._window()
        return PoolDescriptor.from_pool(base.pool)


class DedupFile(DedupContent):
    """A logical, byte-addressable file backed by one composition record.

    ``size`` is supplied by the caller (``file_meta.file_size``,
    ``object_table.file_size``, ...), never inferred from the composition
    record, which may end before the file does (trailing ``HOLE``). ``None``
    means unknown: ``read`` then needs an explicit ``length`` and exports
    raise ``ValueError``. ``admit`` is ``Pool.place_chunks``' for its chunks
    (``once`` makes one with ``Admit.PASS``).
    """

    def __init__(
        self,
        comp_reader: CompositionReader,
        pool: Pool,
        comp_offset: int,
        *,
        size: int | None = None,
        repaired: CompositionRecord | None = None,
        admit: Admit = Admit.CACHE,
    ) -> None:
        self._comp_reader = comp_reader
        self._pool = pool
        self._comp_offset = comp_offset
        self._size = size
        self._repaired = repaired
        self._admit = admit

    @property
    @override
    def size(self) -> int | None:
        """The size the caller gave; ``None`` when unknown."""
        return self._size

    @property
    def stream_id(self) -> StreamId:
        return self._comp_reader.stream_id

    @property
    def session_id(self) -> SessionId:
        return self._comp_reader.session_id

    @property
    def comp_offset(self) -> int:
        return self._comp_offset

    @property
    def pool(self) -> Pool:
        """The ``Pool`` this file's chunks resolve through."""
        return self._pool

    def with_repaired_map(self, record_head: RecordHead, array: bytes) -> DedupFile:
        """This file read through ``array``, its whole chunk-map array under
        ``record_head`` as a repair confirmed it, instead of the stored one:
        the map is read from ``array`` alone, and nothing of it is cached
        for the stored record's readers.

        Raises:
            FormatError: ``array`` is not ``record_head``'s length, or its
                entries are out of file-offset order.
        """
        repaired = CompositionRecord.repaired(self._comp_offset, record_head, self._comp_reader, array)
        return DedupFile(
            self._comp_reader, self._pool, self._comp_offset, size=self._size, repaired=repaired, admit=self._admit
        )

    @override
    def once(self) -> DedupFile:
        """See ``units.base.ContentSource.once``: this file, its chunks read
        with ``Pool.place_chunks``' ``Admit.PASS``."""
        return DedupFile(
            self._comp_reader, self._pool, self._comp_offset, size=self._size, repaired=self._repaired, admit=Admit.PASS
        )

    async def record(self, *, record_head: RecordHead | None = None) -> CompositionRecord:
        """The ``CompositionRecord`` this file reads its chunk map through:
        the repaired one ``with_repaired_map`` gave it, or else the stored
        one from the repo-wide record cache; a given ``record_head`` (the
        already-parsed head) spares building the record reading it."""
        if self._repaired is not None:
            return self._repaired
        return await self._comp_reader.record(self._comp_offset, record_head=record_head)

    async def _extents(
        self, start: int = 0, end: int | None = None, *, record_head: RecordHead | None = None
    ) -> AsyncIterator[Extent]:
        """Yield ``Extent``\\ s covering ``[start, end)`` (default: the
        whole file), converting gaps between chunk-map records into
        explicit ``HOLE`` extents and, if ``size`` extends past the last
        record, a trailing ``HOLE``.

        Extents are **not truncated** to ``[start, end)``: a boundary entry
        may start before ``start`` or run past ``end``, so callers intersect
        it with their window.

        Private; ``chunk_walk``'s module docstring covers its one outside
        caller. ``record_head`` is ``record()``'s.
        """
        record = await self.record(record_head=record_head)
        cursor = start
        async for entry in record.entries(start, end):
            if entry.length == 0:
                continue
            if entry.file_offset > cursor:
                yield GapExtent(cursor, entry.file_offset - cursor, ExtentKind.HOLE)
            if entry.kind is ChunkMapKind.ZERO:
                yield GapExtent(entry.file_offset, entry.length, ExtentKind.ZERO)
            else:
                assert entry.addr is not None, "a non-ZERO chunk-map entry always carries its address"
                yield DataExtent(entry.file_offset, entry.length, entry.addr, entry.map_num, entry.repeat)
            cursor = max(cursor, entry.end_offset)

        stop = end if end is not None else self.size
        if stop is not None and stop > cursor:
            yield GapExtent(cursor, stop - cursor, ExtentKind.HOLE)

    async def _fill(self, targets: list[tuple[int, memoryview]], *, zeroed: bool) -> None:
        """Fill each ``(offset, view)`` with the file's bytes there, the
        targets' buckets fetched together. ``ZERO``/``HOLE`` ranges, and what
        lies past the last record, read as zeros: written unless ``zeroed``
        (the views hold zeros already). Targets may overlap.

        Targets near each other (``_plan_runs``) are planned in one walk over
        the chunk map rather than a search each. The planning yields to the
        event loop between turns (``Turns``).
        """
        groups: list[tuple[_BucketGroup, memoryview, int]] = []
        planned = 0
        turns = Turns()
        for run in _plan_runs(targets):
            # The targets an extent reaches, by start; each leaves once the extents pass its end.
            pending = iter(run)
            following = next(pending, None)
            active: list[tuple[int, memoryview]] = []
            async for extent in self._extents(run[0][0], max(offset + len(view) for offset, view in run)):
                while following is not None and following[0] < extent.end:
                    active.append(following)
                    following = next(pending, None)
                for offset, view in active:
                    seg_start, seg_end = max(extent.offset, offset), min(extent.end, offset + len(view))
                    if seg_end <= seg_start:
                        # Nothing rejects a record nested inside an earlier one,
                        # whose extent ends before a target still pending.
                        continue
                    if extent.kind is ExtentKind.DATA:
                        for group in _bucket_groups(extent, seg_start, seg_end):
                            groups.append((group, view, offset))
                            planned += group.chunks
                    elif not zeroed:
                        zero_fill(view, seg_start - offset, seg_end - offset)
                active = [(offset, view) for offset, view in active if offset + len(view) > extent.end]
                if planned >= _READ_BATCH_CHUNKS:
                    await _fill_groups(self._pool, groups, zero_tails=not zeroed, admit=self._admit)
                    groups, planned = [], 0
                await turns.pause()
        await _fill_groups(self._pool, groups, zero_tails=not zeroed, admit=self._admit)

    @override
    def _window(self) -> tuple[DedupFile, int]:
        return self, 0

    def view(self, offset: int, length: int) -> ByteRangeView:
        """A ``ByteRangeView`` of ``length`` bytes at ``offset``."""
        return ByteRangeView(self, offset, length)


class ByteRangeView(DedupContent):
    """An offset+length window into a ``DedupFile``, with the same read
    contract (``size``/``read_into``/``read``/``views``/``stream``/``export_range``)
    in window-relative coordinates, for a workload whose "file" has no composition record of its own.
    """

    def __init__(self, base: DedupFile, offset: int, length: int) -> None:
        self._base = base
        self._offset = offset
        self._size = length

    @property
    @override
    def size(self) -> int:
        """This view's length."""
        return self._size

    @property
    def base(self) -> DedupFile:
        """The ``DedupFile`` this view windows into."""
        return self._base

    @property
    def offset(self) -> int:
        """This view's start offset within ``base``."""
        return self._offset

    @override
    def once(self) -> ByteRangeView:
        """See ``units.base.ContentSource.once``: this window of ``base.once()``."""
        return ByteRangeView(self._base.once(), self._offset, self._size)

    @override
    def _window(self) -> tuple[DedupFile, int]:
        return self._base, self._offset
