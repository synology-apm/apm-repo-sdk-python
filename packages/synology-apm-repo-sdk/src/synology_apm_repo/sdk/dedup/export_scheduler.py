"""Export execution: turns a ``DedupFile``/``ByteRangeView``'s own extents
into bytes on an ``ExportWriter``.

Groups ``DATA`` chunks by ``(stream_id, bucket_id)`` via ``chunk_walk`` and
fetches each bucket's chunks with merged ``BucketReader.read_chunk_blocks``
reads, bucket-major rather than through ``Pool.place_chunks`` in file order,
since dedup means logical offset order and Pool address order rarely match.
By default the groups decode in this process,
``ExportTuning.max_concurrent_reads`` at a time, which hides a remote
store's latency. With ``ExportTuning.workers``
set, a store that can be rebuilt in a fresh process
(``PoolDescriptor.from_pool``) and a writer offering a ``worker_target``,
each ``DATA`` group's decode+write moves to a ``ProcessPoolExecutor``
(``_WorkerPoolChoice`` decides per window; the worker side is
``export_workers``); gap/zero-fill writes always go through the writer
in-process.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, override

from .._util.closing import AsyncClosing
from ..concurrency import (
    common_descriptor,
    dispatch_to_pool,
    raise_worker_failure,
)
from .chunk_walk import (
    DEFAULT_WINDOW_ENTRIES,
    ChunkPlan,
    exec_chunks,
    plan_chunks_windowed,
)
from .export_sink import (
    ExportWriter,
    Holes,
    MetadataFacet,
    OffsetWriter,
    WorkerTarget,
    WrittenBytesCallback,
    needs_zero_fill,
)
from .export_workers import ExportExecutor, ExportGroupWorkerArgs, export_bucket_group_worker
from .extent import ExportResult, Spans, spans_within
from .pool import BucketReaderCache, Pool
from .pool_descriptor import PoolDescriptor

if TYPE_CHECKING:
    from .dedup_file import DedupContent, DedupFile


MAX_EXPORT_WORKERS = 61
"""The most ``ExportTuning.workers`` an export accepts, which is what ``ProcessPoolExecutor``
allows on Windows, so a count valid on one platform is valid on all."""


@dataclasses.dataclass(frozen=True, slots=True)
class ExportTuning:
    """How an export of dedup-backed content decodes; the defaults suit most
    exports.

    Attributes:
        workers: Worker processes decoding the content, at most
            ``MAX_EXPORT_WORKERS``; ``0`` decodes in this process. Workers pay
            off when one process can't keep up: a destination faster than one
            process decodes, or one that each worker writes through its own
            ``worker_target`` handle. Each holds its own decode buffers, so
            memory grows with the count, and each export starts its own pool,
            so a folder export pays the start-up once per file. Workers are
            spawned and import the caller's ``__main__``: a script starting
            such an export does so only under ``if __name__ == "__main__":``.
        max_concurrent_reads: Bucket groups read and decoded at once in this
            process (``1``: one at a time); several hide a remote store's
            latency. A worker reads its own groups one at a time.
        window_entries: Chunks per planning window (see
            ``plan_chunks_windowed``).
        max_concurrent_opens: Prefetches upcoming bucket headers ahead of
            the main loop on the in-process path (``1`` disables it;
            ``None``: off when ``max_concurrent_reads`` > 1, whose concurrent
            reads already overlap their opens, else 2). The prefetch runs
            through the whole window, so past the export cache's size it
            evicts readers it opened and they are opened again.
        read_block: The bytes of each window an export of content without an
            engine of its own (a guest file, a local file, an assembled
            artifact; ``range_export``) reads as one vectored read, a multiple
            of 4096 (default 8 MiB). A window is cut into the content's
            ``queue_depth`` blocks, at least 1 MiB each.

    Raises:
        ValueError: ``workers`` is outside ``0..MAX_EXPORT_WORKERS``, or
            ``max_concurrent_reads``, ``window_entries`` or
            ``max_concurrent_opens`` is less than 1, or ``read_block`` is not
            a positive multiple of 4096.
    """

    workers: int = 0
    max_concurrent_reads: int = 4
    window_entries: int = DEFAULT_WINDOW_ENTRIES
    max_concurrent_opens: int | None = None
    read_block: int = 8 << 20

    def __post_init__(self) -> None:
        if self.read_block <= 0 or self.read_block % 4096:
            raise ValueError(f"read_block must be a positive multiple of 4096, got {self.read_block}")
        if not 0 <= self.workers <= MAX_EXPORT_WORKERS:
            raise ValueError(f"workers must be 0 to {MAX_EXPORT_WORKERS}, got {self.workers}")
        if self.max_concurrent_reads < 1:
            raise ValueError(f"max_concurrent_reads must be 1 or more, got {self.max_concurrent_reads}")
        if self.window_entries < 1:
            raise ValueError(f"window_entries must be 1 or more, got {self.window_entries}")
        if self.max_concurrent_opens is not None and self.max_concurrent_opens < 1:
            raise ValueError(f"max_concurrent_opens must be 1 or more, got {self.max_concurrent_opens}")


type ExportProgressCallback = Callable[[int, int], Awaitable[None]]
"""Receives an export's ``(done, total)`` byte counts as data is written."""


@dataclasses.dataclass(frozen=True, slots=True)
class ExportOptions:
    """How one export runs.

    Attributes:
        holes: How the ranges of the content holding no data are written.
        progress: Receives ``(done, total)`` byte counts as data is handed to
            the writer; ``total`` is the content's ``planned_bytes`` over the
            exported range (``run_export`` counts it), which can be less than
            its size: only the ranges holding data count.
        tuning: How dedup-backed content decodes; other content ignores it.
        metadata: Which parts of an item's metadata an export to a local file
            (``export_item``, a folder export) writes onto its file or folder; by
            default all but ``MetadataFacet.ACL`` and ``MetadataFacet.OWNER``, so
            what is exported stays the current user's. ``run_export`` alone writes
            none.
    """

    holes: Holes = Holes.LEAVE
    progress: ExportProgressCallback | None = None
    tuning: ExportTuning = dataclasses.field(default_factory=ExportTuning)
    metadata: frozenset[MetadataFacet] = frozenset(MetadataFacet) - {MetadataFacet.ACL, MetadataFacet.OWNER}


class ExportContext(AsyncClosing):
    """The run state of one export, which every ``ContentSource.export_range``
    call of it shares (its segments, a disk's fragments): its ``options``, the
    progress counted so far, the bucket readers it keeps open (a
    ``BucketReaderCache`` of its own, apart from ``Pool``'s shared one, so the
    calls keep bucket-locality reuse) and the worker processes its calls
    share. ``close`` (or ``async with``) shuts down the worker processes it
    started.

    Args:
        options: How the export runs.
        total: The progress total ``options.progress`` receives
            (``run_export`` counts it).
        executor: Worker processes the caller owns and leaves open, to use
            for every call instead of starting any; it must match the
            content's repository and the writer's destination.
    """

    def __init__(
        self, options: ExportOptions | None = None, *, total: int = 0, executor: ExportExecutor | None = None
    ) -> None:
        self._options = options if options is not None else ExportOptions()
        self._total = total
        self._done = 0
        self._export_cache = BucketReaderCache()
        self._executor = executor
        self._owns_executor = False
        self._shared: tuple[PoolDescriptor, WorkerTarget] | None = None

    @property
    def options(self) -> ExportOptions:
        """How the export runs."""
        return self._options

    @property
    def export_cache(self) -> BucketReaderCache:
        """The bucket readers the export keeps open across its calls."""
        return self._export_cache

    @property
    def executor(self) -> ExportExecutor | None:
        """The worker processes every call of the export uses, once shared
        (``share_workers``) or given."""
        return self._executor

    async def wrote(self, nbytes: int) -> None:
        """Counts ``nbytes`` more bytes handed to the writer and reports the
        progress."""
        self._done += nbytes
        if self._options.progress is not None:
            await self._options.progress(self._done, self._total)

    def share_workers(self, pool_descriptor: PoolDescriptor | None, target: WorkerTarget | None) -> None:
        """Lets every later call of the export share one pool of worker
        processes for ``pool_descriptor``'s repository and ``target``'s
        destination (``_WorkerPoolChoice`` decides when it starts), where
        ``options.tuning.workers`` asks for them, the repository can be rebuilt
        in a worker (``pool_descriptor``) and the writer takes worker writes
        (``target``). Call it before an export's first part."""
        workers = self._options.tuning.workers
        if self._executor is None and workers > 0 and pool_descriptor is not None and target is not None:
            self._shared = (pool_descriptor, target)

    def shared_workers(self, pool_descriptor: PoolDescriptor | None, target: WorkerTarget | None) -> ExportExecutor:
        """The shared pool for ``pool_descriptor`` and ``target``, started now
        if not yet (``share_workers``).

        Raises:
            ValueError: They are not what ``share_workers`` was given.
        """
        if not self.shares_workers(pool_descriptor, target):
            raise ValueError("no worker pool is shared for this repository and destination")
        if self._executor is None:
            assert self._shared is not None
            descriptor, shared_target = self._shared
            workers = self._options.tuning.workers
            self._executor = ExportExecutor(descriptor, shared_target.descriptor, max_workers=workers)
            self._owns_executor = True
        return self._executor

    def shares_workers(self, pool_descriptor: PoolDescriptor | None, target: WorkerTarget | None) -> bool:
        """Whether ``share_workers`` was given ``pool_descriptor``'s repository
        and ``target``'s destination."""
        return (
            self._shared is not None
            and pool_descriptor == self._shared[0]
            and target is not None
            and target.descriptor == self._shared[1].descriptor
        )

    @override
    async def close(self) -> None:
        """Shuts down the worker processes ``share_workers`` started; a given
        executor stays open."""
        executor, self._executor = self._executor, None
        if self._owns_executor and executor is not None:
            self._owns_executor = False
            await executor.close()


class _ExportAccounting:
    """Sits between the walk and an ``ExportWriter``: counts the real ``DATA``
    bytes written and reports them as progress, and applies the ``Holes``
    policy to gap/zero-fill writes.

    ``bytes_written``/``progress`` update on hand-off to the writer, not on
    durable confirmation.
    """

    def __init__(
        self,
        writer: ExportWriter,
        *,
        write_zeros: bool,
        progress: WrittenBytesCallback | None,
    ) -> None:
        self._writer = writer
        self._write_zeros = write_zeros
        self._progress = progress
        self.bytes_written = 0

    async def write_data(self, dest_offset: int, payload: bytes | memoryview) -> None:
        await self._writer.write_at(dest_offset, payload)
        await self.record_external_bytes(len(payload))

    async def record_external_bytes(self, nbytes: int) -> None:
        """Bookkeeping-only counterpart to ``write_data`` for the
        multiprocess path: a worker process already wrote its own bytes
        directly, so this only updates ``bytes_written`` and reports
        progress."""
        self.bytes_written += nbytes
        if self._progress is not None:
            await self._progress(nbytes)

    def note_worker_write(self) -> None:
        self._writer.note_worker_write()

    async def write_gap(self, dest_offset: int, length: int) -> None:
        if self._write_zeros:
            await self._writer.write_zero(dest_offset, length)


async def _dispatch_window_multiprocess(
    plan: ChunkPlan, *, executor: ExportExecutor, size: int, dst_offset: int, accounting: _ExportAccounting
) -> None:
    """One window's multiprocess dispatch: each ``(stream_id, bucket_id)``
    group becomes one ``export_bucket_group_worker`` task via
    ``concurrency.dispatch_to_pool``. The worker writes its own bytes, so
    ``accounting`` only records each group's byte count.
    """

    async def _on_result(_args: ExportGroupWorkerArgs, written: int) -> None:
        await accounting.record_external_bytes(written)

    items = [
        ExportGroupWorkerArgs(stream_id=key[0], bucket_id=key[1], runs=runs, size=size, dst_offset=dst_offset)
        for key, runs in sorted(plan.groups.items())
    ]
    if items:
        accounting.note_worker_write()
    await dispatch_to_pool(
        executor.process_pool,
        export_bucket_group_worker,
        items,
        max_concurrent=executor.max_workers,
        on_result=_on_result,
    )


async def _walk_bucket_major(
    base: DedupFile,
    pool: Pool,
    window_start: int,
    window_end: int,
    accounting: _ExportAccounting,
    ctx: ExportContext,
    *,
    workers: _WorkerPoolChoice,
    dst_offset: int,
    within: Spans | None,
) -> tuple[int, int]:
    """Feed ``accounting`` every DATA/HOLE/ZERO region in ``[window_start,
    window_end)``, DATA chunks grouped bucket-major (those outside
    ``within``, in base-file offsets, as holes) — see ``chunk_walk`` for the
    plan/exec mechanics. Returns ``(holes, zeros)`` byte totals.

    Each window is dispatched to worker processes when ``workers`` picks an
    executor for its plan, else run in-process via ``exec_chunks``. On the
    multiprocess path a bucket referenced in two windows is opened and
    decoded twice; the in-process path shares one ``BucketReaderCache``
    across windows.
    """
    size = window_end - window_start
    tuning = ctx.options.tuning
    max_concurrent_opens = tuning.max_concurrent_opens
    if max_concurrent_opens is None:
        max_concurrent_opens = 1 if tuning.max_concurrent_reads > 1 else 2
    holes = zeros = 0
    async for plan in plan_chunks_windowed(
        base,
        window_start,
        window_end,
        window_start,
        write_zero_fill=accounting.write_gap,
        max_entries=tuning.window_entries,
        within=within,
    ):
        holes += plan.holes
        zeros += plan.zeros
        executor = workers.for_plan(plan)
        if executor is not None:
            try:
                await _dispatch_window_multiprocess(
                    plan, executor=executor, size=size, dst_offset=dst_offset, accounting=accounting
                )
            except BaseExceptionGroup as group:
                raise_worker_failure(group, operation="export")
        else:
            await exec_chunks(
                plan,
                pool=pool,
                on_run=accounting.write_data,
                size=size,
                max_concurrent_opens=max_concurrent_opens,
                max_concurrent_reads=tuning.max_concurrent_reads,
                export_cache=ctx.export_cache,
            )
    return holes, zeros


_MIN_WORKER_GROUPS = 8
"""Fewest bucket groups (one worker task each) a window must touch for worker processes to
repay the pool's start-up; a window below it runs in-process."""


class _WorkerPoolChoice:
    """Which worker pool, if any, runs each window of one call.

    A pool the export already runs (``ExportContext.executor``: the caller's, or the shared
    one once started) serves every window. Otherwise a pool is started by the first window
    whose plan touches ``_MIN_WORKER_GROUPS`` bucket groups and serves every later window:
    the export's shared pool when it shares one for this repository and destination
    (``ExportContext.share_workers``), which later calls then use too, else one of this
    call's own, closed when the call ends. A window with fewer groups before it runs
    in-process. No pool starts when ``workers`` is ``0``, the store cannot be rebuilt in a
    worker or the writer takes no worker writes.

    Raises:
        ValueError: The export's executor was built for another repository or destination.
    """

    def __init__(self, pool_descriptor: PoolDescriptor | None, target: WorkerTarget | None, ctx: ExportContext) -> None:
        given = ctx.executor
        workers = ctx.options.tuning.workers
        if given is not None and not given.accepts(pool_descriptor, target):
            raise ValueError(
                "executor was not built for this file's own repository/vault, or for this call's own destination: "
                "its worker processes are bound to one repository and one destination when they spawn, and are "
                "never re-initialized per task"
            )
        self._ctx = ctx
        self._pool_descriptor = pool_descriptor if given is None and workers > 0 else None
        self._target = target
        self._workers = workers
        self._executor = given
        self._owned = False

    def for_plan(self, plan: ChunkPlan) -> ExportExecutor | None:
        """The executor to dispatch ``plan`` to, or ``None`` to run it in-process."""
        if (
            self._executor is None
            and self._pool_descriptor is not None
            and self._target is not None
            and len(plan.groups) >= _MIN_WORKER_GROUPS
        ):
            if self._ctx.shares_workers(self._pool_descriptor, self._target):
                self._executor = self._ctx.shared_workers(self._pool_descriptor, self._target)
            else:
                self._executor = ExportExecutor(
                    self._pool_descriptor, self._target.descriptor, max_workers=self._workers
                )
                self._owned = True
        return self._executor

    async def close(self) -> None:
        """Closes the pool this call built; the export's shared one stays open."""
        if self._owned and self._executor is not None:
            await self._executor.close()


async def export_to_writer(
    file_like: DedupContent, writer: ExportWriter, ctx: ExportContext, *, within: Spans | None = None
) -> ExportResult:
    """The export entry point for a ``DedupFile`` or ``ByteRangeView``:
    writes the range into ``writer``, which the caller has opened at (at least)
    the range's size and will commit or abort.
    ``DedupFile.export_range``/``ByteRangeView.export_range`` delegate here.

    Ranges holding no data (``HOLE``/``ZERO``), and with ``within`` the
    ``DATA`` outside its ``[a, b)`` spans (offsets in ``file_like``, ascending
    and disjoint), are holes, written as ``ctx.options.holes`` says; one plan
    covers the whole range. ``ctx`` counts the real ``DATA`` bytes written as
    progress, never holes or zeros.

    A failure of a concurrent read or of a worker process is raised as itself
    (a further failure is noted on it), never as an ``ExceptionGroup``, and a
    worker that died as ``WorkerProcessError``.

    Returns:
        The export's byte totals.

    Raises:
        ValueError: ``ctx``'s executor was not built for this file's
            repository and this writer's destination.
        WorkerProcessError: A worker process died.
    """
    base, window_start, size = file_like.export_window()
    pool = base.pool

    window_end = window_start + size
    accounting = _ExportAccounting(writer, write_zeros=needs_zero_fill(writer, ctx.options.holes), progress=ctx.wrote)

    target = writer.worker_target()
    workers = _WorkerPoolChoice(PoolDescriptor.from_pool(pool), target, ctx)
    try:
        holes, zeros = await _walk_bucket_major(
            base,
            pool,
            window_start,
            window_end,
            accounting,
            ctx,
            workers=workers,
            dst_offset=target.base_offset if target is not None else 0,
            within=[(window_start + a, window_start + b) for a, b in within] if within is not None else None,
        )
    finally:
        await workers.close()

    return ExportResult(bytes_written=accounting.bytes_written, logical_size=size, holes=holes, zeros=zeros)


async def export_fragments_to_writer(
    fragments: Sequence[tuple[DedupFile, int, int]],
    writer: ExportWriter,
    ctx: ExportContext,
    *,
    span: tuple[int, int] | None = None,
    within: Spans | None = None,
) -> ExportResult:
    """Exports each ``(file, start, end)`` fragment, in order, into ``writer``
    (opened by the caller) through ``export_to_writer``, each at its own
    ``start`` offset. ``ctx``'s tuning applies within a fragment.

    The fragments share ``ctx``'s bucket readers and, when every fragment's file
    resolves to the identical ``PoolDescriptor`` and the writer takes worker
    writes, one pool of worker processes (``ExportContext.share_workers``);
    otherwise each fragment's export decides for itself.

    Args:
        fragments: Disjoint ``(file, start, end)`` pieces, each inside ``span``.
        writer: The destination, opened by the caller.
        ctx: The export's run state.
        span: The ``[start, end)`` range being exported. Offsets written to
            ``writer`` are relative to its start, and the gaps between
            fragments are holes of the result, written as ``ctx.options.holes``
            says. ``None`` exports the fragments alone, at their own offsets.
        within: Only the fragments' ``DATA`` inside these ``[a, b)`` spans (offsets
            as the fragments' own) is data; the rest is holes (``export_to_writer``).

    Returns:
        The fragments' summed byte totals; ``logical_size`` is ``span``'s
        length, or the fragments' summed length without a ``span``.

    Raises:
        ValueError: ``ctx``'s executor was not built for a fragment's
            repository and this writer's destination, or a fragment lies
            outside ``span``.
    """
    origin = span[0] if span is not None else 0
    if span is not None and any(start < span[0] or end > span[1] for _, start, end in fragments):
        raise ValueError(f"fragments must lie inside span {span}")
    if fragments:
        ctx.share_workers(
            common_descriptor([PoolDescriptor.from_pool(file.pool) for file, _, _ in fragments]),
            writer.worker_target(),
        )

    bytes_written = holes = zeros = size = 0
    for file, start, end in fragments:
        mask = [(a - start, b - start) for a, b in spans_within(within, start, end)] if within is not None else None
        result = await export_to_writer(
            file.view(start, end - start), OffsetWriter(writer, start - origin), ctx, within=mask
        )
        bytes_written += result.bytes_written
        holes += result.holes
        zeros += result.zeros
        size += result.logical_size
    if span is not None:
        gaps = _gaps_within(span, fragments)
        if gaps and needs_zero_fill(writer, ctx.options.holes):
            for gap_start, gap_end in gaps:
                await writer.write_zero(gap_start - origin, gap_end - gap_start)
        holes += sum(gap_end - gap_start for gap_start, gap_end in gaps)
        size = span[1] - span[0]
    return ExportResult(bytes_written=bytes_written, logical_size=size, holes=holes, zeros=zeros)


def _gaps_within(span: tuple[int, int], fragments: Sequence[tuple[DedupFile, int, int]]) -> list[tuple[int, int]]:
    """The ``[start, end)`` ranges of ``span`` no fragment covers."""
    gaps: list[tuple[int, int]] = []
    pos = span[0]
    for _, start, end in sorted(fragments, key=lambda fragment: fragment[1]):
        if start > pos:
            gaps.append((pos, start))
        pos = max(pos, end)
    if pos < span[1]:
        gaps.append((pos, span[1]))
    return gaps
