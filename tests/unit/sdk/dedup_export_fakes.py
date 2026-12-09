"""The standard synthetic ``DedupFile`` (plain or over a ``BlockingStore``),
the ``export_to`` driver, a recording ``ExportWriter`` and a segment-collecting
``BufferedExportSink`` the dedup export and content-source tests share."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Literal

from support.composition import composition_root
from support.fakes import faithful_to
from support.format_builders import (
    mapping_record,
    zero_record,
)
from support.repo_builders import (
    write_bucket,
    write_composition_entries,
)
from support.store_fakes import BlockingStore
from synology_apm_repo.sdk.dedup.buffered_export_sink import BufferedExportSink, FlushableSegment
from synology_apm_repo.sdk.dedup.composition_reader import CompositionReader
from synology_apm_repo.sdk.dedup.dedup_file import ByteRangeView, DedupFile
from synology_apm_repo.sdk.dedup.export_scheduler import ExportContext, ExportOptions, ExportTuning, export_to_writer
from synology_apm_repo.sdk.dedup.export_sink import ExportWriter, Holes, SinkCaps, WorkerTarget, run_sink_export
from synology_apm_repo.sdk.dedup.extent import ExportResult
from synology_apm_repo.sdk.dedup.local_file_sink import Destination, LocalFileSink
from synology_apm_repo.sdk.dedup.pool import Pool
from synology_apm_repo.sdk.identifiers import SessionId, StreamId
from synology_apm_repo.sdk.storage.base import ObjectStore
from synology_apm_repo.sdk.storage.dircache import DirCache
from synology_apm_repo.sdk.storage.local import LocalFsStore


def per_write(progress: Callable[[int], Awaitable[None]] | None) -> Callable[[int, int], Awaitable[None]] | None:
    """An ``ExportOptions.progress`` handing ``progress`` each newly written byte count."""
    if progress is None:
        return None
    reported = 0

    async def on_progress(done: int, _total: int) -> None:
        nonlocal reported
        written, reported = done - reported, done
        await progress(written)

    return on_progress


def export_context(
    *,
    holes: Holes = Holes.LEAVE,
    progress: Callable[[int], Awaitable[None]] | None = None,
    tuning: ExportTuning | None = None,
) -> ExportContext:
    """An ``ExportContext`` whose progress hands ``progress`` each newly written byte count."""
    return ExportContext(ExportOptions(holes=holes, progress=per_write(progress), tuning=tuning or ExportTuning()))


async def export_to(
    file_like: DedupFile | ByteRangeView,
    dst: Path,
    *,
    holes: Holes = Holes.LEAVE,
    progress: Callable[[int], Awaitable[None]] | None = None,
    tuning: ExportTuning | None = None,
    ctx: ExportContext | None = None,
) -> ExportResult:
    """``export_to_writer`` into an unstaged ``LocalFileSink`` at ``dst``, driven by ``run_sink_export``;
    ``progress`` receives each newly written byte count. A given ``ctx`` runs it instead of a
    context of its own (``holes``, ``progress`` and ``tuning`` aside) and is left open."""
    _, _, size = file_like.export_window()
    sink = LocalFileSink(dst, Destination.in_place())

    async def body() -> ExportResult:
        if ctx is not None:
            return await export_to_writer(file_like, sink, ctx)
        async with export_context(holes=holes, progress=progress, tuning=tuning) as own:
            return await export_to_writer(file_like, sink, own)

    return await run_sink_export(sink, size, holes=holes, body=body)


STREAM_ID = StreamId(7)
SESSION_ID = SessionId(3)
HEAD_OFF = 64
SIZE = 45056

CHUNK_PLAINTEXTS = [bytes([i]) * 4096 for i in range(5)]  # bucket 0, chunks 0..4


def standard_entries() -> bytes:
    """The standard file's chunk map, all DATA in bucket 0:
    ``[0,12288)`` DATA, chunks 0/1/2; ``[12288,20480)`` ZERO;
    ``[20480,24576)`` HOLE (no record); ``[24576,40960)`` DATA, chunks 3/4
    with ``repeat=1`` (3,4,3,4); ``[40960,45056)`` trailing HOLE up to ``SIZE``."""
    return (
        mapping_record(0, 0, 0, map_num=3)
        + zero_record(12288, zero_num=2)
        + mapping_record(24576, 0, 3, map_num=2, repeat=1)
    )


def dedup_file_at(root: Path, *, store: ObjectStore | None = None) -> DedupFile:
    """The standard ``standard_entries()`` file over ``CHUNK_PLAINTEXTS``,
    written under ``root`` and read through ``store`` (default: a
    ``LocalFsStore`` over ``root``)."""
    write_composition_entries(root / "Composition", standard_entries(), session_id=SESSION_ID, stream_id=STREAM_ID)
    write_bucket(root / "Pool" / "0" / "0.buk", CHUNK_PLAINTEXTS)
    store = LocalFsStore(root) if store is None else store
    dir_cache = DirCache(store)
    comp_reader = CompositionReader(composition_root(store, dir_cache), STREAM_ID, SESSION_ID)
    pool = Pool(store, "Pool", dir_cache)
    return DedupFile(comp_reader, pool, HEAD_OFF, size=SIZE)


def build_blocking_dedup_file(root: Path) -> tuple[DedupFile, BlockingStore]:
    """The standard file over a ``BlockingStore``."""
    store = BlockingStore(LocalFsStore(root))
    return dedup_file_at(root, store=store), store


@faithful_to(ExportWriter)
class RecordingWriter:
    """An ``ExportWriter`` recording every call in order, ``("data", offset, length)`` or
    ``("zero", offset, length)`` in ``calls``, and each write's bytes by offset in ``data``."""

    def __init__(self, *, supports_sparse: bool = True, preallocated: bool = False) -> None:
        self._caps = SinkCaps(supports_sparse=supports_sparse)
        self.preallocated = preallocated
        self.calls: list[tuple[str, int, int]] = []
        self.data: dict[int, bytes] = {}

    @property
    def caps(self) -> SinkCaps:
        return self._caps

    async def write_at(self, offset: int, data: bytes | memoryview) -> None:
        self.calls.append(("data", offset, len(data)))
        self.data[offset] = bytes(data)

    async def write_zero(self, offset: int, length: int) -> None:
        self.calls.append(("zero", offset, length))

    def worker_target(self) -> WorkerTarget | None:
        return None

    def note_worker_write(self) -> None:
        raise AssertionError("not used")


class SegmentCollector(BufferedExportSink):
    """Concatenates every flushed segment."""

    def __init__(
        self, segment_size: int, *, storage: Literal["memory", "spool"] = "memory", spool_dir: Path | None = None
    ) -> None:
        super().__init__(segment_size, storage=storage, spool_dir=spool_dir if storage == "spool" else None)
        self.output = bytearray()

    async def create_destination(self, logical_size: int, *, holes: Holes) -> None: ...

    async def flush_segment(self, segment: FlushableSegment) -> None:
        self.output += await segment.read_all()

    async def finalize_destination(self) -> None: ...

    async def discard_destination(self) -> bool:
        return False
