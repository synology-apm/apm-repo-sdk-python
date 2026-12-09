"""``LocalFileSink``: the local-filesystem ``RandomAccessExportSink``, plus the
``WorkerWriter`` its worker processes open for themselves."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import enum
import functools
import itertools
import os
import queue
import threading
from pathlib import Path
from typing import Protocol, override

from ..positional_io import pwrite
from ..presentation.export_target import part_path_for
from .export_sink import (
    AbortOutcome,
    Holes,
    RandomAccessExportSink,
    SinkCaps,
    WorkerTarget,
    WorkerWriter,
)
from .local_file_io import create_presized, open_destination, preallocate, rename_noreplace, write_zeros_at

_WRITER_QUEUE_SIZE = 8
"""Backpressure cap for ``LocalFileSink``'s writer thread, bounding memory
when writes fall behind decode."""


@dataclasses.dataclass(frozen=True, slots=True)
class _DataJob:
    offset: int
    payload: bytes | memoryview


@dataclasses.dataclass(frozen=True, slots=True)
class _GapJob:
    offset: int
    length: int


_WriteJob = _DataJob | _GapJob
_SENTINEL = object()


class _FdWriter:
    """``WorkerWriter`` over one long-lived, already-created local file."""

    def __init__(self, fd: int) -> None:
        self._fd = fd

    def write_at(self, offset: int, data: bytes | memoryview) -> None:
        pwrite(self._fd, data, offset)

    def close(self) -> None:
        os.close(self._fd)


@dataclasses.dataclass(frozen=True, slots=True)
class LocalFileDescriptor:
    """``SinkDescriptor`` for a local file the parent already created."""

    path: str

    def open_writer(self) -> WorkerWriter:
        return _FdWriter(open_destination(self.path))


class _WriterThread:
    """One thread applying queued writes to an fd it owns and closes on exit.

    After a failed write it keeps consuming and discards jobs, so a producer
    blocked on the full queue never hangs; the failure surfaces from
    ``submit`` and ``error``.
    """

    def __init__(self, fd: int) -> None:
        self._queue: queue.Queue[_WriteJob | object] = queue.Queue(maxsize=_WRITER_QUEUE_SIZE)
        self.error: BaseException | None = None
        self._closing = False
        self._sentinel_sent = False
        self._thread = threading.Thread(target=self._run, args=(fd,), name="export-writer", daemon=True)
        self._thread.start()

    @property
    def accepting(self) -> bool:
        return not self._closing

    def _run(self, fd: int) -> None:
        try:
            self._consume(fd)
        finally:
            os.close(fd)

    def _consume(self, fd: int) -> None:
        while True:
            item = self._queue.get()
            if item is _SENTINEL:
                return
            if self.error is not None:
                continue
            try:
                match item:
                    case _DataJob():
                        pwrite(fd, item.payload, item.offset)
                    case _GapJob():
                        write_zeros_at(fd, item.offset, item.length)
            except BaseException as exc:  # noqa: BLE001
                self.error = exc

    async def submit(self, job: _WriteJob) -> None:
        """Hands ``job`` over; a full queue blocks in a worker thread, never on
        the event loop.

        Raises:
            RuntimeError: ``close`` has begun.
            BaseException: The thread's earlier write failure.
        """
        if self._closing:
            raise RuntimeError("the sink is not open")
        if self.error is not None:
            raise self.error
        try:
            self._queue.put_nowait(job)
        except queue.Full:
            await asyncio.to_thread(self._queue.put, job)

    def _send_sentinel(self) -> None:
        self._queue.put(_SENTINEL)
        self._sentinel_sent = True

    async def close(self) -> None:
        """Stops the thread once its queue is drained (it then closes the fd).
        Idempotent: a call after a cancelled one waits for the same thread."""
        self._closing = True
        if not self._sentinel_sent:
            await asyncio.to_thread(self._send_sentinel)
        await asyncio.to_thread(self._thread.join)


class RenameTaken(Protocol):
    """Where a ``LocalFileSink``'s file goes when its destination's name is taken."""

    def __call__(self, taken: Path) -> Path:
        """The path to try instead of ``taken``, a destination whose name another file has."""
        ...


class _Staging(enum.Enum):
    PART = "part"
    IN_PLACE = "in_place"
    IN_STAGED_FOLDER = "in_staged_folder"


@dataclasses.dataclass(frozen=True, slots=True)
class Destination:
    """How a ``LocalFileSink`` writes its destination ``dst``: where the bytes go until
    the export ends, what meets a file already there, and what a failure leaves. Build
    one with ``new_file``, ``replace``, ``in_place`` or ``in_staged_folder``."""

    _staging: _Staging
    _replaces: bool = False
    _keep_partial: bool = False
    _rename: RenameTaken | None = None

    @classmethod
    def new_file(cls, *, rename: RenameTaken | None = None, keep_partial: bool = False) -> Destination:
        """Written to ``<dst>.part`` (or, where another file has that name, the first free
        ``<dst>.<n>.part``) and moved to ``dst`` on commit, never over another file: where
        ``dst``'s name is taken, the file goes under the names ``rename`` gives, tried in
        turn, or without it the export fails with ``FileExistsError``. A failure removes
        the part file unless ``keep_partial``."""
        return cls(_Staging.PART, _keep_partial=keep_partial, _rename=rename)

    @classmethod
    def replace(cls, *, keep_partial: bool = False) -> Destination:
        """As ``new_file``, but a file at ``dst`` is replaced on commit. The sink cannot
        tell a file under ``dst``'s own name from one that only answers to it (a case
        variant, a Windows short name), so ask for this only where the file was found
        under its own name."""
        return cls(_Staging.PART, _replaces=True, _keep_partial=keep_partial)

    @classmethod
    def in_place(cls) -> Destination:
        """Written to ``dst`` itself, truncating a file there; a failure keeps it once
        anything was written."""
        return cls(_Staging.IN_PLACE, _replaces=True)

    @classmethod
    def in_staged_folder(cls, *, rename: RenameTaken | None = None, keep_partial: bool = False) -> Destination:
        """Written to ``dst`` itself, inside a folder export staged as a whole (renamed
        once when it ends). ``dst``'s name is claimed as the file is made, taking the
        names ``rename`` gives where it is taken (as ``new_file``). A failure removes the
        file, or with ``keep_partial`` keeps it as ``<dst>.part``."""
        return cls(_Staging.IN_STAGED_FOLDER, _keep_partial=keep_partial, _rename=rename)

    def _settings(self) -> tuple[_Staging, bool, bool, RenameTaken | None]:
        return self._staging, self._replaces, self._keep_partial, self._rename


def _numbered_part(dst: Path, n: int) -> Path:
    """``<dst>.<n>.part``: the part file when ``<dst>.part`` is taken."""
    return dst.with_name(f"{dst.name}.{n}.part")


class LocalFileSink(RandomAccessExportSink):
    """Writes to a local file through one dedicated writer thread, so writes
    overlap decode and may land at any offset in any order.

    ``open`` creates the file at its full size (creating missing parent
    directories), so unwritten ranges read back as zero (``Holes.LEAVE``
    leaves them as holes). An export with ``Holes.ZERO`` also reserves the
    whole file's space there where the filesystem can (``preallocated``),
    failing in ``open`` if there isn't room; the export then has no zero-fill
    to write (``needs_zero_fill``).

    ``how`` says how the file reaches its destination ``dst`` (``Destination``).
    Unless it replaces, the sink claims the destination's name in one system call as
    the file takes it (a no-replace rename, or a create-new open), so nothing is
    written through a name another file answers to. A sink never opened, whose
    ``open`` failed before creating the file, or already committed, leaves the disk
    untouched on ``abort``.

    ``path`` is where bytes are written (``<dst>.part``, or a numbered one, for
    ``Destination.new_file`` and ``replace``; else the destination); ``destination``
    is where the file goes, and once it is written, where it went (another name than
    asked for if that was taken).
    """

    caps = SinkCaps(supports_sparse=True)

    def __init__(self, dst: Path, how: Destination | None = None) -> None:
        self._dst = Path(dst)
        how = how if how is not None else Destination.new_file()
        self._staging, self._replaces, self._keep_partial, self._rename = how._settings()  # noqa: SLF001
        self._path = part_path_for(self._dst) if self._staging is _Staging.PART else self._dst
        self._writer: _WriterThread | None = None
        self._opening: asyncio.Future[None] | None = None
        self._created = False
        self._ever_written = False
        self._committed = False
        self._preallocated = False

    @property
    def path(self) -> Path:
        return self._path

    @property
    def destination(self) -> Path:
        return self._dst

    @override
    @property
    def preallocated(self) -> bool:
        return self._preallocated

    def _taken(self, taken: Path, exc: FileExistsError) -> Path:
        """The path to try after ``taken``, if ``rename`` names one."""
        if self._rename is None:
            raise exc
        return self._rename(taken)

    def _created_at(self, path: Path) -> None:
        """Records that the file the bytes go to was created at ``path``."""
        self._created = True
        self._path = path
        if self._staging is not _Staging.PART:
            self._dst = path

    def _create_file(self, logical_size: int, sparse: bool) -> None:
        """Creates the file bytes are written to. In place: ``dst``, truncated. Otherwise
        a file made new: the part file or the first free ``<dst>.<n>.part``, else ``dst``
        or the names ``rename`` gives."""
        path = self._path
        if self._staging is _Staging.IN_PLACE:
            create_presized(path, logical_size, sparse=sparse, on_open=functools.partial(self._created_at, path))
            return
        for n in itertools.count(2):
            try:
                create_presized(
                    path, logical_size, sparse=sparse, exclusive=True, on_open=functools.partial(self._created_at, path)
                )
            except FileExistsError as exc:
                path = _numbered_part(self._dst, n) if self._staging is _Staging.PART else self._taken(path, exc)
            else:
                return

    def _create(self, logical_size: int, holes: Holes) -> int:
        sparse = holes is Holes.LEAVE
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._create_file(logical_size, sparse)
        fd = open_destination(self._path)
        if not sparse:
            try:
                self._preallocated = preallocate(fd, logical_size)
            except BaseException:
                os.close(fd)
                raise
        return fd

    def _claim(self) -> None:
        """Moves the part file to its destination: over a file there when replacing,
        else to the first free name."""
        if self._replaces:
            self._path.replace(self._dst)
            return
        while True:
            try:
                rename_noreplace(self._path, self._dst)
            except FileExistsError as exc:
                self._dst = self._taken(self._dst, exc)
            else:
                return

    def _create_and_start(self, logical_size: int, holes: Holes) -> None:
        # The thread owns the fd from the moment it is opened, so a cancelled open leaks none.
        self._writer = _WriterThread(self._create(logical_size, holes))

    @override
    async def open(self, logical_size: int, *, holes: Holes) -> None:
        opening = asyncio.ensure_future(asyncio.to_thread(self._create_and_start, logical_size, holes))
        opening.add_done_callback(lambda f: f.cancelled() or f.exception())  # mark the error as retrieved
        self._opening = opening
        await asyncio.shield(opening)  # a cancel here leaves ``opening`` for ``abort`` to wait out

    def _open_writer(self) -> _WriterThread:
        writer = self._writer
        if writer is None or not writer.accepting:
            raise RuntimeError("the sink is not open")
        return writer

    @override
    async def write_at(self, offset: int, data: bytes | memoryview) -> None:
        writer = self._open_writer()
        self._ever_written = True
        await writer.submit(_DataJob(offset, data))

    @override
    async def write_zero(self, offset: int, length: int) -> None:
        writer = self._open_writer()
        self._ever_written = True
        await writer.submit(_GapJob(offset, length))

    @override
    def worker_target(self) -> WorkerTarget:
        return WorkerTarget(LocalFileDescriptor(str(self._path)))

    @override
    def note_worker_write(self) -> None:
        self._ever_written = True

    async def _close_writer(self) -> BaseException | None:
        """Waits out a pending ``open``, stops the writer and returns its
        write failure, if any."""
        if self._opening is not None:
            await asyncio.wait({self._opening})
        if self._writer is None:
            return None
        await self._writer.close()
        return self._writer.error

    @override
    async def commit(self) -> None:
        error = await self._close_writer()
        if error is not None:
            raise error
        if self._staging is _Staging.PART:
            await asyncio.to_thread(self._claim)
        self._committed = True

    @override
    async def abort(self) -> AbortOutcome:
        if self._opening is None:
            return AbortOutcome(kept=False, ever_written=False)  # never opened: nothing here is ours
        interrupted: BaseException | None = None
        try:
            await self._close_writer()
        except BaseException as exc:  # noqa: BLE001 - the file is still cleaned up before this propagates
            interrupted = exc
        outcome = self._discard_unless_kept()
        if interrupted is not None:
            raise interrupted
        return outcome

    def _discard_unless_kept(self) -> AbortOutcome:
        if not self._created:
            return AbortOutcome(kept=False, ever_written=False)  # open failed before touching the path
        in_place = self._staging is _Staging.IN_PLACE
        keep = self._committed or (self._ever_written and (self._keep_partial or in_place))
        if not keep:
            self._path.unlink(missing_ok=True)
        elif not self._committed and self._staging is _Staging.IN_STAGED_FOLDER:
            part = part_path_for(self._path)
            with contextlib.suppress(OSError):
                self._path.rename(part)
                self._path = part
        return AbortOutcome(kept=keep, ever_written=self._ever_written)
