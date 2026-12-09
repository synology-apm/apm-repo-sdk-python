"""``GuestFile``: one file of a guest file system as content."""

from __future__ import annotations

from collections.abc import Awaitable, Buffer, Sequence
from typing import Self, override

import fs_inspect as fi
from fs_inspect.aio import AsyncFile

from ....asynccache import Admit
from ....dedup.dedup_file import (
    RandomAccessContent,
    checked_reads,
    read_into_length,
    writable_view,
)
from ._errors import sdk_error

#: Extent kinds whose bytes are read; the others read as zeros.
_READ_KINDS = frozenset({fi.ExtentKind.DATA, fi.ExtentKind.ABSENT})


class GuestFile(RandomAccessContent):
    """A guest file's main stream, read through fs-inspect (a file opened through its folder's
    read-ahead serves the bytes a batch already read from memory). ``data_ranges`` leaves out its holes and
    zero ranges, ``read_ranges`` is one ``File.read_ranges``, and ``queue_depth`` is its
    volume's. An export reads each window as one ``read_ranges``. Build one with ``open``."""

    def __init__(self, file: AsyncFile, path: str) -> None:
        self._file = file
        self._path = path
        self._extents: list[tuple[int, int]] | None = None

    @classmethod
    async def open(cls, opening: Awaitable[AsyncFile], path: str) -> Self:
        """The file ``opening`` opens (``AsyncFs.open``, or ``AsyncReadAhead.open`` for a file
        its folder's read-ahead may read), at guest ``path``.

        Raises:
            NotFoundError: There is no such node.
            InvalidArgumentError: It is not a regular file.
        """
        try:
            file = await opening
        except fi.FsInspectError as exc:
            raise sdk_error(exc, path) from exc
        return cls(file, path)

    @override
    def once(self) -> GuestFile:
        """See ``units.base.ContentSource.once``: the same opened file, its disk's reads for it
        made through the disk's own ``once()`` (fs-inspect's read context ``Admit.PASS``,
        ``disk_source``). It takes what its folder's read-ahead already read and starts no
        batch."""
        return GuestFile(self._file.with_read_context(Admit.PASS), self._path)

    @property
    @override
    def size(self) -> int:
        return self._file.size

    @override
    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        """``ContentSource.read_into``.

        Raises:
            DataMissingError: Part of the range is not in the backup, though the file
                was not marked so (``Node.access``).
            DataCorruptError: The file system's structures are damaged.
        """
        view = writable_view(buf)
        n = read_into_length(offset, view, self._file.size)
        if n == 0:
            return 0
        try:
            got: int = await self._file.read_at(offset, view[:n])
        except fi.FsInspectError as exc:
            raise sdk_error(exc, self._path) from exc
        return got

    async def _data_extents(self) -> list[tuple[int, int]]:
        """``(offset, length)`` of every range read rather than zero, ascending."""
        if self._extents is None:
            try:
                extents = await self._file.extents()
            except fi.FsInspectError as exc:
                raise sdk_error(exc, self._path) from exc
            self._extents = [
                (e.range.offset, e.range.length) for e in extents if e.kind in _READ_KINDS and e.range.length
            ]
        return self._extents

    @override
    def queue_depth(self) -> int:
        """``ReadIntoContent.queue_depth``: its volume's."""
        return self._file.queue_depth

    @override
    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        """``RandomAccessContent.data_ranges``.

        Raises:
            ValueError: ``[start, end)`` is not a range.
        """
        if not 0 <= start <= end:
            raise ValueError(f"data_ranges({start}, {end}) is not a range")
        out = []
        for offset, length in await self._data_extents():
            lo, hi = max(offset, start), min(offset + length, end)
            if lo < hi:
                out.append((lo, hi - lo))
        return out

    @override
    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        """``RandomAccessContent.read_ranges``: one ``File.read_ranges``, which hands
        the reads' mapped data to its disk as batches.

        Raises:
            ValueError: A read starts before 0 or reaches past the end.
            TypeError: A ``buf`` is read-only.
            InvalidArgumentError: Two reads overlap.
            DataMissingError: Part of a read is not in the backup, though the file
                was not marked so (``Node.access``).
            DataCorruptError: The file system's structures are damaged.
        """
        targets = [(offset, view) for offset, view in checked_reads(reads, self._file.size) if len(view)]
        if not targets:
            return
        try:
            await self._file.read_ranges(targets)
        except fi.FsInspectError as exc:
            raise sdk_error(exc, self._path) from exc
