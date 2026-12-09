"""A disk image's content as an fs-inspect source."""

from __future__ import annotations

import asyncio
from typing import override

import fs_inspect as fi
from fs_inspect.aio import AsyncSource, LoopSource

from ....asynccache import Admit
from ....errors import ApmRepoError, Nature
from ...base import ContentSource, RandomAccessContent

#: Each nature, as the fs-inspect error a source raises: what the disk's data says (missing,
#: damaged, unsupported) leaves out only what it belongs to; the rest fails the call.
_BY_NATURE: dict[Nature, type[fi.FsInspectError]] = {
    Nature.DATA_MISSING: fi.DataMissingError,
    Nature.CORRUPT: fi.CorruptError,
    Nature.UNSUPPORTED: fi.UnsupportedError,
    Nature.PERMISSION_DENIED: fi.PermissionDeniedError,
    Nature.IO: fi.IoError,
    Nature.REQUEST: fi.IoError,
}


def _as_fs_inspect(exc: ApmRepoError) -> fi.FsInspectError:
    """``exc``, raised reading a disk, as the fs-inspect error of its nature."""
    return _BY_NATURE[exc.nature](str(exc))


#: The reads fs-inspect keeps in flight on a disk image (and so the blocks an export cuts
#: each window of a guest file into), and the volumes it opens at a time, each a chain of
#: dependent reads: a remote store's round trips overlap.
QUEUE_DEPTH = 8


class _ContentSource(AsyncSource):
    """A disk image's content, read by fs-inspect ``QUEUE_DEPTH`` reads at once: a read
    whose context is ``Admit.PASS`` through its ``once()``."""

    def __init__(self, content: ContentSource, size: int) -> None:
        self._content = content
        self._once = content.once()
        self._size = size

    @property
    @override
    def size(self) -> int:
        return self._size

    @property
    @override
    def queue_depth(self) -> int:
        return QUEUE_DEPTH

    @override
    async def read_into(self, offset: int, buf: memoryview, context: object, /) -> int:
        content = self._once if context is Admit.PASS else self._content
        try:
            n = await content.read_into(offset, buf)
        except ApmRepoError as exc:
            raise _as_fs_inspect(exc) from exc
        if n < len(buf):
            raise fi.DataMissingError(f"the disk image ends at {offset + n}, short of its size {self._size}")
        return n


class _RandomAccessSource(_ContentSource):
    """A disk image that says where its data is: fs-inspect skips what holds none and reads
    only the parts it needs."""

    def __init__(self, content: RandomAccessContent, size: int) -> None:
        super().__init__(content, size)
        self._random_access = content
        self._random_access_once = content.once()

    @override
    async def data_ranges(self, offset: int, length: int, /) -> list[tuple[int, int]]:
        try:
            return await self._random_access.data_ranges(offset, offset + length)
        except ApmRepoError as exc:
            raise _as_fs_inspect(exc) from exc

    @override
    async def read_batch(self, runs: list[tuple[int, memoryview, list[tuple[int, int]]]], context: object, /) -> None:
        """Every part of every run as one ``RandomAccessContent.read_ranges``, so the
        content plans the whole batch together."""
        content = self._random_access_once if context is Admit.PASS else self._random_access
        reads = [
            (offset + start, buf[start : start + length]) for offset, buf, parts in runs for start, length in parts
        ]
        try:
            await content.read_ranges(reads)
        except ApmRepoError as exc:
            raise _as_fs_inspect(exc) from exc


def disk_source(content: ContentSource, loop: asyncio.AbstractEventLoop) -> LoopSource:
    """``content`` (a disk image of known size) read by fs-inspect's threads as coroutines
    on ``loop``; where it says where its data is (``RandomAccessContent``), fs-inspect
    skips what holds none and reads only the parts it needs. A read whose fs-inspect read
    context is ``Admit.PASS`` (``GuestFile.once``'s, a verify's) reads ``content.once()``,
    every other read ``content``. Its errors reach fs-inspect by their nature
    (``fs_inspect.DataMissingError``, ``fs_inspect.CorruptError``, ``fs_inspect.IoError``...),
    each the cause of what it raises; an image shorter than its size is missing the rest, and
    a failure to say where its data is fails the call asking.

    Raises:
        ValueError: ``content``'s size is unknown.
    """
    size = content.size
    if size is None:
        raise ValueError("a disk image's size must be known to read its file systems")
    if isinstance(content, RandomAccessContent):
        return LoopSource(_RandomAccessSource(content, size), loop)
    return LoopSource(_ContentSource(content, size), loop)
