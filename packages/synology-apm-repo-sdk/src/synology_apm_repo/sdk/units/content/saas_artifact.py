"""``LazyArtifact``: the shared ``ContentSource`` for application-layer
artifacts assembled in memory (Mail's ``.eml``, Calendar's ``.ics``,
Contact's CSV, a Site List's values, a Teams transcript's HTML); each
provider supplies only a ``build`` callback. The whole artifact is held in
memory, which for a Teams transcript is the entire rendered history.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Buffer, Callable
from typing import override

from ...asynccache import Admit
from ...dedup.dedup_file import (
    DEFAULT_STREAM_BLOCK,
    ReadIntoContent,
    read_into_length,
    validate_read_args,
    writable_view,
)
from ...dedup.export_scheduler import ExportContext
from ...dedup.export_sink import ExportWriter
from ...dedup.extent import ExportResult, Spans


class LazyArtifact(ReadIntoContent):
    """Implements ``ContentSource`` around an ``async build(admit) -> bytes``
    callback, run once on the first ``read``/``stream``/``export_range``/
    ``planned_bytes`` and kept; whatever ``build`` raises surfaces there.
    ``build`` reads the objects it assembles from as ``admit`` says: this
    content builds with ``Admit.CACHE``. Construction does no I/O.
    """

    def __init__(self, build: Callable[[Admit], Awaitable[bytes]]) -> None:
        self._build = build
        self._bytes: bytes | None = None

    async def _ensure_built(self) -> bytes:
        if self._bytes is None:
            self._bytes = await self._build(Admit.CACHE)
        return self._bytes

    @property
    @override
    def size(self) -> int | None:
        """``None`` until the artifact has been assembled by a read, stream,
        export or ``planned_bytes`` call."""
        return None if self._bytes is None else len(self._bytes)

    @override
    def once(self) -> LazyArtifact:
        """See ``units.base.ContentSource.once``: an artifact serving this one's
        bytes if it is built by then, else building its own with
        ``Admit.PASS``, kept only by itself."""

        async def build(admit: Admit) -> bytes:
            del admit  # a read made once always passes
            return self._bytes if self._bytes is not None else await self._build(Admit.PASS)

        return LazyArtifact(build)

    @override
    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        view = writable_view(buf)
        data = await self._ensure_built()
        n = read_into_length(offset, view, len(data))
        view[:n] = memoryview(data)[offset : offset + n]
        return n

    @override
    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        validate_read_args(offset, length)
        data = await self._ensure_built()
        if length is None:
            length = len(data) - offset
        return data[offset : offset + length]

    @override
    async def views(self, block: int = DEFAULT_STREAM_BLOCK) -> AsyncIterator[tuple[int, memoryview]]:
        # Built first: the blocks need the size, None until then.
        data = memoryview(await self._ensure_built())
        for pos in range(0, len(data), block):
            yield pos, data[pos : pos + block]

    @override
    async def stream(self, block: int = DEFAULT_STREAM_BLOCK) -> AsyncIterator[tuple[int, bytes]]:
        # Built first: the blocks need the size, None until then.
        data = await self._ensure_built()
        pos = 0
        while pos < len(data):
            n = min(block, len(data) - pos)
            yield pos, data[pos : pos + n]
            pos += n

    @override
    async def export_range(
        self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /, *, within: Spans | None = None
    ) -> ExportResult:
        """``ReadIntoContent.export_range`` of the assembled artifact, assembled
        first, so ``size`` is known afterwards.

        Raises:
            ValueError: The range is not inside the artifact."""
        await self._ensure_built()
        return await super().export_range(writer, start, end, ctx, within=within)

    @override
    async def planned_bytes(self, start: int, end: int, /) -> int:
        await self._ensure_built()
        return await super().planned_bytes(start, end)
