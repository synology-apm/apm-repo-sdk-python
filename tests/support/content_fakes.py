"""``ReadsThroughRead``, the ``read_into``/``views`` of a fake ``ContentSource``
that defines only ``read``/``stream``; ``BlockingContentSource``, a
``ContentSource`` whose export runs until cancelled, for tests that inspect a
job's or a screen's mid-export state; ``CollectingWriter``, an ``ExportWriter``
that records what is written; and ``TreeProvider``, a fixed tree of nodes over
given contents."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Buffer, Mapping
from typing import Self

from support.fakes import faithful_to
from synology_apm_repo.sdk import Page
from synology_apm_repo.sdk.errors import NotRestorableError
from synology_apm_repo.sdk.export import ExportContext, ExportResult, ExportWriter, Holes, SinkCaps
from synology_apm_repo.sdk.units.base import ContentSource, Node, RestorableUnit
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.unit_provider import UnitProvider


@faithful_to(ContentSource)
class ReadsThroughRead:
    """Base of a fake ``ContentSource``: ``read_into`` copies what the fake's
    ``read`` returns and ``views`` yields what its ``stream`` does, so a fake
    whose ``read``/``stream`` fail the test fails it through these too."""

    async def read(self, offset: int = 0, length: int | None = None) -> bytes | bytearray:
        raise NotImplementedError

    def stream(self, block: int = 0) -> AsyncIterator[tuple[int, bytes | bytearray]]:
        raise NotImplementedError

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        view = memoryview(buf).cast("B")
        data = await self.read(offset, len(view))
        view[: len(data)] = data
        return len(data)

    def views(self, block: int = 0) -> AsyncIterator[tuple[int, memoryview]]:
        async def _gen() -> AsyncIterator[tuple[int, memoryview]]:
            async for pos, chunk in self.stream(block):
                yield pos, memoryview(chunk)

        return _gen()

    def once(self) -> Self:
        return self


@faithful_to(ContentSource)
class BlockingContentSource(ReadsThroughRead):
    """``export_range`` records that it ``started`` and the ``holes`` it
    received, then parks until cancelled, setting ``cancelled``. ``read`` and
    ``stream`` fail the test."""

    size = 4096

    def __init__(self) -> None:
        self.started = False
        self.cancelled = False
        self.received_holes: Holes | None = None

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("BlockingContentSource is never read")

    def stream(self, block: int = 0) -> AsyncIterator[tuple[int, bytes]]:
        raise AssertionError("BlockingContentSource is never streamed")

    async def planned_bytes(self, start: int, end: int, /) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        self.started = True
        self.received_holes = ctx.options.holes
        try:
            await asyncio.Event().wait()  # never set: only cancellation ends this
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        raise AssertionError("unreachable: this export ends only by cancellation")


@faithful_to(ExportWriter)
class CollectingWriter:
    """Records each ``write_at`` call, the one ``ExportWriter`` method a content's
    ``export_range`` uses for its data; it has no zero-fill to write (sparse, not
    preallocated)."""

    def __init__(self) -> None:
        self.writes: list[tuple[int, bytes]] = []
        self.caps = SinkCaps()
        self.preallocated = False

    async def write_at(self, offset: int, data: bytes | memoryview) -> None:
        self.writes.append((offset, bytes(data)))


@faithful_to(UnitProvider)
class TreeProvider(UnitProvider):
    """A tree of ``Node``s keyed by parent ref; ``contents`` maps a leaf's
    ref to its content, and ``unit`` of any other node raises
    ``NotRestorableError``."""

    def __init__(
        self, root: Node, children: dict[NodeRef, list[Node]], contents: Mapping[NodeRef, ContentSource]
    ) -> None:
        self._root = root
        self._children = children
        self._contents = contents

    def root(self) -> Node:
        return self._root

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        return Page(self._children.get(node.ref, []))

    async def _open(self, node: Node) -> RestorableUnit:
        if node.ref not in self._contents:
            raise NotRestorableError(f"{node.name!r} has no content")
        return RestorableUnit(ref=node.ref, name=node.name, is_leaf=True, content=self._contents[node.ref])
