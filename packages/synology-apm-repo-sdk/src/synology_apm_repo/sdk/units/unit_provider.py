"""``UnitProvider``, the contract every workload provider (Device, FS, SaaS, ...)
implements over ``units.base``'s ``Node``/``Page``/``RestorableUnit``, and
``ClosableUnitProvider``, the one that owns open resources.
"""

from __future__ import annotations

import dataclasses
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Hashable
from contextlib import aclosing
from pathlib import Path
from types import TracebackType
from typing import Any, ClassVar, Self, final, override

from ..dedup.export_sink import MetadataFacet
from ..errors import ApmRepoError, NotRestorableError
from ..presentation.format import quote
from ..presentation.wording import unavailable_text
from .base import (
    DirBatch,
    Node,
    Page,
    RestorableUnit,
    SkippedMetadata,
    TreeWalkOptions,
    Unavailable,
    WalkOrder,
    WalkSkips,
)
from .disk_read import DiskReadOptions, OpenedItem

_WHOLE_TREE = TreeWalkOptions()


class UnitProvider(ABC):
    """One workload version's browsable tree.

    ``root`` is sync and does no I/O; ``children`` and ``unit`` are async in every
    implementation, and ``walk`` hands out an async iterator. Closing is
    ``ClosableUnitProvider``'s contract. A provider implements ``root``, ``children``
    and ``_open``; ``unit`` is the one entry that reads a node's content, and a
    subclass that redefines it is a ``TypeError`` when it is defined.
    ``open_for_export`` is the one way an export opens an item; a provider whose disk
    images read as the caller's ``DiskReadOptions`` say overrides it. ``walk`` is the
    one way to go through a subtree; a provider with a faster way to walk some of its
    subtrees overrides ``_walk_tree``. ``restores_metadata`` says whether
    ``restore_metadata`` writes anything.
    """

    #: Whether ``restore_metadata`` writes anything for any of its nodes; a folder
    #: export writes its folders' metadata only when it does.
    restores_metadata: ClassVar[bool] = False

    @override
    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if "unit" in vars(cls):
            raise TypeError(f"{cls.__name__} redefines UnitProvider.unit; implement _open instead")

    @abstractmethod
    def root(self) -> Node:
        """The tree's root node."""

    @abstractmethod
    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        """One page of ``node``'s children in a stable order: ``limit``
        entries from ``offset``, or all remaining when ``limit`` is
        ``None``, with the folder's notes. A leaf has none.

        Raises:
            ApmRepoError: The folder cannot be listed.
        """

    def walk(self, node: Node, options: TreeWalkOptions = _WHOLE_TREE) -> TreeWalk:
        """Every folder from ``node`` down, each with all its entries, in ``options.order``
        (``TreeWalk``).

        A folder that cannot be listed comes with ``DirBatch.failed`` and the walk goes on;
        the walk does not go below a leaf.
        """
        return TreeWalk(self, node, options)

    async def _walk_tree(
        self, node: Node, depth: int, max_depth: int | None, skips: WalkSkips
    ) -> AsyncGenerator[DirBatch, None]:
        """``node``'s batch (at ``depth``), then each of its subfolders' subtrees in turn,
        stopping above level ``max_depth`` and leaving out the subfolders in ``skips`` when
        it reaches them: ``children`` page by page. A provider with a faster way to walk a
        subtree overrides it for that subtree."""
        try:
            page = await self.children(node)
        except ApmRepoError as exc:
            yield DirBatch(node, depth, [], failed=exc)
            return
        yield DirBatch(node, depth, page.nodes, page.notes)
        if max_depth is not None and depth + 1 >= max_depth:
            return
        for child in page.nodes:
            if not child.is_leaf and child not in skips:
                async with aclosing(self._walk_tree(child, depth + 1, max_depth, skips)) as below:
                    async for batch in below:
                        yield batch

    @final
    async def unit(self, node: Node) -> RestorableUnit:
        """Open ``node`` as a restorable unit. A caller reading it once (an export, a
        ``cat``) reads its content's ``once()``, so what it reads is not kept in the caches.

        Raises:
            NotRestorableError: ``node`` has no restorable content: a container, or a leaf
                whose ``access`` is ``Unavailable`` (raised before any read).
            ApmRepoError: Opening it failed: its data is missing, damaged or unsupported,
                or the store failed.
        """
        if isinstance(node.access, Unavailable):
            raise NotRestorableError(f"{quote(node.name)}: {unavailable_text(node.access)}", ref=str(node.ref))
        return await self._open(node)

    async def open_for_export(self, node: Node, disk: DiskReadOptions | None = None) -> OpenedItem:
        """Open ``node`` for an export: the one way every export opens an item, its
        content read once (``ContentSource.once``). A disk image is read as ``disk`` says (default
        ``DiskReadOptions()``) by the provider that lists it; any other node is its
        ``unit``.

        Raises:
            NotRestorableError: As for ``unit``.
            ApmRepoError: Opening it failed (as for ``unit``), or the repository failed to
                serve what tells a disk image's used blocks.
        """
        unit = await self.unit(node)
        return OpenedItem(dataclasses.replace(unit, content=unit.content.once()))

    async def restore_metadata(self, node: Node, path: Path, facets: frozenset[MetadataFacet]) -> list[SkippedMetadata]:
        """Writes the ``facets`` of ``node``'s own metadata (times, permissions, owner,
        extended attributes, ACL, named streams) onto ``path``, the file or folder it was
        exported to; a folder's after what it holds is written. Nothing by default: only a
        provider whose items carry such metadata writes any.

        Returns:
            The parts the destination did not take; the others are written.

        Raises:
            ApmRepoError: ``node``'s metadata cannot be read.
            OSError: A local disk is full.
        """
        return []

    def link_key(self, node: Node) -> Hashable | None:
        """What ``node`` is the same file as: leaves with equal keys are hard links to one
        file, which an export writes once and links. ``None`` (the default) when it is
        not known to be any other's."""
        return None

    @abstractmethod
    async def _open(self, node: Node) -> RestorableUnit:
        """Open ``node`` for ``unit``, its only caller; ``node.access`` is ``Readable``.

        Raises:
            NotRestorableError: ``node`` is a container, or its data turns out to be missing.
        """


class TreeWalk:
    """A walk through a subtree (``UnitProvider.walk``): an async iterator of its
    folders' ``DirBatch`` values. ``skip`` keeps it out of a folder it has not gone
    into yet; ``aclose`` (or ``contextlib.aclosing``) stops it."""

    def __init__(self, provider: UnitProvider, node: Node, options: TreeWalkOptions) -> None:
        self._skips = WalkSkips()
        batches: AsyncGenerator[DirBatch, None]
        if options.max_depth is not None and options.max_depth < 1:
            batches = _nothing()
        else:
            batches = provider._walk_tree(node, 0, options.max_depth, self._skips)  # noqa: SLF001 - its own walk
            if options.order is WalkOrder.POST_ORDER:
                batches = _post_order(batches)
        self._batches = batches

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> DirBatch:
        return await anext(self._batches)

    def skip(self, folder: Node) -> None:
        """Do not go into ``folder``, a folder of a batch already handed out: no batch of it
        or of anything below it comes. A folder the walk has gone into already (in
        ``WalkOrder.POST_ORDER``, every folder handed out) is not affected."""
        self._skips.add(folder)

    async def aclose(self) -> None:
        """Stops the walk."""
        await self._batches.aclose()


async def _nothing() -> AsyncGenerator[DirBatch, None]:
    return
    yield  # an async generator that yields nothing


async def _post_order(batches: AsyncGenerator[DirBatch, None]) -> AsyncGenerator[DirBatch, None]:
    """``batches``, each folder before those below it, as each folder after them: a
    folder is held until the next one at its level or above comes."""
    held: list[DirBatch] = []
    async with aclosing(batches) as walked:
        async for batch in walked:
            while held and held[-1].depth >= batch.depth:
                yield held.pop()
            held.append(batch)
    while held:
        yield held.pop()


class ClosableUnitProvider(UnitProvider):
    """A ``UnitProvider`` that owns open resources (SQLite sources, dedup
    files) and must be closed once done — with ``async with``, or by
    awaiting ``close`` directly.
    """

    @abstractmethod
    async def close(self) -> None:
        """Release what this provider opened."""

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()
