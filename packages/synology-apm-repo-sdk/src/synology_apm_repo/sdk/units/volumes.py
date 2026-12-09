"""``DiskViews``: a VM/PC/PS version's two views.

``DiskViews`` is itself the ``BrowseView`` provider: the files inside the version's
disk images. Its root lists the volumes by place on the disks, whatever disk or
container holds them, read with fs-inspect (the ``synology-fs-inspect`` package)
by ``units.volumes_tree``.

Its ``backup`` is the ``BackupView`` provider (``DeviceProvider``). It also reads the
disks for the volumes, so switching views reads nothing again, and tells it the blocks
those file systems use, for an export that reads only them
(``DeviceProvider.open_for_export``).
"""

from __future__ import annotations

import dataclasses
from collections.abc import AsyncGenerator, Hashable, Sequence
from contextlib import aclosing
from pathlib import Path
from typing import Self, override

from .._util.once import AsyncOnce
from ..catalog.version import Version
from ..dedup.export_sink import MetadataFacet
from ..dedup.repository import DedupRepo
from ..errors import NotRestorableError
from ..findings import Finding
from ..presentation.format import quote
from .base import (
    ContentSource,
    DirBatch,
    DiskProblem,
    GuestInfo,
    Node,
    Page,
    RestorableUnit,
    SkippedMetadata,
    VolumeFacts,
    WalkSkips,
)
from .device import DeviceProvider, DiskSlot
from .node_ref import NodeRef, canonical_ref_for
from .provider_kit import paginate
from .unit_provider import ClosableUnitProvider
from .views import BrowseView
from .volumes_tree import VolumeTree

#: The root's name.
ROOT_NAME = "Volumes"


@dataclasses.dataclass(frozen=True, slots=True)
class VolumesRoot:
    """The root: a version's volumes."""


class DiskViews(ClosableUnitProvider):
    """``ClosableUnitProvider`` (and ``SupportsNamedChildren``) for one VM/PC/PS version's
    ``BrowseView``, owning the version's ``BackupView`` provider (``backup``). Build one
    with ``create``."""

    restores_metadata = True

    def __init__(self, repo: DedupRepo, version: Version) -> None:
        version_ref = canonical_ref_for(repo, version, view=BrowseView())
        self._device = DeviceProvider(repo, version, used_ranges=self._used_ranges)
        self._ref = version_ref
        self._slots: AsyncOnce[list[DiskSlot]] = AsyncOnce(self._device.disks)
        self._tree = VolumeTree(version_ref, self.disks, self._open_disks)

    @classmethod
    async def create(cls, repo: DedupRepo, version: Version) -> Self:
        """Build the views of ``version``. No I/O happens here."""
        return cls(repo, version)

    @property
    def backup(self) -> DeviceProvider:
        """The version's ``BackupView``, its backup items. It lives as long as these views;
        closing them closes it."""
        return self._device

    async def disks(self) -> Sequence[DiskSlot]:
        """The version's disk images (``DeviceProvider.disks``), listed once."""
        return await self._slots.get()

    async def _open_disks(self) -> Sequence[ContentSource | DiskProblem]:
        return await self._device.disk_contents(list(await self.disks()))

    async def _used_ranges(self, image: Node) -> list[tuple[int, int]]:
        """What disk image ``image`` (a node of ``backup``)'s guest file systems use
        (``DeviceProvider.open_for_export``).

        Raises:
            NotRestorableError: ``image`` is not one of this version's disk images.
            ApmRepoError: Its file systems' map cannot be had: definite when the disks
                cannot be interpreted.
        """
        slot = next((s for s in await self.disks() if s.node.ref == image.ref), None)
        if slot is None:
            raise NotRestorableError(f"{quote(image.name)} is not a disk image of this version", ref=str(image.ref))
        return await self._tree.used_ranges(slot.place)

    async def volumes(self) -> Page:
        """The root's children, the volumes, and what it leaves out."""
        return await self._tree.volumes()

    async def guest(self) -> GuestInfo | None:
        """What the version's disks hold as a machine (``GuestInfo``); ``None`` when no
        disk was read or the disks cannot be interpreted.

        Raises:
            ApmRepoError: The repository failed to serve the disks.
        """
        return await self._tree.guest()

    async def volumes_on(self, image: NodeRef) -> list[Node]:
        """The volumes living on disk image ``image`` (its ``BackupView`` ref), in order."""
        return [
            n
            for n in (await self.volumes()).nodes
            if isinstance(n.of, VolumeFacts) and any(d.ref == image for d in n.of.disks)
        ]

    async def verify_guest(self, *, where: str, data: bool = False) -> list[Finding]:
        """Verifies the file systems inside the version's disks with fs-inspect's own checks:
        partition tables and volume managers, each readable volume's metadata and, when
        ``data``, every file's content. Each finding is ``Stage.DISK``, ``Stage.VOLUME`` or
        ``Stage.GUEST_FILE``, its path starting
        at ``where``; a disk or volume that cannot be read is one.

        Raises:
            StorageBackendError: The repository failed to serve the disks.
        """
        return await self._tree.verify(where=where, data=data)

    @override
    async def close(self) -> None:
        """Release the version's disks, if opened, and its ``backup``."""
        try:
            await self._tree.close()
        finally:
            await self._device.close()

    # -- UnitProvider -------------------------------------------------

    @override
    def root(self) -> Node:
        """The version's volumes. No I/O."""
        return Node(ref=self._ref, name=ROOT_NAME, is_leaf=False, handle=VolumesRoot())

    @override
    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        """A folder's children: the root's volumes, or a folder's entries.

        Raises:
            NotFoundError: The volume is gone.
            DataCorruptError: A folder's structures are damaged.
        """
        if isinstance(node.handle, VolumesRoot):
            page = await self.volumes()
            return Page(paginate(page.nodes, offset, limit), page.notes)
        return await self._tree.children(node, offset=offset, limit=limit)

    async def child_named(self, node: Node, segment: str, *, human: bool) -> Node | None:
        """``SupportsNamedChildren.child_named``: a volume by its name (``human``) or its
        key, or a folder's entry by its name, found without listing pages.

        Raises:
            DataCorruptError: A folder's structures are damaged.
        """
        if isinstance(node.handle, VolumesRoot):
            return await self._tree.volume_named(segment, human=human)
        return await self._tree.child_named(node, segment)

    @override
    async def _walk_tree(
        self, node: Node, depth: int, max_depth: int | None, skips: WalkSkips
    ) -> AsyncGenerator[DirBatch, None]:
        """The root's volumes, page by page; below a volume, fs-inspect's walk
        (``VolumeTree.walk``)."""
        walked = super()._walk_tree if isinstance(node.handle, VolumesRoot) else self._tree.walk
        async with aclosing(walked(node, depth, max_depth, skips)) as batches:
            async for batch in batches:
                yield batch

    @override
    async def _open(self, node: Node) -> RestorableUnit:
        """Open a guest file as a restorable unit.

        Raises:
            NotFoundError: Its volume is gone.
            NotRestorableError: ``node`` is a folder.
        """
        return await self._tree.open(node)

    @override
    async def restore_metadata(self, node: Node, path: Path, facets: frozenset[MetadataFacet]) -> list[SkippedMetadata]:
        """Writes the ``facets`` of a guest file's or folder's metadata onto ``path``
        (``Fs.restore_metadata``).

        Raises:
            NotFoundError: Its volume is gone.
            ApmRepoError: Its metadata cannot be read.
        """
        return await self._tree.restore_metadata(node, path, facets)

    @override
    def link_key(self, node: Node) -> Hashable | None:
        """A guest file's volume and fs-inspect node: names of one node are hard links."""
        return self._tree.link_key(node)
