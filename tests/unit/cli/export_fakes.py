"""Fakes the ``export`` command's tests share: a frame landing on one item, and one
landing on a disk image read through a version's views."""

from __future__ import annotations

from typing import Any, cast

from support.fakes import faithful_to
from synology_apm_repo.sdk import (
    ApmRepoError,
    DiskReadOptions,
    Located,
    NodeRef,
    OpenedItem,
    Unused,
    VersionFrame,
    VersionViews,
)
from synology_apm_repo.sdk.api import RawFrame
from synology_apm_repo.sdk.units.base import Node, Page, RestorableUnit
from synology_apm_repo.sdk.units.unit_provider import UnitProvider


@faithful_to(UnitProvider)
class ItemProvider(UnitProvider):
    """Hands back the one item a fake ``resolve()`` frame names."""

    def __init__(self, item: RestorableUnit) -> None:
        self._item = item

    def root(self) -> Node:
        raise AssertionError("not used")

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        raise AssertionError("not used")

    async def _open(self, node: Node) -> RestorableUnit:
        return self._item


def item_frame(item: RestorableUnit) -> RawFrame:
    """A resolved frame whose provider hands back ``item``."""
    return RawFrame(cast(Any, ItemProvider(item)), item)


@faithful_to(UnitProvider)
class DiskImageProvider(ItemProvider):
    """Hands back disk image ``image``: ``open_for_export`` records the options it is
    given in ``reads`` and opens it whole with ``fallback`` when one is given."""

    def __init__(
        self, image: RestorableUnit, reads: list[DiskReadOptions | None], fallback: ApmRepoError | None
    ) -> None:
        super().__init__(image)
        self._reads = reads
        self._fallback = fallback

    async def open_for_export(self, node: Node, disk: DiskReadOptions | None = None) -> OpenedItem:
        self._reads.append(disk)
        unused = Unused.KEEP if self._fallback is not None else (disk or DiskReadOptions()).unused
        return OpenedItem(await self.unit(node), unused, self._fallback)


@faithful_to(VersionViews)
class DiskImageViews:
    """A version's views whose one disk image is ``image``, read by a ``DiskImageProvider``
    recording into ``reads``."""

    def __init__(self, image: RestorableUnit, *, fallback: ApmRepoError | None = None) -> None:
        self.reads: list[DiskReadOptions | None] = []
        self._provider = DiskImageProvider(image, self.reads, fallback)

    def provider_for(self, ref: NodeRef) -> UnitProvider:
        return self._provider


def disk_image_frame(views: DiskImageViews, image: RestorableUnit) -> VersionFrame:
    """A frame landing on disk image ``image`` in a version read through ``views``."""
    nothing = cast(Any, None)
    return VersionFrame(nothing, nothing, nothing, cast(Any, views), Located(cast(Any, views), image))
