"""``VersionViews``: every view of one version, the one way to read a version in a
``View`` and to find where a ref lands in it (``locate``)."""

from __future__ import annotations

import dataclasses
from abc import ABC, abstractmethod
from typing import override

from .._util.closing import AsyncClosing, close_each
from ..asynccache import AsyncKeyedCache
from ..catalog.version import Version
from ..catalog.workload import DEVICE_TARGET_TYPES, workload_by_id
from ..dedup.repository import DedupRepo
from ..errors import InvalidArgumentError, NotFoundError, NotRestorableError
from ..presentation.format import quote
from .base import GuestInfo, Node, RestorableUnit, UnitKind, VolumeFacts
from .dispatch import provider_for, saas_provider_for
from .node_ref import NodeRef, RefKind, canonical_ref_for
from .other_view import BackupItemMatch, DiskImageMatch, OtherViewMatch, VolumePathMatch
from .resolve import deepest, find_node, not_in_folder
from .saas.raw_object import RawObjectProvider
from .saas.stream import SaasStreamCache
from .unit_provider import ClosableUnitProvider
from .views import BackupView, BrowseView, ObjectIndexView, View
from .volumes import DiskViews

#: The segments a ref (human or canonical) spends on its catalog, workload and version.
_VERSION_SEGMENTS = 3


@dataclasses.dataclass(frozen=True, slots=True)
class Located:
    """A node a ref names in its version, read through ``views``.

    Attributes:
        views: The version's views, which own what reads ``node``.
        node: The node.
    """

    views: VersionViews
    node: Node

    @property
    def provider(self) -> ClosableUnitProvider:
        """What reads ``node`` (``views.provider_for(node.ref)``)."""
        return self.views.provider_for(self.node.ref)

    async def unit(self) -> RestorableUnit:
        """The restorable item ``node`` names (``UnitProvider.unit``). It reads through
        ``views``, so close them only once done with the item.

        Raises:
            NotRestorableError: The node is a folder, or cannot be read.
            ApmRepoError: Opening it failed (as for ``UnitProvider.unit``).
        """
        if not self.node.is_leaf:
            raise NotRestorableError(f"{quote(self.node.name)} is not a single restorable item")
        return await self.provider.unit(self.node)


@dataclasses.dataclass(frozen=True, slots=True)
class Elsewhere:
    """A ref that names nothing in the view it was read in, but something in its
    version's other view.

    Attributes:
        match: What it names there.
    """

    match: OtherViewMatch


@dataclasses.dataclass(frozen=True, slots=True)
class Missing:
    """A ref that names nothing in its version, in any view.

    Attributes:
        error: Where its segments stop matching, to raise or show.
    """

    error: NotFoundError


type Location = Located | Elsewhere | Missing
"""Where a ref lands in its version (``VersionViews.locate``)."""


class VersionViews(AsyncClosing, ABC):
    """Every view of one version: the providers reading it in each ``View``, opened on
    first use and owned by this object, closed with it. Build one with
    ``Catalog.open_version`` or ``Repository.open_version``.

    A version of disks reads in ``BrowseView`` (its volumes) and ``BackupView`` (its
    backup items) and switches between them (``other``); any other version reads the same
    in both, and a SaaS version also in an ``ObjectIndexView``.
    """

    def __init__(self, repo: DedupRepo, version: Version, saas_streams: SaasStreamCache) -> None:
        self._repo = repo
        self._version = version
        self._saas_streams = saas_streams
        self._ref = canonical_ref_for(repo, version, view=BrowseView())
        self._closed = False

    @staticmethod
    def of(repo: DedupRepo, version: Version, saas_streams: SaasStreamCache) -> VersionViews:
        """The views of ``version``, by its shape. Opens nothing."""
        if version.holds_disks:
            return DiskVersionViews(repo, version, saas_streams)
        return ItemVersionViews(repo, version, saas_streams)

    @property
    def version(self) -> Version:
        """The version these views read."""
        return self._version

    @property
    @abstractmethod
    def views(self) -> tuple[View, ...]:
        """The views this version reads differently in, ``BrowseView`` and ``BackupView``
        for a version of disks; ``BrowseView`` and, for a SaaS version, an
        ``ObjectIndexView`` for any other."""

    @property
    @abstractmethod
    def other(self) -> ViewSwitch | None:
        """How to switch between a version of disks' two views; ``None`` for any other
        version, which reads the same in both."""

    @abstractmethod
    async def provider(self, view: View) -> ClosableUnitProvider:
        """What reads this version in ``view``; the same object on every call, so switching
        views reads nothing again. It lives as long as these views.

        Raises:
            InvalidArgumentError: ``view`` is an ``ObjectIndexView`` and this is not a SaaS
                version.
            NotFoundError: The ``ObjectIndexView``'s ``object_db_id`` is malformed or names
                another stream.
            RuntimeError: These views are closed.
        """

    @abstractmethod
    def provider_for(self, ref: NodeRef) -> ClosableUnitProvider:
        """What reads ``ref``, a node's ref this version gave: the provider of its view,
        already opened by ``provider`` or ``locate``.

        Raises:
            RuntimeError: That view was never opened, or these views are closed.
        """

    async def guest(self) -> GuestInfo | None:
        """What a version of disks holds as a machine: its operating systems, the
        firmware it boots under, the partition scheme of each disk holding data and where
        the systems mount its volumes (``GuestInfo``). Opens the version's disks as one
        set; read once, only when asked, and the only read of the guest systems'
        configuration. ``None`` for any other version, and when no disk could be read or
        the disks cannot be interpreted.

        Raises:
            ApmRepoError: The repository failed to serve the disks.
            RuntimeError: These views are closed.
        """
        return None

    async def locate(self, view: View, ref: NodeRef) -> Location:
        """Where ``ref`` lands read in ``view`` (its own view is ignored): the node it
        names, else what it names in the other view of a version of disks, else
        ``Missing``. A version with one view reads ``BackupView`` as ``BrowseView``.

        Args:
            view: The view to read ``ref`` in.
            ref: A canonical ref of this version, or a human ref whose first three
                segments name it.

        Raises:
            InvalidArgumentError: ``ref`` is raw or a canonical ref of another version, a
                human segment matches several children, or ``view`` does not apply (as
                for ``provider``).
            ApmRepoError: Reading the folders on the way failed.
            RuntimeError: These views are closed.
        """
        if ref.kind is RefKind.RAW:
            raise InvalidArgumentError("a raw ref names no place in a version", ref=str(ref))
        if ref.kind is RefKind.CANONICAL and ref.segments[:_VERSION_SEGMENTS] != self._ref.segments:
            raise InvalidArgumentError("not a canonical ref of this version", ref=str(ref))
        view = self._read_view(view)
        provider = await self.provider(view)
        ref = ref.in_view(view)
        below = ref.segments[_VERSION_SEGMENTS:]
        human = ref.kind is RefKind.HUMAN
        if human:
            node, depth = await deepest(provider, below, human=True)
            found = node if depth == len(below) else None
        else:
            found = await find_node(provider, ref)
            depth = len(below) if found is not None else (await deepest(provider, below, human=False))[1]
        if found is not None:
            return Located(self, found)
        if (match := await self._elsewhere(ref, below)) is not None:
            return Elsewhere(match)
        stop = depth if human else min(depth, len(below) - 1)
        return Missing(not_in_folder(ref, _VERSION_SEGMENTS + stop))

    def _read_view(self, view: View) -> View:
        """The view this version reads ``view`` as."""
        return view

    async def _elsewhere(self, ref: NodeRef, below: tuple[str, ...]) -> OtherViewMatch | None:
        """What ``ref`` (``below`` its segments under the version), which names nothing in
        its view, names in the other; ``None`` for a version with one view."""
        del ref, below
        return None

    @abstractmethod
    async def _opened(self) -> list[ClosableUnitProvider]:
        """Every provider opened so far, settled; none opens after."""

    @override
    async def close(self) -> None:
        """Close every provider these views opened. Idempotent.

        Raises:
            ExceptionGroup: Providers failed to close; every one was still attempted.
        """
        self._closed = True
        errors = await close_each(p.close for p in await self._opened())
        if errors:
            raise ExceptionGroup("closing a version's views failed to close every provider", errors)

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("these views are closed")

    def _no_object_index(self) -> InvalidArgumentError:
        return InvalidArgumentError(
            f"a {self._version.target_type} version has no object index; only a SaaS version does",
            ref=self._version.version_uid,
        )


class DiskVersionViews(VersionViews):
    """The views of a version of disks (VM, PC, PS): its volumes (``BrowseView``, a
    ``DiskViews``) and its backup items (``BackupView``, that ``DiskViews``' ``backup``)."""

    def __init__(self, repo: DedupRepo, version: Version, saas_streams: SaasStreamCache) -> None:
        super().__init__(repo, version, saas_streams)
        self._disks: AsyncKeyedCache[None, DiskViews] = AsyncKeyedCache(self._open)
        self._switch = ViewSwitch(self)

    @property
    @override
    def views(self) -> tuple[View, ...]:
        return (BrowseView(), BackupView())

    @property
    @override
    def other(self) -> ViewSwitch:
        return self._switch

    async def disk_views(self) -> DiskViews:
        """The version's ``DiskViews``, opened on first use.

        Raises:
            RuntimeError: These views are closed.
        """
        return await self._disks.resolve(None)

    async def _open(self, _key: None) -> DiskViews:
        self._check_open()
        return await DiskViews.create(self._repo, self._version)

    @override
    async def guest(self) -> GuestInfo | None:
        return await (await self.disk_views()).guest()

    @override
    async def provider(self, view: View) -> ClosableUnitProvider:
        match view:
            case BrowseView():
                return await self.disk_views()
            case BackupView():
                return (await self.disk_views()).backup
            case ObjectIndexView():
                raise self._no_object_index()

    @override
    def provider_for(self, ref: NodeRef) -> ClosableUnitProvider:
        self._check_open()
        disks = self._disks.lookup(None, None)
        if disks is None:
            raise RuntimeError("this version's views were never opened")
        match ref.view:
            case BrowseView():
                return disks
            case BackupView():
                return disks.backup
            case ObjectIndexView():
                raise self._no_object_index()

    @override
    async def _elsewhere(self, ref: NodeRef, below: tuple[str, ...]) -> OtherViewMatch | None:
        if not below:
            return None
        disks = await self.disk_views()
        version_ref = dataclasses.replace(ref, segments=ref.segments[:_VERSION_SEGMENTS])
        human = ref.kind is RefKind.HUMAN
        match ref.view:
            case BrowseView():
                return await _backup_item(disks, below, human=human, version_ref=version_ref)
            case BackupView():
                return await _volume_path(disks, below, human=human, given=ref, version_ref=version_ref)
            case ObjectIndexView():
                return None

    @override
    async def _opened(self) -> list[ClosableUnitProvider]:
        opened = await self._disks.settle_all()
        self._disks.invalidate()
        return list(opened.values())


class ItemVersionViews(VersionViews):
    """The views of any version other than one of disks (FS, SaaS): one tree read the same
    in ``BrowseView`` and ``BackupView``, and for a SaaS version its object index
    (``ObjectIndexView``)."""

    def __init__(self, repo: DedupRepo, version: Version, saas_streams: SaasStreamCache) -> None:
        super().__init__(repo, version, saas_streams)
        self._providers: AsyncKeyedCache[View, ClosableUnitProvider] = AsyncKeyedCache(self._open)

    @property
    @override
    def views(self) -> tuple[View, ...]:
        return (BrowseView(), ObjectIndexView()) if self._version.is_saas else (BrowseView(),)

    @property
    @override
    def other(self) -> None:
        return None

    @override
    def _read_view(self, view: View) -> View:
        return self._key(view)

    def _key(self, view: View) -> View:
        match view:
            case BrowseView() | BackupView():
                return BrowseView()
            case ObjectIndexView():
                if self._version.target_type in DEVICE_TARGET_TYPES:
                    raise self._no_object_index()
                return view

    async def _open(self, view: View) -> ClosableUnitProvider:
        self._check_open()
        version = self._version
        if version.target_type in DEVICE_TARGET_TYPES:
            return await provider_for(self._repo, version)
        if isinstance(view, ObjectIndexView):
            return await RawObjectProvider.create(self._repo, version, self._saas_streams, view=view)
        workload = await workload_by_id(self._repo, version.workload_id)
        if workload is None:
            return await RawObjectProvider.create(self._repo, version, self._saas_streams)
        return await saas_provider_for(self._repo, workload, version, self._saas_streams)

    @override
    async def provider(self, view: View) -> ClosableUnitProvider:
        return await self._providers.resolve(self._key(view))

    @override
    def provider_for(self, ref: NodeRef) -> ClosableUnitProvider:
        self._check_open()
        opened = self._providers.lookup(self._key(ref.view), None)
        if opened is None:
            raise RuntimeError(f"this version was never opened in {ref.view}")
        return opened

    @override
    async def _opened(self) -> list[ClosableUnitProvider]:
        opened = await self._providers.settle_all()
        self._providers.invalidate()
        return list(opened.values())


class ViewSwitch:
    """How a version of disks switches between its volumes (``BrowseView``) and its backup
    items (``BackupView``): ``VersionViews.other``."""

    def __init__(self, views: DiskVersionViews) -> None:
        self._views = views

    @property
    def views(self) -> tuple[View, View]:
        """The two views switched between."""
        return (BrowseView(), BackupView())

    def other(self, view: View) -> View:
        """The view a switch from ``view`` goes to.

        Raises:
            InvalidArgumentError: ``view`` is an ``ObjectIndexView``.
        """
        match view:
            case BrowseView():
                return BackupView()
            case BackupView():
                return BrowseView()
            case ObjectIndexView():
                raise InvalidArgumentError("only a browse or backup view switches", ref=str(view))

    async def counterpart(self, located: Located) -> NodeRef:
        """Where ``located`` is in the other view: a volume (or a place in it) living on
        one disk stands for that disk's image, a disk image for the first volume on it;
        anything else stands for the other view's root.

        Raises:
            InvalidArgumentError: ``located`` is not of these views.
        """
        if located.views is not self._views:
            raise InvalidArgumentError("not a place in this version", ref=str(located.node.ref))
        disks = await self._views.disk_views()
        ref = located.node.ref
        below = ref.extra_segments
        match ref.view:
            case BackupView():
                slot = next((s for s in await disks.disks() if s.node.ref.extra_segments == below), None)
                found = await disks.volumes_on(slot.node.ref) if slot is not None else []
                return found[0].ref if found else disks.root().ref
            case BrowseView():
                volume = await disks.child_named(disks.root(), below[0], human=False) if below else None
                facts = volume.of if volume is not None else None
                if isinstance(facts, VolumeFacts) and len(facts.disks) == 1:
                    return facts.disks[0].ref
                return disks.backup.root().ref
            case ObjectIndexView():
                raise InvalidArgumentError("only a browse or backup view switches", ref=str(ref))


async def _backup_item(
    disks: DiskViews, below: tuple[str, ...], *, human: bool, version_ref: NodeRef
) -> OtherViewMatch | None:
    """What ``below`` (the segments under ``version_ref``, a ``BrowseView`` ref) names in
    the version's backup items: a disk image it goes through, or a whole backup item."""
    node, depth = await deepest(disks.backup, below, human=human)
    if depth == 0:
        return None
    backup = version_ref.in_view(BackupView())
    if node.is_leaf and node.kind is UnitKind.DISK_IMAGE:
        volumes = tuple(
            version_ref.child(v.name if human else v.ref.segments[-1]) for v in await disks.volumes_on(node.ref)
        )
        return DiskImageMatch(backup.child(*below[:depth]), version_ref, volumes)
    if depth < len(below):
        return None
    return BackupItemMatch(backup.child(*below), version_ref)


async def _volume_path(
    disks: DiskViews, below: tuple[str, ...], *, human: bool, given: NodeRef, version_ref: NodeRef
) -> OtherViewMatch | None:
    """``given`` (a ``BackupView`` ref, ``below`` its segments under ``version_ref``) when it
    names a place in the version's volumes."""
    _, depth = await deepest(disks, below, human=human)
    if depth < len(below):
        return None
    return VolumePathMatch(given.in_view(BrowseView()), version_ref)
