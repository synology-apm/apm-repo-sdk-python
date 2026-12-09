"""Fakes the UnitScreen Pilot tests drive the screen with: configurable and paged-tree
providers (``ConfigurableProvider``, ``PagedTreeProvider``), a version's views over them
(``FakeVersionViews``, ``FakeViewSwitch``, ``views_over``), a catalog/repository pair, a
minimal app hosting the screen, and an item's ``ExportTarget`` (``export_target``)."""

from __future__ import annotations

from typing import Any, cast

from textual.screen import Screen

from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.browser.core.app.cmd import AppCmd
from synology_apm_repo.browser.core.app.model import AppModel, ExportTarget
from synology_apm_repo.browser.core.app.msg import AppMsg
from synology_apm_repo.browser.core.app.update import update
from synology_apm_repo.browser.runtime.app_effects import AppEffects
from synology_apm_repo.browser.runtime.resources import ResourceTable
from synology_apm_repo.browser.runtime.store import Store
from synology_apm_repo.browser.screens.unit_screen import UnitScreen
from synology_apm_repo.sdk import (
    BackupView,
    BrowseView,
    Elsewhere,
    GuestInfo,
    Located,
    Location,
    Missing,
    OtherViewMatch,
    Page,
    StorageBackendError,
    VersionFrame,
    VersionViews,
    View,
    ViewSwitch,
)
from synology_apm_repo.sdk.api import Catalog, Finding, Repository, Session, VerifyOptions, Version
from synology_apm_repo.sdk.errors import ApmRepoError, NotFoundError
from synology_apm_repo.sdk.identifiers import (
    CatalogId,
)
from synology_apm_repo.sdk.units.base import ContentSource, Node, RestorableUnit
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.unit_provider import ClosableUnitProvider, UnitProvider
from unit.browser.screen_host_fakes import ScreenHostApp


@faithful_to(ContentSource)
class FakeContentSource:
    """``size`` stays ``None`` until the first ``read``, like ``LazyArtifact``."""

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._read = False

    @property
    def size(self) -> int | None:
        return len(self._data) if self._read else None

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        self._read = True
        return self._data[offset:] if length is None else self._data[offset : offset + length]


@faithful_to(UnitProvider)
class ConfigurableProvider(UnitProvider):
    """A ``UnitProvider`` over a ``ref -> children`` map; ``children()``
    raises ``ApmRepoError`` for refs in ``raise_children_for``, and
    ``units_by_ref`` backs ``unit()``."""

    def __init__(
        self,
        root: Node,
        children_by_ref: dict[str, list[Node]] | None = None,
        *,
        raise_children_for: set[str] = frozenset(),  # type: ignore[assignment]
        units_by_ref: dict[str, RestorableUnit] | None = None,
    ) -> None:
        self._root = root
        self._children_by_ref = children_by_ref or {}
        self._raise_children_for = raise_children_for
        self._units_by_ref = units_by_ref or {}

    def root(self) -> Node:
        return self._root

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        if str(node.ref) in self._raise_children_for:
            raise StorageBackendError(f"boom at {node.ref}")
        items = self._children_by_ref.get(str(node.ref), [])
        return Page(items[offset : offset + limit] if limit is not None else items[offset:])

    async def _open(self, node: Node) -> RestorableUnit:
        unit = self._units_by_ref.get(str(node.ref))
        if unit is None:
            raise NotImplementedError(f"no fake unit registered for {node.ref}")
        return unit


@faithful_to(ViewSwitch)
class FakeViewSwitch:
    """``ViewSwitch`` over ``counterparts``: a place's counterpart by its node's ref, the
    other view's root (``roots`` by view) for one not there; ``error``, when given, is
    raised instead."""

    def __init__(
        self, counterparts: dict[NodeRef, NodeRef], roots: dict[View, NodeRef], error: Exception | None = None
    ) -> None:
        self._counterparts = counterparts
        self._roots = roots
        self._error = error
        self.counterpart_calls: list[NodeRef] = []

    async def counterpart(self, located: Located) -> NodeRef:
        ref = located.node.ref
        self.counterpart_calls.append(ref)
        if self._error is not None:
            raise self._error
        other = BackupView() if isinstance(ref.view, BrowseView) else BrowseView()
        return self._counterparts.get(ref, self._roots[other])


@faithful_to(VersionViews)
class FakeVersionViews(VersionViews):
    """A version's views over fixed providers: ``browse`` reads ``BrowseView`` (and any
    view a version with one view reads), ``backup`` ``BackupView`` when given (a version
    of disks, whose ``other`` answers ``counterpart`` from ``counterparts``); ``locate``
    answers a ref in ``found`` as ``Elsewhere``, any other as ``Missing``;
    ``counterpart_error`` makes ``counterpart`` raise it; ``guest`` answers ``guest``,
    each ask counted in ``guest_calls``. ``close`` closes each closable provider once."""

    def __init__(
        self,
        browse: object,
        backup: object | None = None,
        *,
        counterparts: dict[NodeRef, NodeRef] | None = None,
        found: dict[NodeRef, OtherViewMatch] | None = None,
        counterpart_error: Exception | None = None,
        guest: GuestInfo | None = None,
    ) -> None:
        self._browse = browse
        self._guest = guest
        self.guest_calls = 0
        self._backup = backup
        self._switch = (
            FakeViewSwitch(
                counterparts or {},
                {BrowseView(): cast(Any, browse).root().ref, BackupView(): cast(Any, backup).root().ref},
                counterpart_error,
            )
            if backup is not None
            else None
        )
        self._found = found or {}
        self.provider_views: list[View] = []
        self.locate_calls: list[NodeRef] = []
        self.close_calls = 0

    @property
    def views(self) -> tuple[View, ...]:
        return (BrowseView(), BackupView()) if self._backup is not None else (BrowseView(),)

    @property
    def other(self) -> Any:  # a FakeViewSwitch, or None for a version with one view
        return self._switch

    @property
    def counterpart_calls(self) -> list[NodeRef]:
        return self._switch.counterpart_calls if self._switch is not None else []

    async def provider(self, view: View) -> Any:  # any provider-shaped fake a test drives UnitScreen with
        self.provider_views.append(view)
        return self.provider_for(NodeRef("", (), view=view))

    def provider_for(self, ref: NodeRef) -> Any:
        if isinstance(ref.view, BackupView) and self._backup is not None:
            return self._backup
        return self._browse

    async def locate(self, view: View, ref: NodeRef) -> Location:
        self.locate_calls.append(ref)
        if ref in self._found:
            return Elsewhere(self._found[ref])
        return Missing(NotFoundError("not found"))

    async def guest(self) -> GuestInfo | None:
        self.guest_calls += 1
        return self._guest

    async def _opened(self) -> list[ClosableUnitProvider]:
        return []

    async def close(self) -> None:
        self.close_calls += 1
        if self.close_calls > 1:
            return
        for provider in (self._browse, self._backup):
            if isinstance(provider, ClosableUnitProvider):
                await provider.close()


def views_over(provider: object) -> VersionViews:
    """``provider`` itself when it is a ``VersionViews``, else the one view of a version
    it reads."""
    return provider if isinstance(provider, VersionViews) else FakeVersionViews(provider)


@faithful_to(Catalog)
class _FakeCatalog:
    """Stands in for ``api.Catalog``."""

    def __init__(self, provider: object | None, *, provider_error: ApmRepoError | None = None) -> None:
        self._provider = provider
        self._provider_error = provider_error
        self.open_calls = 0

    @property
    def catalog_id(self) -> CatalogId:
        return CatalogId("catalog-1")

    async def open_version(self, version: Version) -> VersionViews:
        self.open_calls += 1
        if self._provider_error is not None:
            raise self._provider_error
        assert self._provider is not None
        return views_over(self._provider)


@faithful_to(Repository)
class FakeRepo:
    """A ``Repository`` whose catalog opens ``provider``'s views, recording what it releases."""

    def __init__(
        self,
        provider: object | None,
        *,
        provider_error: ApmRepoError | None = None,
        locate_error: ApmRepoError | None = None,
        located_version: Version | None = None,
    ) -> None:
        self.catalog = _FakeCatalog(provider, provider_error=provider_error)
        self._locate_error = locate_error
        self._located_version = located_version
        self.invalidate_caches_calls = 0
        self.released: list[object] = []

    async def locate(self, ref: NodeRef) -> Any:  # a VersionFrame on located_version, at its root
        if self._locate_error is not None:
            raise self._locate_error
        assert self._located_version is not None
        views = FakeVersionViews(object())
        root = Node(ref=ref, name="root", is_leaf=False)
        return VersionFrame(
            cast(Any, self.catalog), cast(Any, None), self._located_version, views, Located(views, root)
        )

    async def verify(
        self,
        options: VerifyOptions | None = None,
        *,
        progress: object = None,
    ) -> list[Finding]:
        return []

    async def invalidate_caches(self, *names: str) -> None:
        self.invalidate_caches_calls += 1

    async def release(self, owner: ClosableUnitProvider | VersionViews) -> None:
        self.released.append(owner)
        await owner.close()


class FakeApp(ScreenHostApp):
    """Hosts ``UnitScreen`` over ``repo``; ``store`` is a working one because
    ``ExportScreen`` subscribes to it."""

    def __init__(self, version: Version, repo: FakeRepo, *, target_ref: NodeRef | None = None) -> None:
        super().__init__(repo=repo, session=cast(Session, object()))
        self._repo = repo
        self.store: Store[AppModel, AppMsg, AppCmd] = Store(AppModel(), update, self._perform)
        self.effects = AppEffects(self, self.store, self.resources)
        self._version = version
        self._target_ref = target_ref

    def _perform(self, cmd: AppCmd) -> None:
        self.effects.perform(cmd)

    def screens(self) -> list[Screen[Any]]:
        return [UnitScreen(self._repo.catalog, self._version, target_ref=self._target_ref)]  # type: ignore[arg-type]


def leaf_node(name: str, ref_segment: str, **kwargs: object) -> Node:
    return Node(ref=browse_ref("repo", "root", ref_segment), name=name, is_leaf=True, **kwargs)  # type: ignore[arg-type]


@faithful_to(UnitProvider)
class PagedTreeProvider(UnitProvider):
    """A fixed tree: ``children_by_ref`` maps ``str(node.ref)`` to its
    children, paged by ``offset``/``limit``; ``unit`` returns the node."""

    def __init__(self, root: Node, children_by_ref: dict[str, list[Node]]) -> None:
        self._root = root
        self._children_by_ref = children_by_ref

    def root(self) -> Node:
        return self._root

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        all_children = self._children_by_ref.get(str(node.ref), [])
        stop = offset + limit if limit is not None else None
        return Page(all_children[offset:stop])

    async def _open(self, node: Node) -> RestorableUnit:
        return cast(RestorableUnit, node)  # the node stands in for its unit: never read


@faithful_to(UnitProvider)
class _ItemProvider(UnitProvider):
    """A provider whose every item opens as ``unit``."""

    def __init__(self, unit: RestorableUnit) -> None:
        self._unit = unit

    def root(self) -> Node:
        raise AssertionError("not used")

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        return Page([])

    async def _open(self, node: Node) -> RestorableUnit:
        return self._unit


def export_target(resources: ResourceTable, unit: RestorableUnit) -> ExportTarget:
    """An export of ``unit`` as an item, read through views held in ``resources`` (an app's
    ``resources``) whose provider opens it as ``unit``."""
    node = Node(ref=unit.ref, name=unit.name, is_leaf=True, kind=unit.kind, size=unit.size, file_name=unit.file_name)
    handle = resources.put_views(FakeVersionViews(_ItemProvider(unit)))
    return ExportTarget(handle, node, unit.name)
