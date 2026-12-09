"""Unit tests for ``browser.runtime.unit_effects.UnitEffects``, driven
through a bare ``App`` hosting ``#file-table``/``#folder-tree`` and a real
``Store`` running ``core.unit.update``: the round-trip is dispatch -> update
-> perform -> real worker -> dispatch back."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Callable
from typing import Any, Self, cast

import pytest
from textual.app import App, ComposeResult
from textual.widget import Widget
from textual.widgets import DataTable, Tree

import synology_apm_repo.sdk.api as _sdk_api
from support.fakes import faithful_to
from support.model_factories import make_version
from support.pilot import SDK_TIMEOUT, count_progress_ticks, settle, wait_until
from support.refs import browse_ref
from synology_apm_repo.browser.core.keys import ViewsHandle
from synology_apm_repo.browser.core.unit.cmd import CloseViews, Notify, OpenExport, UnitCmd
from synology_apm_repo.browser.core.unit.model import (
    DetailError,
    DetailOverview,
    DetailPreview,
    UnitModel,
    UnitPurpose,
)
from synology_apm_repo.browser.core.unit.msg import (
    ChildrenRequested,
    DetailRequested,
    FolderSelected,
    GotoRequested,
    RootRequested,
    UnitMsg,
    UnitOpenRequested,
    ViewSwitched,
)
from synology_apm_repo.browser.core.unit.update import update
from synology_apm_repo.browser.runtime.resources import ResourceTable
from synology_apm_repo.browser.runtime.store import Store
from synology_apm_repo.browser.runtime.unit_effects import UnitEffects
from synology_apm_repo.browser.view.reconcile import Binding
from synology_apm_repo.browser.widgets import progress_hint
from synology_apm_repo.browser.widgets.progress_hint import LoadingSink
from synology_apm_repo.sdk import (
    BackupView,
    BrowseView,
    DiskImageMatch,
    OtherViewMatch,
    Page,
    StorageBackendError,
    VersionViews,
)
from synology_apm_repo.sdk.api import Catalog, Repository, Session, Version
from synology_apm_repo.sdk.asynccache import Admit
from synology_apm_repo.sdk.units.base import (
    ContentSource,
    GuestInfo,
    GuestMount,
    Node,
    NodeRole,
    RestorableUnit,
    UnitKind,
    VolumeFacts,
)
from synology_apm_repo.sdk.units.content.saas_artifact import LazyArtifact
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.unit_provider import ClosableUnitProvider, UnitProvider
from unit.browser.unit_screen_fakes import FakeVersionViews, views_over


async def _unread_content(_: Admit) -> bytes:
    raise AssertionError("this test never reads a unit's content")


@faithful_to(_sdk_api.Repository)
class _FakeRepo:
    async def invalidate_caches(self, *names: str) -> None:
        pass

    async def release(self, owner: ClosableUnitProvider | VersionViews) -> None:
        await owner.close()


@faithful_to(ClosableUnitProvider)
class _FakeProvider(ClosableUnitProvider):
    """A ``ClosableUnitProvider``; it must implement the whole protocol
    (``__aenter__``/``__aexit__`` included), or ``FakeVersionViews.close``'s
    ``isinstance`` check silently skips ``close()``."""

    def __init__(self, root: Node, children_by_ref: dict[str, list[Node]] | None = None) -> None:
        self._root = root
        self._children_by_ref = children_by_ref or {}
        self.close_calls = 0

    def root(self) -> Node:
        return self._root

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        items = self._children_by_ref.get(str(node.ref), [])
        return Page(items[offset : offset + limit] if limit is not None else items[offset:])

    async def _open(self, node: Node) -> Any:  # pragma: no cover - never exercised here
        raise NotImplementedError

    async def close(self) -> None:
        self.close_calls += 1

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


@faithful_to(_sdk_api.Catalog)
class _FakeCatalog:
    def __init__(self, provider: object | None = None, error: Exception | None = None) -> None:
        self._provider = provider
        self._error = error
        self.opens = 0

    async def open_version(self, version: Version) -> VersionViews:
        self.opens += 1
        if self._error is not None:
            raise self._error
        assert self._provider is not None
        return views_over(self._provider)


class _FakeApp(App[None]):
    """Hosts the mounted ``#file-table``/``#folder-tree`` the loading sinks attach to."""

    def compose(self) -> ComposeResult:
        yield DataTable(id="file-table")
        yield Tree("root", id="folder-tree")

    def _set_loading_indicator(self, markup: str | None) -> None:
        """No-op stand-in for ``NavigableScreen._set_loading_indicator``, where a
        root load slow enough to show a spinner (one parked on the load gate) draws it."""


@faithful_to(LoadingSink)
class _NullSink:
    def show(self, frame: str) -> None: ...

    def hide(self) -> None: ...


def _make_store(
    app: App[None],
    catalog: _FakeCatalog,
    repo: _FakeRepo | None,
    version: Version,
    detail_sink: Callable[[Callable[[], bool]], Any] | None = None,
    resources: ResourceTable | None = None,
    show_unit: Callable[[RestorableUnit, UnitPurpose], None] | None = None,
) -> Store[UnitModel, UnitMsg, UnitCmd]:
    """Ties a real ``Store`` to a real ``UnitEffects``; ``effects`` is late-bound because it needs the store."""
    effects: UnitEffects

    def _perform(cmd: UnitCmd) -> None:
        effects.perform(cmd)

    store: Store[UnitModel, UnitMsg, UnitCmd] = Store(UnitModel(), update, _perform)
    effects = UnitEffects(
        cast(Widget, app),
        resources if resources is not None else ResourceTable(cast(Session, object())),
        store,
        cast(Catalog, catalog),
        version,
        repo=lambda: cast(Repository, repo) if repo is not None else None,
        file_table=lambda: cast("DataTable[object]", app.query_one("#file-table", DataTable)),
        unit_tree=lambda: cast("Tree[Binding[NodeRef]]", app.query_one("#folder-tree", Tree)),
        detail_sink=detail_sink or (lambda is_current: _NullSink()),
        show_unit=show_unit or (lambda unit, purpose: None),
        open_export=lambda views, node: None,
    )
    return store


async def test_perform_notify_calls_screen_notify(monkeypatch: pytest.MonkeyPatch) -> None:
    app = _FakeApp()
    async with app.run_test():
        calls: list[tuple[str, str]] = []
        monkeypatch.setattr(
            app, "notify", lambda message, *, severity="information", **kw: calls.append((message, severity))
        )
        store: Store[UnitModel, UnitMsg, UnitCmd] = Store(UnitModel(), update, lambda cmd: None)
        effects = UnitEffects(
            cast(Widget, app),
            ResourceTable(cast(Session, object())),
            store,
            cast(Catalog, _FakeCatalog()),
            make_version(),
            repo=lambda: None,
            file_table=lambda: cast("DataTable[object]", app.query_one("#file-table", DataTable)),
            unit_tree=lambda: cast("Tree[Binding[NodeRef]]", app.query_one("#folder-tree", Tree)),
            detail_sink=lambda is_current: _NullSink(),
            show_unit=lambda unit, purpose: None,
            open_export=lambda views, node: None,
        )

        effects.perform(Notify(message="hello", severity="warning"))

        assert calls == [("hello", "warning")]


async def test_perform_open_export_hands_the_views_and_node_to_the_screen() -> None:
    app = _FakeApp()
    async with app.run_test():
        opened: list[tuple[ViewsHandle, Node]] = []
        store: Store[UnitModel, UnitMsg, UnitCmd] = Store(UnitModel(), update, lambda cmd: None)
        effects = UnitEffects(
            cast(Widget, app),
            ResourceTable(cast(Session, object())),
            store,
            cast(Catalog, _FakeCatalog()),
            make_version(),
            repo=lambda: None,
            file_table=lambda: cast("DataTable[object]", app.query_one("#file-table", DataTable)),
            unit_tree=lambda: cast("Tree[Binding[NodeRef]]", app.query_one("#folder-tree", Tree)),
            detail_sink=lambda is_current: _NullSink(),
            show_unit=lambda unit, purpose: None,
            open_export=lambda views, node: opened.append((views, node)),
        )
        leaf = Node(ref=browse_ref("repo", "leaf"), name="leaf", is_leaf=True)

        effects.perform(OpenExport(views=ViewsHandle(4), node=leaf))

        assert opened == [(ViewsHandle(4), leaf)]


async def test_perform_close_views_releases_the_real_handle() -> None:
    app = _FakeApp()
    async with app.run_test() as pilot:
        resources = ResourceTable(cast(Session, object()))
        provider = _FakeProvider(root=Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False))
        handle = resources.put_views(FakeVersionViews(provider))
        store: Store[UnitModel, UnitMsg, UnitCmd] = Store(UnitModel(), update, lambda cmd: None)
        effects = UnitEffects(
            cast(Widget, app),
            resources,
            store,
            cast(Catalog, _FakeCatalog()),
            make_version(),
            repo=lambda: None,
            file_table=lambda: cast("DataTable[object]", app.query_one("#file-table", DataTable)),
            unit_tree=lambda: cast("Tree[Binding[NodeRef]]", app.query_one("#folder-tree", Tree)),
            detail_sink=lambda is_current: _NullSink(),
            show_unit=lambda unit, purpose: None,
            open_export=lambda views, node: None,
        )

        effects.perform(CloseViews(views=handle))
        await wait_until(pilot, lambda: provider.close_calls > 0, timeout=SDK_TIMEOUT)

        assert resources.views(handle) is None


async def test_load_root_success_dispatches_root_loaded() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    catalog = _FakeCatalog(provider=_FakeProvider(root=root))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, _FakeRepo(), make_version())

        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)

        assert store.model.root is root
        assert store.model.views is not None


async def test_load_root_invalidates_the_repository_caches_when_asked() -> None:
    calls = 0

    @faithful_to(Repository)
    class _CountingRepo:
        async def invalidate_caches(self, *names: str) -> None:
            nonlocal calls
            calls += 1

        async def release(self, owner: ClosableUnitProvider | VersionViews) -> None:
            pass

    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    catalog = _FakeCatalog(provider=_FakeProvider(root=root))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, cast(_FakeRepo, _CountingRepo()), make_version())

        store.dispatch(RootRequested(invalidate=True))
        await wait_until(pilot, lambda: calls == 1, timeout=SDK_TIMEOUT)


async def test_load_root_failure_dispatches_root_load_failed() -> None:
    catalog = _FakeCatalog(error=StorageBackendError("boom"))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, _FakeRepo(), make_version())

        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root_error is not None, timeout=SDK_TIMEOUT)

        assert store.model.root_error == "boom"


async def test_load_root_surfaces_a_non_sdk_error_instead_of_staying_loading() -> None:
    catalog = _FakeCatalog(error=ValueError("raw parser failure"))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, _FakeRepo(), make_version())

        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root_error is not None, timeout=SDK_TIMEOUT)

        assert store.model.root_error == "raw parser failure"


async def test_load_root_surfaces_a_failed_cache_invalidation() -> None:
    @faithful_to(Repository)
    class _FailingInvalidateRepo(_FakeRepo):
        async def invalidate_caches(self, *names: str) -> None:
            raise StorageBackendError("invalidate failed")

    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    catalog = _FakeCatalog(provider=_FakeProvider(root=root))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, _FailingInvalidateRepo(), make_version())

        store.dispatch(RootRequested(invalidate=True))
        await wait_until(pilot, lambda: store.model.root_error is not None, timeout=SDK_TIMEOUT)

        assert store.model.root_error == "invalidate failed"


async def test_load_children_success_dispatches_children_loaded() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    leaf = Node(ref=browse_ref("repo", "root", "leaf"), name="leaf", is_leaf=True)
    catalog = _FakeCatalog(provider=_FakeProvider(root=root, children_by_ref={str(root.ref): [leaf]}))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, _FakeRepo(), make_version())
        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)

        store.dispatch(ChildrenRequested(node=root))
        await wait_until(pilot, lambda: root.ref in store.model.loaded, timeout=SDK_TIMEOUT)

        assert [c.name for c in store.model.loaded[root.ref].children] == ["leaf"]


async def test_load_children_failure_dispatches_children_load_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    provider = _FakeProvider(root=root)

    async def _raising_children(node: Node, offset: int = 0, limit: int | None = None) -> list[Node]:
        raise StorageBackendError("children boom")

    monkeypatch.setattr(provider, "children", _raising_children)
    catalog = _FakeCatalog(provider=provider)
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, _FakeRepo(), make_version())
        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)

        store.dispatch(ChildrenRequested(node=root))
        await wait_until(pilot, lambda: root.ref in store.model.errors, timeout=SDK_TIMEOUT)

        assert store.model.errors[root.ref] == "children boom"


async def test_an_opened_unit_reaches_the_screen_with_its_purpose(monkeypatch: pytest.MonkeyPatch) -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    leaf = Node(ref=browse_ref("repo", "root", "file"), name="file", is_leaf=True)
    unit = RestorableUnit(ref=leaf.ref, name="file", is_leaf=True, content=LazyArtifact(_unread_content))
    provider = _FakeProvider(root=root)

    async def _unit(node: Node) -> RestorableUnit:
        return unit

    monkeypatch.setattr(provider, "_open", _unit)
    shown: list[tuple[RestorableUnit, UnitPurpose]] = []
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(
            app,
            _FakeCatalog(provider=provider),
            _FakeRepo(),
            make_version(),
            show_unit=lambda u, p: shown.append((u, p)),
        )
        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)

        store.dispatch(UnitOpenRequested(node=leaf, purpose=UnitPurpose.HEX_PREVIEW))
        await wait_until(pilot, lambda: bool(shown), timeout=SDK_TIMEOUT)

        assert shown == [(unit, UnitPurpose.HEX_PREVIEW)]


async def test_a_unit_that_cannot_be_opened_is_a_warning_not_a_screen(monkeypatch: pytest.MonkeyPatch) -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    leaf = Node(ref=browse_ref("repo", "root", "file"), name="file", is_leaf=True)
    provider = _FakeProvider(root=root)

    async def _unit(node: Node) -> RestorableUnit:
        raise ValueError("a parser's own error")

    monkeypatch.setattr(provider, "_open", _unit)
    shown: list[object] = []
    warnings: list[str] = []
    app = _FakeApp()
    async with app.run_test() as pilot:
        monkeypatch.setattr(app, "notify", lambda message, **kw: warnings.append(message))
        store = _make_store(
            app, _FakeCatalog(provider=provider), _FakeRepo(), make_version(), show_unit=lambda u, p: shown.append(u)
        )
        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)

        store.dispatch(UnitOpenRequested(node=leaf, purpose=UnitPurpose.HEX_PREVIEW))
        await wait_until(pilot, lambda: bool(warnings), timeout=SDK_TIMEOUT)

        assert warnings == ["a parser's own error"]
        assert shown == []


async def test_load_children_for_an_unselected_sibling_anchors_the_tree_node_not_the_file_table() -> None:
    """Expanding an unselected node shows its loading indicator on that tree node's label, not the file table."""
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    folder = Node(ref=browse_ref("repo", "root", "folder"), name="folder", is_leaf=False)
    gate = asyncio.Event()

    @faithful_to(UnitProvider)
    class _GatedProvider(_FakeProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node.ref == folder.ref:
                await gate.wait()
            return await super().children(node, offset=offset, limit=limit)

    provider = _GatedProvider(root=root, children_by_ref={str(root.ref): [folder]})
    catalog = _FakeCatalog(provider=provider)
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, _FakeRepo(), make_version())
        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        assert store.model.selected == root.ref
        # A folder's page shows only below its parent's.
        store.dispatch(ChildrenRequested(node=root))
        await wait_until(pilot, lambda: root.ref in store.model.loaded, timeout=SDK_TIMEOUT)

        tree = app.query_one("#folder-tree", Tree)
        folder_node = tree.root.add(
            "folder", data=Binding(key=folder.ref, label="folder", payload=folder), allow_expand=True
        )

        store.dispatch(ChildrenRequested(node=folder))
        # The indicator appears only after DebouncedProgress's arm delay.
        await wait_until(pilot, lambda: "Loading" in str(folder_node.label), timeout=SDK_TIMEOUT)

        table = app.query_one("#file-table", DataTable)
        assert table.row_count == 0, "an unselected sibling's own fetch must never touch the file table"

        gate.set()
        await wait_until(pilot, lambda: folder.ref in store.model.loaded, timeout=SDK_TIMEOUT)
        assert "Loading" not in str(folder_node.label)


async def test_load_children_for_the_selected_folder_anchors_the_file_table_not_the_tree_node() -> None:
    """Expanding the selected folder shows its loading indicator in the file table, not on the tree node."""
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    gate = asyncio.Event()

    @faithful_to(UnitProvider)
    class _GatedProvider(_FakeProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node.ref == root.ref:
                await gate.wait()
            return await super().children(node, offset=offset, limit=limit)

    provider = _GatedProvider(root=root, children_by_ref={str(root.ref): []})
    catalog = _FakeCatalog(provider=provider)
    app = _FakeApp()
    async with app.run_test() as pilot:
        table = app.query_one("#file-table", DataTable)
        table.add_column("Name")
        store = _make_store(app, catalog, _FakeRepo(), make_version())
        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        assert store.model.selected == root.ref

        root_tree_node = app.query_one("#folder-tree", Tree).root

        store.dispatch(ChildrenRequested(node=root))
        # The indicator appears only after DebouncedProgress's arm delay.
        await wait_until(
            pilot, lambda: table.row_count > 0 and "Loading" in str(table.get_row_at(0)[0]), timeout=SDK_TIMEOUT
        )
        assert "Loading" not in str(root_tree_node.label), "the selected folder's own fetch must not spinner the tree"

        gate.set()
        await wait_until(pilot, lambda: root.ref in store.model.loaded, timeout=SDK_TIMEOUT)


async def test_switching_to_an_already_loaded_folder_mid_fetch_leaves_no_stray_loading_row(monkeypatch: Any) -> None:
    """Folder A's in-flight fetch adds no stray "Loading" row once the user switched to an already-loaded folder B."""
    monkeypatch.setattr(progress_hint, "_FRAME_INTERVAL", 0.02)
    ticks = count_progress_ticks(monkeypatch)
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    folder_a = Node(ref=browse_ref("repo", "root", "a"), name="a", is_leaf=False)
    folder_b = Node(ref=browse_ref("repo", "root", "b"), name="b", is_leaf=False)
    gate = asyncio.Event()

    @faithful_to(UnitProvider)
    class _GatedProvider(_FakeProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node.ref == folder_a.ref:
                await gate.wait()
            return await super().children(node, offset=offset, limit=limit)

    provider = _GatedProvider(root=root, children_by_ref={str(root.ref): [folder_a, folder_b]})
    catalog = _FakeCatalog(provider=provider)
    app = _FakeApp()
    async with app.run_test() as pilot:
        table = app.query_one("#file-table", DataTable)
        table.add_column("Name")
        store = _make_store(app, catalog, _FakeRepo(), make_version())
        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        # A folder's page shows only below its parent's.
        store.dispatch(ChildrenRequested(node=root))
        await wait_until(pilot, lambda: root.ref in store.model.loaded, timeout=SDK_TIMEOUT)

        store.dispatch(FolderSelected(folder=folder_a))
        store.dispatch(ChildrenRequested(node=folder_a))
        await wait_until(
            pilot, lambda: table.row_count > 0 and "Loading" in str(table.get_row_at(0)[0]), timeout=SDK_TIMEOUT
        )

        # Stand in for FileTableView's re-render on selection change.
        store.dispatch(FolderSelected(folder=folder_b))
        table.clear()
        table.add_row("b-item.txt")

        # A's next tick, the one that could re-add its row, has run.
        switched_at = ticks()
        await wait_until(pilot, lambda: ticks() > switched_at, timeout=SDK_TIMEOUT)
        rows = [str(table.get_row_at(i)[0]) for i in range(table.row_count)]
        assert rows == ["b-item.txt"], "A's late tick must not leak a stray Loading row onto B's own table"

        gate.set()
        await wait_until(pilot, lambda: folder_a.ref in store.model.loaded, timeout=SDK_TIMEOUT)


# -- detail pane fetches ------------------------------------------------------


@faithful_to(ContentSource)
class _Content:
    """Serves ``data``; given an ``Event``, ``read`` records ``"reading"`` and then
    ``"cancelled"`` in ``cancelled`` as it parks and is cancelled."""

    size = None

    def __init__(self, data: bytes | BaseException | asyncio.Event, cancelled: list[str] | None = None) -> None:
        self._data = data
        self._cancelled = cancelled

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        if isinstance(self._data, asyncio.Event):
            if self._cancelled is not None:
                self._cancelled.append("reading")
            try:
                await self._data.wait()  # never set: blocks until cancelled
            except asyncio.CancelledError:
                if self._cancelled is not None:
                    self._cancelled.append("cancelled")
                raise
            return b""
        if isinstance(self._data, BaseException):
            raise self._data
        return self._data


@faithful_to(UnitProvider)
class _ContentProvider(_FakeProvider):
    """A ``_FakeProvider`` whose ``unit()`` serves canned content per ref."""

    def __init__(
        self,
        root: Node,
        children_by_ref: dict[str, list[Node]],
        content: dict[str, bytes | BaseException | asyncio.Event],
        cancelled: list[str] | None = None,
    ):
        super().__init__(root, children_by_ref)
        self._content = content
        self._cancelled = cancelled

    async def _open(self, node: Node) -> Any:
        content = cast(ContentSource, _Content(self._content[str(node.ref)], self._cancelled))
        return RestorableUnit(ref=node.ref, name=node.name, is_leaf=True, content=content)


async def _selected_store(app: App[None], provider: _FakeProvider, **kwargs: Any) -> Store[UnitModel, UnitMsg, UnitCmd]:
    store = _make_store(app, _FakeCatalog(provider=provider), _FakeRepo(), make_version(), **kwargs)
    store.dispatch(RootRequested(invalidate=False))
    return store


async def test_selecting_a_leaf_resolves_to_its_rendered_preview() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    leaf = Node(ref=browse_ref("repo", "root", "a"), name="a", is_leaf=True, kind=UnitKind.SITE_ITEM)
    provider = _ContentProvider(
        root, {str(root.ref): [leaf]}, {str(leaf.ref): b"<html><body><p>hello world</p></body></html>"}
    )
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = await _selected_store(app, provider)
        await wait_until(pilot, lambda: store.model.views is not None, timeout=SDK_TIMEOUT)

        store.dispatch(DetailRequested(node=leaf))
        await wait_until(pilot, lambda: isinstance(store.model.detail.body, DetailPreview), timeout=SDK_TIMEOUT)  # type: ignore[union-attr]

        assert "hello world" in store.model.detail.body.text  # type: ignore[union-attr]


async def test_a_failing_preview_resolves_to_an_error_body() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    leaf = Node(ref=browse_ref("repo", "root", "a"), name="a", is_leaf=True, kind=UnitKind.SITE_ITEM)
    provider = _ContentProvider(root, {str(root.ref): [leaf]}, {str(leaf.ref): ValueError("unreadable")})
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = await _selected_store(app, provider)
        await wait_until(pilot, lambda: store.model.views is not None, timeout=SDK_TIMEOUT)

        store.dispatch(DetailRequested(node=leaf))
        await wait_until(pilot, lambda: isinstance(store.model.detail.body, DetailError), timeout=SDK_TIMEOUT)  # type: ignore[union-attr]

        assert store.model.detail.body == DetailError("unreadable")  # type: ignore[union-attr]


async def test_selecting_a_list_group_resolves_to_its_overview_rows() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    group = Node(ref=browse_ref("repo", "root", "list"), name="L", is_leaf=False, role=NodeRole.LIST_OVERVIEW)
    item = Node(ref=browse_ref("repo", "root", "list", "1"), name="1", is_leaf=True)
    provider = _ContentProvider(
        root,
        {str(root.ref): [group], str(group.ref): [item]},
        {str(item.ref): json.dumps({"Title": "alpha"}).encode()},
    )
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = await _selected_store(app, provider)
        await wait_until(pilot, lambda: store.model.views is not None, timeout=SDK_TIMEOUT)

        store.dispatch(DetailRequested(node=group))
        await wait_until(pilot, lambda: isinstance(store.model.detail.body, DetailOverview), timeout=SDK_TIMEOUT)  # type: ignore[union-attr]

        body = store.model.detail.body  # type: ignore[union-attr]
        assert isinstance(body, DetailOverview)
        assert len(body.rows) == 1
        assert "alpha" in str(body.rows[0])
        assert body.truncated is False


async def test_a_list_overview_listing_failure_resolves_to_an_error_body() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    group = Node(ref=browse_ref("repo", "root", "list"), name="L", is_leaf=False, role=NodeRole.LIST_OVERVIEW)

    class _Failing(_ContentProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node is group:
                raise StorageBackendError("listing failed")
            return await super().children(node, offset, limit)

    provider = _Failing(root, {str(root.ref): [group]}, {})
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = await _selected_store(app, provider)
        await wait_until(pilot, lambda: store.model.views is not None, timeout=SDK_TIMEOUT)

        store.dispatch(DetailRequested(node=group))
        await wait_until(pilot, lambda: isinstance(store.model.detail.body, DetailError), timeout=SDK_TIMEOUT)  # type: ignore[union-attr]

        assert store.model.detail.body == DetailError("listing failed")  # type: ignore[union-attr]


async def test_a_non_sdk_list_overview_failure_also_resolves_to_an_error_body() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    group = Node(ref=browse_ref("repo", "root", "list"), name="L", is_leaf=False, role=NodeRole.LIST_OVERVIEW)

    class _Failing(_ContentProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node is group:
                raise ValueError("parser exploded")
            return await super().children(node, offset, limit)

    provider = _Failing(root, {str(root.ref): [group]}, {})
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = await _selected_store(app, provider)
        await wait_until(pilot, lambda: store.model.views is not None, timeout=SDK_TIMEOUT)

        store.dispatch(DetailRequested(node=group))
        await wait_until(pilot, lambda: isinstance(store.model.detail.body, DetailError), timeout=SDK_TIMEOUT)  # type: ignore[union-attr]

        assert store.model.detail.body == DetailError("parser exploded")  # type: ignore[union-attr]


async def test_the_detail_loading_sink_is_current_only_while_its_fetch_is_awaited() -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    leaf = Node(ref=browse_ref("repo", "root", "a"), name="a", is_leaf=True, kind=UnitKind.SITE_ITEM)
    provider = _ContentProvider(root, {str(root.ref): [leaf]}, {str(leaf.ref): b"<html><body>x</body></html>"})
    currents: list[Callable[[], bool]] = []

    def _sink(is_current: Callable[[], bool]) -> _NullSink:
        currents.append(is_current)
        return _NullSink()

    app = _FakeApp()
    async with app.run_test() as pilot:
        store = await _selected_store(app, provider, detail_sink=_sink)
        await wait_until(pilot, lambda: store.model.views is not None, timeout=SDK_TIMEOUT)

        store.dispatch(DetailRequested(node=leaf))
        assert [c() for c in currents] == [True]

        await wait_until(pilot, lambda: not currents[0](), timeout=SDK_TIMEOUT)
        assert store.model.detail is not None


@pytest.mark.parametrize(
    "second",
    [
        pytest.param("leaf", id="a_new_fetching_selection_cancels_the_superseded_fetch"),
        pytest.param("folder", id="a_selection_with_no_fetch_cancels_the_running_fetch"),
    ],
)
async def test_superseded_fetch_is_cancelled(second: str) -> None:
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    slow = Node(ref=browse_ref("repo", "root", "slow"), name="slow", is_leaf=True, kind=UnitKind.SITE_ITEM)
    other = Node(ref=browse_ref("repo", "root", "other"), name="other", is_leaf=True, kind=UnitKind.SITE_ITEM)
    folder = Node(ref=browse_ref("repo", "root", "dir"), name="dir", is_leaf=False)
    cancelled: list[str] = []
    provider = _ContentProvider(
        root,
        {str(root.ref): [slow, other, folder]},
        {str(slow.ref): asyncio.Event(), str(other.ref): b"<html><body>x</body></html>"},
        cancelled,
    )
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = await _selected_store(app, provider)
        await wait_until(pilot, lambda: store.model.views is not None, timeout=SDK_TIMEOUT)
        store.dispatch(DetailRequested(node=slow))
        await wait_until(pilot, lambda: cancelled == ["reading"], timeout=SDK_TIMEOUT)

        store.dispatch(DetailRequested(node=other if second == "leaf" else folder))
        await wait_until(pilot, lambda: cancelled == ["reading", "cancelled"], timeout=SDK_TIMEOUT)


async def test_a_refresh_waits_for_a_load_another_screen_holds_on_the_shared_gate() -> None:
    calls = 0

    @faithful_to(Repository)
    class _CountingRepo:
        async def invalidate_caches(self, *names: str) -> None:
            nonlocal calls
            calls += 1

        async def release(self, owner: ClosableUnitProvider | VersionViews) -> None:
            pass

    resources = ResourceTable(cast(Session, object()))
    root = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
    catalog = _FakeCatalog(provider=_FakeProvider(root=root))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store = _make_store(app, catalog, cast(_FakeRepo, _CountingRepo()), make_version(), resources=resources)

        async with resources.load_gate.shared():  # e.g. a browse load still running
            store.dispatch(RootRequested(invalidate=True))
            await settle(pilot)
            assert calls == 0

        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        assert calls == 1


# -- views -------------------------------------------------------------------

_VIEW_ROOT = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
_IMAGE = Node(ref=NodeRef("repo", ("root", "disk.img"), view=BackupView()), name="disk.img", is_leaf=True)
_VOLUME = Node(ref=browse_ref("repo", "root", "Local Disk (C)"), name="Local Disk (C)", is_leaf=False)


_BACKUP_ROOT = dataclasses.replace(_VIEW_ROOT, ref=_VIEW_ROOT.ref.in_view(BackupView()))


def _views(
    *,
    counterparts: dict[NodeRef, NodeRef] | None = None,
    other: NodeRef | None = None,
    counterpart_error: Exception | None = None,
) -> FakeVersionViews:
    """A version of disks' two views: ``_VOLUME`` in its volumes, ``_IMAGE`` in its backup
    items; ``counterparts`` answers ``counterpart`` (the other root for one not there, or
    ``counterpart_error`` raised), and ``locate``
    names ``other`` as a disk image for the ref ``("root", "disk.img")`` read in the
    volumes."""
    found: dict[NodeRef, OtherViewMatch] = {}
    if other is not None:
        found[browse_ref("repo", "root", "disk.img")] = DiskImageMatch(other, _VIEW_ROOT.ref)
    return FakeVersionViews(
        _FakeProvider(root=_VIEW_ROOT, children_by_ref={str(_VIEW_ROOT.ref): [_VOLUME]}),
        _FakeProvider(root=_BACKUP_ROOT, children_by_ref={str(_BACKUP_ROOT.ref): [_IMAGE]}),
        counterparts=counterparts,
        found=found,
        counterpart_error=counterpart_error,
    )


async def _loaded_views_store(
    app: App[None], views: FakeVersionViews, *, target_type: str = "VM"
) -> tuple[Store[UnitModel, UnitMsg, UnitCmd], _FakeCatalog]:
    catalog = _FakeCatalog(provider=views)
    store = _make_store(app, catalog, _FakeRepo(), make_version(target_type=target_type))
    store.dispatch(RootRequested(invalidate=False))
    return store, catalog


async def test_a_switch_of_view_reads_the_views_held_and_lands_on_the_places_counterpart() -> None:
    views = _views(counterparts={_VOLUME.ref: _IMAGE.ref})
    app = _FakeApp()
    async with app.run_test() as pilot:
        store, catalog = await _loaded_views_store(app, views)
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        assert store.model.switchable

        store.dispatch(ViewSwitched(place=_VOLUME))
        await wait_until(pilot, lambda: store.model.landing is not None, timeout=SDK_TIMEOUT)

        assert views.counterpart_calls == [_VOLUME.ref]
        assert catalog.opens == 1  # opened once, for both views
        assert views.provider_views[:2] == [BrowseView(), BackupView()]
        assert store.model.view == BackupView()
        assert store.model.landing is not None and store.model.landing.leaf == _IMAGE.ref
        assert views.close_calls == 0


async def test_a_switch_of_view_from_a_place_with_no_counterpart_shows_the_root() -> None:
    views = _views()
    app = _FakeApp()
    async with app.run_test() as pilot:
        store, _ = await _loaded_views_store(app, views)
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)

        store.dispatch(ViewSwitched(place=_VOLUME))
        await wait_until(
            pilot,
            lambda: store.model.root is not None and store.model.root.ref == _BACKUP_ROOT.ref,
            timeout=SDK_TIMEOUT,
        )

        assert views.counterpart_calls == [_VOLUME.ref]
        assert (store.model.view, store.model.goto, store.model.root_error) == (BackupView(), None, None)
        assert store.model.root is not None and store.model.root.ref == _BACKUP_ROOT.ref


async def test_a_switch_of_view_whose_counterpart_fails_shows_the_error() -> None:
    views = _views(counterpart_error=StorageBackendError("disk read failed"))
    app = _FakeApp()
    async with app.run_test() as pilot:
        store, _ = await _loaded_views_store(app, views)
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)

        store.dispatch(ViewSwitched(place=_VOLUME))
        await wait_until(pilot, lambda: store.model.root_error is not None, timeout=SDK_TIMEOUT)

        assert views.counterpart_calls == [_VOLUME.ref]
        assert store.model.root_error == "disk read failed"


async def test_a_reload_in_the_backup_view_opens_the_views_again_and_closes_the_old_ones() -> None:
    views = _views()
    app = _FakeApp()
    async with app.run_test() as pilot:
        store, catalog = await _loaded_views_store(app, views)
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        store.dispatch(ViewSwitched(place=None))
        await wait_until(pilot, lambda: store.model.view == BackupView() and store.model.root is not None)

        store.dispatch(RootRequested(invalidate=False))
        await wait_until(pilot, lambda: views.close_calls == 1 and store.model.root is not None, timeout=SDK_TIMEOUT)

        assert catalog.opens == 2
        root = store.model.root
        assert store.model.view == BackupView() and root is not None and root.ref.view == BackupView()


async def test_a_goto_target_in_the_other_view_switches_to_it_and_lands() -> None:
    views = _views(other=_IMAGE.ref)
    app = _FakeApp()
    async with app.run_test() as pilot:
        store, _ = await _loaded_views_store(app, views)
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        missing = browse_ref("repo", "root", "disk.img")

        store.dispatch(GotoRequested(target=missing))
        await wait_until(pilot, lambda: store.model.landing is not None, timeout=SDK_TIMEOUT)

        assert views.locate_calls == [missing]
        assert store.model.view == BackupView()
        assert store.model.landing is not None and store.model.landing.leaf == _IMAGE.ref


@pytest.mark.parametrize("target_type", ["VM", "FS"])
async def test_a_goto_target_found_in_neither_view_is_not_found(target_type: str) -> None:
    views = _views()
    app = _FakeApp()
    async with app.run_test() as pilot:
        store, _ = await _loaded_views_store(app, views, target_type=target_type)
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        missing = browse_ref("repo", "root", "nothing")

        store.dispatch(GotoRequested(target=missing))
        await wait_until(pilot, lambda: store.model.goto is None, timeout=SDK_TIMEOUT)

        assert views.locate_calls == [missing]
        assert store.model.view == BrowseView()


async def test_a_listing_of_volumes_reads_where_the_guest_mounts_them_once_in_the_background() -> None:
    volume = Node(ref=browse_ref("repo", "root", "p2"), name="Partition 2", is_leaf=False, of=VolumeFacts(key="p2"))
    guest = GuestInfo((), None, (), {"p2": GuestMount("C:")}, None)
    views = FakeVersionViews(
        _FakeProvider(root=_VIEW_ROOT, children_by_ref={str(_VIEW_ROOT.ref): [volume]}),
        _FakeProvider(root=_BACKUP_ROOT, children_by_ref={str(_BACKUP_ROOT.ref): [_IMAGE]}),
        guest=guest,
    )
    app = _FakeApp()
    async with app.run_test() as pilot:
        store, _ = await _loaded_views_store(app, views)
        await wait_until(pilot, lambda: store.model.root is not None, timeout=SDK_TIMEOUT)
        store.dispatch(ChildrenRequested(node=_VIEW_ROOT))
        await wait_until(pilot, lambda: store.model.guest is not None, timeout=SDK_TIMEOUT)

        assert store.model.guest is not None and store.model.guest.mounts == {"p2": GuestMount("C:")}
        assert views.guest_calls == 1
