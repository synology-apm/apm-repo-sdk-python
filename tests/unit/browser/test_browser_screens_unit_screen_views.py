"""UnitScreen's two views of a version of disks: ``b`` switches between its volumes and
its backup items, landing on the selection's counterpart, and the breadcrumb names the
view shown."""

from __future__ import annotations

from textual.widgets import Tree

from support.model_factories import make_version
from support.pilot import SDK_TIMEOUT, focus_widget, move_cursor_to, wait_until
from support.refs import browse_ref
from synology_apm_repo.browser.screens.unit_screen import UnitScreen
from synology_apm_repo.browser.view.reconcile import find_node
from synology_apm_repo.sdk import BackupView, BrowseView, View
from synology_apm_repo.sdk.units.base import Node, UnitKind
from synology_apm_repo.sdk.units.node_ref import NodeRef
from unit.browser.unit_screen_fakes import ConfigurableProvider, FakeApp, FakeRepo, FakeVersionViews

_ROOT = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
_VOLUME = Node(ref=_ROOT.ref.child("Local Disk (C)"), name="Local Disk (C)", is_leaf=False)
_BACKUP_ROOT = Node(ref=_ROOT.ref.in_view(BackupView()), name="root", is_leaf=False)
_IMAGE = Node(ref=_BACKUP_ROOT.ref.child("disk.img"), name="disk.img", is_leaf=True, kind=UnitKind.DISK_IMAGE)


def _views() -> FakeVersionViews:
    """A version whose one volume, ``Local Disk (C)``, lives on its one image, ``disk.img``."""
    return FakeVersionViews(
        ConfigurableProvider(_ROOT, {str(_ROOT.ref): [_VOLUME]}),
        ConfigurableProvider(_BACKUP_ROOT, {str(_BACKUP_ROOT.ref): [_IMAGE]}),
        counterparts={_VOLUME.ref: _IMAGE.ref, _IMAGE.ref: _VOLUME.ref},
    )


def _breadcrumb(screen: UnitScreen) -> str:
    return screen._breadcrumb_text


def _shown(screen: UnitScreen) -> tuple[View, NodeRef | None, NodeRef | None]:
    """The view shown, and the last landing's folder and leaf (``None`` before one)."""
    landing = screen.store.model.landing
    if landing is None:
        return screen.store.model.view, None, None
    return screen.store.model.view, landing.folder, landing.leaf


async def test_b_switches_views_landing_on_the_selections_counterpart_and_back() -> None:
    views = _views()
    repo = FakeRepo(views)
    version = make_version()
    app = FakeApp(version, repo)
    async with app.run_test() as pilot:
        screen = app.screen
        assert isinstance(screen, UnitScreen)
        tree = screen.query_one("#folder-tree", Tree)
        await wait_until(pilot, lambda: find_node(tree.root, _VOLUME.ref) is not None, timeout=SDK_TIMEOUT)
        assert _breadcrumb(screen) == f"{version.display_name} · files"
        volume_node = find_node(tree.root, _VOLUME.ref)
        assert volume_node is not None
        await focus_widget(pilot, tree)
        await move_cursor_to(pilot, tree, volume_node)

        await pilot.press("b")
        await wait_until(pilot, lambda: screen.store.model.landing is not None, timeout=SDK_TIMEOUT)

        assert views.counterpart_calls == [_VOLUME.ref]
        assert _shown(screen) == (BackupView(), _BACKUP_ROOT.ref, _IMAGE.ref)
        assert _breadcrumb(screen) == f"{version.display_name} · backup items"
        assert screen._goto_view() == BackupView()  # a g target is read in the view shown

        table = screen.file_table
        await wait_until(pilot, lambda: table.has_focus, timeout=SDK_TIMEOUT)
        first = screen.store.model.landing
        await pilot.press("b")
        await wait_until(pilot, lambda: screen.store.model.landing not in (None, first), timeout=SDK_TIMEOUT)

        assert views.counterpart_calls == [_VOLUME.ref, _IMAGE.ref]
        assert _shown(screen) == (BrowseView(), _VOLUME.ref, None)
        assert (repo.catalog.open_calls, views.close_calls) == (1, 0)  # opened once for both views


async def test_another_versions_breadcrumb_names_no_view_and_b_does_nothing() -> None:
    repo = FakeRepo(ConfigurableProvider(_ROOT, {str(_ROOT.ref): [_VOLUME]}))
    version = make_version(target_type="FS")
    app = FakeApp(version, repo)
    async with app.run_test() as pilot:
        screen = app.screen
        assert isinstance(screen, UnitScreen)
        await wait_until(pilot, lambda: screen.store.model.root is not None, timeout=SDK_TIMEOUT)

        await pilot.press("b")

        assert _breadcrumb(screen) == version.display_name
        assert (_shown(screen)[0], repo.catalog.open_calls) == (BrowseView(), 1)
