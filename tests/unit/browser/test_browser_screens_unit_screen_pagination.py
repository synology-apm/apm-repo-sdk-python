"""``Pilot`` tests for ``UnitScreen``'s pages of ``children()`` (``+``/``-``
and the partial-load filter hint) against a fake provider that slices by
``offset``/``limit``.

Every child here is a leaf, so the file table (not the folder tree) shows
the pages. ``action_page_forward``/``action_filter`` target ``model.selected``,
which is root as soon as it loads, so no cursor movement is needed.
"""

from __future__ import annotations

import pytest
from textual.coordinate import Coordinate
from textual.widgets import DataTable

from support.model_factories import make_version
from support.pilot import SDK_TIMEOUT, wait_until
from support.refs import browse_ref
from synology_apm_repo.browser.core.unit.msg import GotoRequested
from synology_apm_repo.browser.screens.unit_screen import UnitScreen
from synology_apm_repo.sdk.units.base import Node
from synology_apm_repo.sdk.units.pages import CHILDREN_PAGE_SIZE
from unit.browser.unit_screen_fakes import (
    FakeApp,
    FakeRepo,
    PagedTreeProvider,
)

_TOTAL_CHILDREN = CHILDREN_PAGE_SIZE + 10


def _build_root_and_children() -> tuple[Node, dict[str, list[Node]]]:
    root_ref = browse_ref("repo", "root")
    root = Node(ref=root_ref, name="root", is_leaf=False, details={"key": ()})
    children = [
        Node(ref=browse_ref("repo", "item", f"{i:04d}"), name=f"item-{i:04d}", is_leaf=True)
        for i in range(_TOTAL_CHILDREN)
    ]
    return root, {str(root_ref): children}


async def test_first_expand_loads_only_one_page() -> None:
    root, children_by_ref = _build_root_and_children()
    provider = PagedTreeProvider(root, children_by_ref)
    app = FakeApp(make_version(), FakeRepo(provider))
    async with app.run_test() as pilot:
        screen = app.screen
        assert isinstance(screen, UnitScreen)
        await wait_until(pilot, lambda: root.ref in screen.store.model.loaded, timeout=SDK_TIMEOUT, interval=0.05)
        assert len(screen.store.model.loaded[root.ref].children) == CHILDREN_PAGE_SIZE
        assert len(screen._file_table._nodes) == CHILDREN_PAGE_SIZE


async def test_plus_and_minus_turn_the_page_in_place_of_the_one_shown(monkeypatch: pytest.MonkeyPatch) -> None:
    root, children_by_ref = _build_root_and_children()
    children = children_by_ref[str(root.ref)]
    provider = PagedTreeProvider(root, children_by_ref)
    app = FakeApp(make_version(), FakeRepo(provider))
    async with app.run_test() as pilot:
        unit_screen = app.screen
        assert isinstance(unit_screen, UnitScreen)
        await wait_until(pilot, lambda: root.ref in unit_screen.store.model.loaded, timeout=SDK_TIMEOUT, interval=0.05)
        table = unit_screen.file_table
        table.cursor_coordinate = Coordinate(7, 0)

        notifications: list[tuple[str, str]] = []
        monkeypatch.setattr(
            unit_screen,
            "notify",
            lambda message, *, severity="information", **kw: notifications.append((message, severity)),
        )

        await pilot.press("plus")
        await wait_until(
            pilot, lambda: unit_screen._file_table._nodes == children[CHILDREN_PAGE_SIZE:], timeout=SDK_TIMEOUT
        )
        assert table.cursor_coordinate == Coordinate(0, 0)
        assert unit_screen.store.model.node_index.keys() == {c.ref for c in children[CHILDREN_PAGE_SIZE:]}
        assert table.border_subtitle == f"items {CHILDREN_PAGE_SIZE + 1}-{len(children)} (- previous)"
        assert notifications == []  # the label, not a toast, says which page is shown

        notifications.clear()
        await pilot.press("plus")
        # The warning is what says the keypress was handled.
        await wait_until(pilot, lambda: notifications, timeout=SDK_TIMEOUT, message="no notification for a second plus")
        assert notifications == [("this is the last page", "warning")]

        await pilot.press("minus")
        await wait_until(
            pilot, lambda: unit_screen._file_table._nodes == children[:CHILDREN_PAGE_SIZE], timeout=SDK_TIMEOUT
        )
        assert table.border_subtitle == f"items 1-{CHILDREN_PAGE_SIZE} (+ next)"


async def test_filter_on_a_partially_loaded_level_warns_it_is_incomplete(monkeypatch: pytest.MonkeyPatch) -> None:
    root, children_by_ref = _build_root_and_children()
    provider = PagedTreeProvider(root, children_by_ref)
    app = FakeApp(make_version(), FakeRepo(provider))
    async with app.run_test() as pilot:
        unit_screen = app.screen
        assert isinstance(unit_screen, UnitScreen)
        await wait_until(pilot, lambda: root.ref in unit_screen.store.model.loaded, timeout=SDK_TIMEOUT, interval=0.05)
        assert len(unit_screen._file_table._nodes) == CHILDREN_PAGE_SIZE  # not exhausted yet

        notifications: list[tuple[str, str]] = []
        monkeypatch.setattr(
            unit_screen,
            "notify",
            lambda message, *, severity="information", **kw: notifications.append((message, severity)),
        )

        await pilot.press("slash")
        await wait_until(
            pilot, lambda: any(sev == "warning" and str(CHILDREN_PAGE_SIZE) in msg for msg, sev in notifications)
        )


async def test_goto_ref_past_the_first_page_shows_the_page_holding_the_target() -> None:
    """The goto shows root's page holding the target in place of the first page the
    mount's auto-expand loaded."""
    root, children_by_ref = _build_root_and_children()
    provider = PagedTreeProvider(root, children_by_ref)
    app = FakeApp(make_version(), FakeRepo(provider))
    async with app.run_test() as pilot:
        unit_screen = app.screen
        assert isinstance(unit_screen, UnitScreen)
        await wait_until(pilot, lambda: root.ref in unit_screen.store.model.loaded, timeout=SDK_TIMEOUT, interval=0.05)
        assert len(unit_screen._file_table._nodes) == CHILDREN_PAGE_SIZE  # root "loaded", one page

        target = children_by_ref[str(root.ref)][-1]  # past the first page's own last item
        unit_screen.store.dispatch(GotoRequested(target=target.ref))
        await wait_until(
            pilot,
            lambda: target in unit_screen._file_table._nodes,
            timeout=SDK_TIMEOUT,
            interval=0.05,
        )
        row_index = unit_screen._file_table._nodes.index(target)
        table = unit_screen.query_one("#file-table", DataTable)
        assert table.cursor_coordinate == Coordinate(row_index, 0)
        assert unit_screen._file_table._nodes == children_by_ref[str(root.ref)][CHILDREN_PAGE_SIZE:]
