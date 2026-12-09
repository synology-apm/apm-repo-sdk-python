"""UnitScreen goto-ref: version lookup, switching versions, and walking to a target (found, or failing to load)."""

from __future__ import annotations

import dataclasses

import pytest
from textual.widgets import Tree

from support.model_factories import make_version
from support.pilot import wait_until
from support.refs import browse_ref, version_ref
from synology_apm_repo.browser.screens.unit_screen import UnitScreen
from synology_apm_repo.browser.view.reconcile import find_node
from synology_apm_repo.sdk.errors import StorageBackendError
from synology_apm_repo.sdk.identifiers import (
    CatalogId,
    VersionId,
    VersionUid,
    WorkloadId,
)
from synology_apm_repo.sdk.units.base import Node
from unit.browser.unit_screen_fakes import (
    ConfigurableProvider,
    FakeApp,
    FakeRepo,
)


async def test_submit_goto_version_lookup_failure_notifies(monkeypatch: pytest.MonkeyPatch) -> None:
    root_ref = browse_ref("repo", "root")
    root = Node(ref=root_ref, name="root", is_leaf=False)
    provider = ConfigurableProvider(root, {})
    repo = FakeRepo(provider, locate_error=StorageBackendError("unknown version"))
    app = FakeApp(make_version(), repo)
    async with app.run_test() as pilot:
        tree = app.screen.query_one("#folder-tree", Tree)
        await wait_until(pilot, lambda: tree.root.data is not None)
        screen = app.screen
        assert isinstance(screen, UnitScreen)
        warnings: list[str] = []
        monkeypatch.setattr(screen, "notify", lambda message, **kwargs: warnings.append(message))

        other_ref = version_ref(
            "repo",
            catalog_id=CatalogId("catalog-1"),
            workload_id=WorkloadId(1),
            version_uid=VersionUid("some-other-version"),
        )
        screen._submit_goto(str(other_ref))
        await wait_until(pilot, lambda: bool(warnings))
        assert warnings == ["unknown version"]


async def test_submit_goto_a_different_version_pushes_a_new_unit_screen() -> None:
    root_ref = browse_ref("repo", "root")
    root = Node(ref=root_ref, name="root", is_leaf=False)
    provider = ConfigurableProvider(root, {})
    other_version = dataclasses.replace(
        make_version(), version_uid=VersionUid("some-other-version"), version_id=VersionId(2)
    )
    repo = FakeRepo(provider, located_version=other_version)
    app = FakeApp(make_version(), repo)
    async with app.run_test() as pilot:
        tree = app.screen.query_one("#folder-tree", Tree)
        await wait_until(pilot, lambda: tree.root.data is not None)
        screen = app.screen
        assert isinstance(screen, UnitScreen)

        other_ref = version_ref(
            "repo",
            catalog_id=CatalogId("catalog-1"),
            workload_id=WorkloadId(1),
            version_uid=VersionUid("some-other-version"),
        )
        screen._submit_goto(str(other_ref))
        await wait_until(pilot, lambda: app.screen is not screen)
        assert isinstance(app.screen, UnitScreen)
        assert len(repo.released) == 1  # the views locate opened; the new screen opens its own


async def test_goto_children_error_notifies_and_expands_root(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A provider failure during the walk reaches the user as ``GotoFailed``'s warning."""
    root_ref = browse_ref("repo", "root")
    root = Node(ref=root_ref, name="root", is_leaf=False)
    target_ref = browse_ref("repo", "root", "target")
    provider = ConfigurableProvider(root, {}, raise_children_for={str(root_ref)})
    warnings: list[str] = []
    monkeypatch.setattr(UnitScreen, "notify", lambda self, message, **kwargs: warnings.append(message))
    app = FakeApp(make_version(), FakeRepo(provider), target_ref=target_ref)
    async with app.run_test() as pilot:
        tree = app.screen.query_one("#folder-tree", Tree)
        await wait_until(pilot, lambda: bool(warnings) and tree.root.is_expanded)
        assert warnings == [f"boom at {root_ref}"]
        assert tree.root.is_expanded


async def test_goto_a_folder_inside_a_volume_expands_the_volume_down_to_it() -> None:
    root_ref = browse_ref("repo", "root")
    root = Node(ref=root_ref, name="root", is_leaf=False)
    volume = Node(ref=root_ref.child("Local Disk (C)"), name="Local Disk (C)", is_leaf=False)
    folder = Node(ref=volume.ref.child("Users"), name="Users", is_leaf=False)
    provider = ConfigurableProvider(root, {str(root_ref): [volume], str(volume.ref): [folder]})
    app = FakeApp(make_version(), FakeRepo(provider), target_ref=folder.ref)
    async with app.run_test() as pilot:
        screen = app.screen
        assert isinstance(screen, UnitScreen)
        await wait_until(pilot, lambda: screen.store.model.selected == folder.ref)
        tree = screen.query_one("#folder-tree", Tree)
        assert [c.data.key for c in tree.root.children if c.data is not None] == [volume.ref]
        await wait_until(pilot, lambda: tree.cursor_node is find_node(tree.root, folder.ref))


async def test_goto_a_leaf_expands_its_parent_folder_and_focuses_its_row() -> None:
    root_ref = browse_ref("repo", "root")
    root = Node(ref=root_ref, name="root", is_leaf=False)
    folder = Node(ref=root_ref.child("docs"), name="docs", is_leaf=False)
    subfolder = Node(ref=folder.ref.child("old"), name="old", is_leaf=False)
    leaf = Node(ref=folder.ref.child("a.txt"), name="a.txt", is_leaf=True)
    provider = ConfigurableProvider(root, {str(root_ref): [folder], str(folder.ref): [subfolder, leaf]})
    app = FakeApp(make_version(), FakeRepo(provider), target_ref=leaf.ref)
    async with app.run_test() as pilot:
        screen = app.screen
        assert isinstance(screen, UnitScreen)
        tree = screen.query_one("#folder-tree", Tree)
        await wait_until(pilot, lambda: screen.store.model.landing is not None)
        folder_node = find_node(tree.root, folder.ref)
        assert folder_node is not None
        await wait_until(pilot, lambda: tree.cursor_node is folder_node)

        assert folder_node.is_expanded
        assert [child.data.key for child in folder_node.children if child.data is not None] == [subfolder.ref]
        await wait_until(pilot, lambda: screen.focused is screen.file_table)
