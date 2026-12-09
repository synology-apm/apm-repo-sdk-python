"""``Pilot`` tests for how ``UnitScreen`` renders a VM/PC/PS version's ``BrowseView``,
against a fake provider shaped like ``DiskViews``' listing: the volumes at the root, each
listing its folders and files.

The folder tree shows only containers, so a volume is a top-level tree entry; a volume's
file is a file-table row.
"""

from __future__ import annotations

from textual.widgets import Tree

from support.model_factories import make_version
from support.pilot import SDK_TIMEOUT, move_cursor_to, wait_until
from support.refs import browse_ref
from synology_apm_repo.browser.screens.unit_screen import UnitScreen
from synology_apm_repo.sdk.units.base import Node, UnitKind, VolumeFacts
from unit.browser.unit_screen_fakes import (
    FakeApp,
    FakeRepo,
    PagedTreeProvider,
)


def _build_version_volumes() -> tuple[Node, dict[str, list[Node]]]:
    root_ref = browse_ref("repo", "root")
    root = Node(ref=root_ref, name="root", is_leaf=False)
    volume = Node(
        ref=root_ref.child("p2"),
        name="System",
        is_leaf=False,
        of=VolumeFacts(key="p2", fs="ntfs"),
    )
    folder = Node(ref=volume.ref.child("Users"), name="Users", is_leaf=False)
    file = Node(ref=volume.ref.child("boot.ini"), name="boot.ini", is_leaf=True, kind=UnitKind.FILE, size=4)
    return root, {str(root_ref): [volume], str(volume.ref): [folder, file]}


async def test_a_volume_is_a_top_level_folder() -> None:
    root, children_by_ref = _build_version_volumes()
    provider = PagedTreeProvider(root, children_by_ref)
    app = FakeApp(make_version(), FakeRepo(provider))
    async with app.run_test() as pilot:
        screen = app.screen
        assert isinstance(screen, UnitScreen)
        tree = app.screen.query_one("#folder-tree", Tree)
        await wait_until(pilot, lambda: len(tree.root.children) > 0, timeout=SDK_TIMEOUT, interval=0.05)

        assert len(tree.root.children) == 1
        volume_tree_node = tree.root.children[0]
        assert volume_tree_node.data is not None
        assert volume_tree_node.data.payload.ref == root.ref.child("p2")
        assert str(volume_tree_node.label) == "System"
        assert volume_tree_node.allow_expand is True


async def test_expanding_a_volume_reveals_its_folders() -> None:
    root, children_by_ref = _build_version_volumes()
    provider = PagedTreeProvider(root, children_by_ref)
    app = FakeApp(make_version(), FakeRepo(provider))
    async with app.run_test() as pilot:
        tree = app.screen.query_one("#folder-tree", Tree)
        await wait_until(pilot, lambda: len(tree.root.children) > 0, timeout=SDK_TIMEOUT, interval=0.05)
        volume_tree_node = tree.root.children[0]

        await move_cursor_to(pilot, tree, volume_tree_node)
        await pilot.press("enter")
        await wait_until(pilot, lambda: len(volume_tree_node.children) > 0, timeout=SDK_TIMEOUT, interval=0.05)

        # Only the folder is tree-shown; the file is a file-table row.
        assert [c.data.payload.name for c in volume_tree_node.children if c.data is not None] == ["Users"]
