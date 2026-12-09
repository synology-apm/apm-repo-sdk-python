"""``units/unit_provider.py``: ``UnitProvider.unit`` refuses a node whose ``access`` is
``Unavailable`` before its provider's ``_open`` runs, and no provider can redefine it;
``UnitProvider.walk`` hands out a subtree's folders, each whole."""

from __future__ import annotations

from contextlib import aclosing

import pytest

from support.content_fakes import BlockingContentSource
from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk.errors import DataCorruptError, NotRestorableError
from synology_apm_repo.sdk.presentation.wording import unavailable_text
from synology_apm_repo.sdk.units.base import (
    READABLE,
    Access,
    Lack,
    MissingObjects,
    Node,
    Page,
    RestorableUnit,
    TreeWalkOptions,
    Unavailable,
    UnitKind,
    Unreadable,
    VolumeFacts,
    WalkOrder,
)
from synology_apm_repo.sdk.units.unit_provider import ClosableUnitProvider, UnitProvider

_ROOT = Node(ref=browse_ref("repo"), name="root", is_leaf=False)


@faithful_to(ClosableUnitProvider)
class _RecordingProvider(ClosableUnitProvider):
    """Records every node its ``_open`` is asked for, and every ``close``."""

    def __init__(self) -> None:
        self.opened: list[Node] = []
        self.closed = 0

    def root(self) -> Node:
        return _ROOT

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        return Page([])

    async def _open(self, node: Node) -> RestorableUnit:
        self.opened.append(node)
        return RestorableUnit.from_node(node, BlockingContentSource())

    async def close(self) -> None:
        self.closed += 1


def _leaf(name: str, access: Access = READABLE, of: VolumeFacts | None = None) -> Node:
    return Node(ref=browse_ref("repo", name), name=name, is_leaf=True, kind=UnitKind.FILE, access=access, of=of)


async def test_a_readable_leaf_is_opened_by_the_provider() -> None:
    provider = _RecordingProvider()
    leaf = _leaf("a.txt")

    unit = await provider.unit(leaf)

    assert provider.opened == [leaf]
    assert unit.ref == leaf.ref


@pytest.mark.parametrize(
    ("leaf", "words"),
    [
        (_leaf("a.zip", Unavailable(Lack.CLOUD_ONLY)), "a cloud file not downloaded"),
        (_leaf("fifo", Unavailable(Lack.NO_CONTENT)), "it has no content"),
        (
            _leaf(
                "Local Disk (C:)",
                Unavailable(Unreadable.ENCRYPTED),
                VolumeFacts(key="p2", state=Unreadable.ENCRYPTED, fs="ntfs"),
            ),
            "encrypted",
        ),
    ],
    ids=["cloud_only", "no_content", "unreadable_volume"],
)
async def test_an_unavailable_node_is_refused_before_the_provider_opens_it(leaf: Node, words: str) -> None:
    provider = _RecordingProvider()

    with pytest.raises(NotRestorableError, match=words) as raised:
        await provider.unit(leaf)

    assert isinstance(leaf.access, Unavailable)
    assert raised.value.safe_message == f'"{leaf.name}": {unavailable_text(leaf.access)}'
    assert raised.value.ref == str(leaf.ref)
    assert provider.opened == []


def test_a_provider_that_redefines_unit_fails_when_defined() -> None:
    with pytest.raises(TypeError, match=r"redefines UnitProvider.unit"):

        class _Bypassing(UnitProvider):
            def root(self) -> Node:
                return _ROOT

            async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
                return Page([])

            async def _open(self, node: Node) -> RestorableUnit:
                raise AssertionError("not reached")

            async def unit(self, node: Node) -> RestorableUnit:  # type: ignore[misc]
                return await self._open(node)


async def test_a_closable_provider_closes_on_leaving_its_async_with() -> None:
    async with _RecordingProvider() as provider:
        assert isinstance(provider, UnitProvider)
    assert provider.closed == 1


# -- walk ---------------------------------------------------------------------


def _dir(*segments: str) -> Node:
    return Node(ref=browse_ref("repo", *segments), name=segments[-1] if segments else "root", is_leaf=False)


def _file(*segments: str) -> Node:
    return Node(ref=browse_ref("repo", *segments), name=segments[-1], is_leaf=True, kind=UnitKind.FILE)


@faithful_to(UnitProvider)
class _TreeProvider(UnitProvider):
    """A fixed tree: ``root/{d/{f, e/{deep}}, g, h/{i}}``; ``failing`` folders raise, and
    every ``children`` call is recorded."""

    def __init__(self, failing: frozenset[str] = frozenset()) -> None:
        self.listed: list[str] = []
        self._failing = failing
        self._children = {
            _dir().ref: [_dir("d"), _file("g"), _dir("h")],
            _dir("d").ref: [_file("d", "f"), _dir("d", "e")],
            _dir("d", "e").ref: [_file("d", "e", "deep")],
            _dir("h").ref: [_file("h", "i")],
        }

    def root(self) -> Node:
        return _dir()

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        self.listed.append(node.name)
        if node.name in self._failing:
            raise DataCorruptError(f"{node.name} is damaged")
        notes = (MissingObjects(1),) if node.name == "h" else ()
        return Page(self._children.get(node.ref, []), notes)

    async def _open(self, node: Node) -> RestorableUnit:
        raise AssertionError("not used")


async def _walked(provider: UnitProvider, options: TreeWalkOptions | None = None) -> list[tuple[str, int, list[str]]]:
    return [
        (batch.dir.name, batch.depth, [entry.name for entry in batch.entries])
        async for batch in provider.walk(provider.root(), options or TreeWalkOptions())
    ]


async def test_a_walk_hands_each_folder_whole_before_the_folders_below_it() -> None:
    assert await _walked(_TreeProvider()) == [
        ("root", 0, ["d", "g", "h"]),
        ("d", 1, ["f", "e"]),
        ("e", 2, ["deep"]),
        ("h", 1, ["i"]),
    ]


async def test_a_post_order_walk_hands_each_folder_after_its_contents() -> None:
    walked = await _walked(_TreeProvider(), TreeWalkOptions(order=WalkOrder.POST_ORDER))

    assert [(name, depth) for name, depth, _ in walked] == [("e", 2), ("d", 1), ("h", 1), ("root", 0)]


async def test_a_skipped_folder_is_not_listed_nor_anything_below_it() -> None:
    provider = _TreeProvider()
    walk = provider.walk(provider.root())
    names = []
    async for batch in walk:
        names.append(batch.dir.name)
        if batch.dir.name == "root":
            walk.skip(next(entry for entry in batch.entries if entry.name == "d"))

    assert names == ["root", "h"]
    assert "d" not in provider.listed and "e" not in provider.listed


@pytest.mark.parametrize(("max_depth", "folders"), [(0, []), (1, ["root"]), (2, ["root", "d", "h"])])
async def test_max_depth_bounds_the_levels_of_folders_walked(max_depth: int, folders: list[str]) -> None:
    provider = _TreeProvider()

    walked = await _walked(provider, TreeWalkOptions(max_depth=max_depth))

    assert [name for name, _, _ in walked] == folders
    assert provider.listed == folders


async def test_a_folder_that_cannot_be_listed_is_handed_failed_and_the_walk_goes_on() -> None:
    batches = [batch async for batch in _TreeProvider(failing=frozenset({"d"})).walk(_dir())]

    assert [(batch.dir.name, len(batch.entries)) for batch in batches] == [("root", 3), ("d", 0), ("h", 1)]
    assert isinstance(batches[1].failed, DataCorruptError)
    assert (batches[0].failed, batches[2].failed) == (None, None)


async def test_a_folders_notes_come_with_its_batch() -> None:
    notes = {batch.dir.name: batch.notes async for batch in _TreeProvider().walk(_dir())}

    assert notes == {"root": (), "d": (), "e": (), "h": (MissingObjects(1),)}


async def test_closing_a_walk_lists_no_further_folder() -> None:
    provider = _TreeProvider()

    async with aclosing(provider.walk(_dir())) as batches:
        async for batch in batches:
            if batch.dir.name == "d":
                break

    assert provider.listed == ["root", "d"]
