"""Unit tests for ``synology_apm_repo.sdk.units.resolve`` — the
prefix-guided descent behind ``Repository.resolve`` and the TUI's goto-ref,
plus the ``SupportsDirectRefLookup`` dispatch for a provider whose
``extra_segments`` don't grow with depth (Drive's shape, here a fake)."""

from __future__ import annotations

import pytest

from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk import Page
from synology_apm_repo.sdk.units.base import Node, RestorableUnit, SupportsDirectRefLookup
from synology_apm_repo.sdk.units.pages import CHILDREN_PAGE_SIZE, ChildPage
from synology_apm_repo.sdk.units.resolve import PagedPath, find_node, find_path_with_pages
from synology_apm_repo.sdk.units.unit_provider import UnitProvider


@faithful_to(UnitProvider)
class _RecordingProvider(UnitProvider):
    """A ``UnitProvider`` over a hand-built ``ref -> children`` map that
    records the ref of every ``children()`` call."""

    def __init__(self, root: Node, children_by_ref: dict[str, list[Node]]) -> None:
        self._root = root
        self._children_by_ref = children_by_ref
        self.children_calls: list[str] = []

    def root(self) -> Node:
        return self._root

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        self.children_calls.append(str(node.ref))
        return Page(
            self._children_by_ref.get(str(node.ref), [])[offset : offset + limit if limit is not None else None]
        )

    async def _open(self, node: Node) -> RestorableUnit:
        raise NotImplementedError


@faithful_to(UnitProvider, SupportsDirectRefLookup)
class _FlatIdProvider(UnitProvider):
    """A ``SupportsDirectRefLookup`` provider with flat, depth-independent
    ids, as Drive's are."""

    def __init__(self, nodes_by_id: dict[str, Node], parent_by_id: dict[str, str | None]) -> None:
        self._nodes_by_id = nodes_by_id
        self._parent_by_id = parent_by_id
        self.children_calls: list[str] = []

    def root(self) -> Node:
        raise NotImplementedError

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        self.children_calls.append(str(node.ref))
        item_id = node.ref.extra_segments[0]
        kids = [n for iid, n in self._nodes_by_id.items() if self._parent_by_id.get(iid) == item_id]
        return Page(kids[offset : offset + limit if limit is not None else None])

    async def _open(self, node: Node) -> RestorableUnit:
        raise NotImplementedError

    async def resolve_extra(self, extra_segments: tuple[str, ...]) -> Node | None:
        if len(extra_segments) != 1:
            return None
        return self._nodes_by_id.get(extra_segments[0])

    async def parent_of(self, node: Node) -> Node | None:
        parent_id = self._parent_by_id.get(node.ref.extra_segments[0])
        return self._nodes_by_id.get(parent_id) if parent_id is not None else None


def _node(*segments: str, is_leaf: bool = False) -> Node:
    return Node(ref=browse_ref("repo", *segments), name=segments[-1] if segments else "root", is_leaf=is_leaf)


class TestFindNodeGenericDescent:
    async def test_root_itself_is_the_target(self) -> None:
        root = _node("root")
        provider = _RecordingProvider(root, {})

        assert await find_node(provider, root.ref) == root
        assert provider.children_calls == []

    async def test_finds_a_target_nested_several_levels_deep(self) -> None:
        nodes = [_node(*[f"n{j}" for j in range(i + 1)], is_leaf=(i == 3)) for i in range(4)]
        children_by_ref = {str(nodes[i].ref): [nodes[i + 1]] for i in range(3)}
        provider = _RecordingProvider(nodes[0], children_by_ref)

        assert await find_node(provider, nodes[3].ref) == nodes[3]
        assert provider.children_calls == [str(n.ref) for n in nodes[:3]]

    async def test_target_not_present_anywhere_returns_none(self) -> None:
        root = _node("root")
        child = _node("root", "child", is_leaf=True)
        missing_ref = browse_ref("repo", "root", "missing")
        provider = _RecordingProvider(root, {str(root.ref): [child]})

        assert await find_node(provider, missing_ref) is None

    async def test_leaf_children_are_never_recursed_into(self) -> None:
        root = _node("root")
        leaf = _node("root", "leaf", is_leaf=True)
        missing_ref = browse_ref("repo", "root", "missing")
        provider = _RecordingProvider(root, {str(root.ref): [leaf]})

        assert await find_node(provider, missing_ref) is None
        assert provider.children_calls == [str(root.ref)]  # the leaf is never listed

    async def test_never_recurses_into_a_non_matching_sibling_subtree(self) -> None:
        """A non-leaf sibling listed before the target is never listed."""
        expensive_dir = _node("root", "expensive")
        expensive_child = _node("root", "expensive", "deep", is_leaf=True)
        target = _node("root", "target", is_leaf=True)
        root = _node("root")
        provider = _RecordingProvider(
            root,
            {
                str(root.ref): [expensive_dir, target],  # expensive listed FIRST
                str(expensive_dir.ref): [expensive_child],
            },
        )

        assert await find_node(provider, target.ref) == target
        assert provider.children_calls == [str(root.ref)]

    async def test_stops_paginating_a_wide_level_as_soon_as_the_match_is_found(self) -> None:
        """A level wider than ``CHILDREN_PAGE_SIZE`` whose match is on the first
        page."""
        target = _node("root", "target", is_leaf=True)
        siblings = [target] + [_node("root", f"other{i}", is_leaf=True) for i in range(CHILDREN_PAGE_SIZE * 3)]
        root = _node("root")
        provider = _RecordingProvider(root, {str(root.ref): siblings})

        assert await find_node(provider, target.ref) == target
        assert provider.children_calls == [str(root.ref)]

    async def test_continues_to_a_later_page_when_the_match_is_not_on_the_first(self) -> None:
        target = _node("root", "target", is_leaf=True)
        first_page = [_node("root", f"other{i}", is_leaf=True) for i in range(CHILDREN_PAGE_SIZE)]
        root = _node("root")
        provider = _RecordingProvider(root, {str(root.ref): [*first_page, target]})

        assert await find_node(provider, target.ref) == target
        assert provider.children_calls == [str(root.ref), str(root.ref)]  # two pages fetched

    async def test_a_leaf_that_is_only_a_partial_prefix_match_is_not_descended_into(self) -> None:
        """A leaf whose ref is a proper prefix of the target's, which a
        well-formed provider never produces."""
        confused_leaf = _node("root", "branch", is_leaf=True)
        root = _node("root")
        missing_ref = browse_ref("repo", "root", "branch", "deeper")
        provider = _RecordingProvider(root, {str(root.ref): [confused_leaf]})

        assert await find_node(provider, missing_ref) is None

    async def test_a_root_marked_as_a_leaf_is_never_descended_into(self) -> None:
        leaf_root = _node("root", is_leaf=True)
        missing_ref = browse_ref("repo", "root", "child")
        provider = _RecordingProvider(leaf_root, {})

        assert await find_node(provider, missing_ref) is None
        assert provider.children_calls == []

    async def test_a_prefix_match_whose_own_subtree_never_actually_reaches_the_target(self) -> None:
        """A child whose ref is a prefix of the target's, but whose subtree
        diverges one level down."""
        target_ref = browse_ref("repo", "a", "b", "c")
        root = _node("a")
        branch = _node("a", "b")
        unrelated_grandchild = _node("a", "b", "d", is_leaf=True)
        provider = _RecordingProvider(root, {str(root.ref): [branch], str(branch.ref): [unrelated_grandchild]})

        assert await find_node(provider, target_ref) is None
        assert provider.children_calls == [str(root.ref), str(branch.ref)]


class TestFindPathWithPagesGenericDescent:
    async def test_root_itself_is_the_target(self) -> None:
        root = _node("root")
        provider = _RecordingProvider(root, {})

        assert await find_path_with_pages(provider, root.ref) == PagedPath((root,), ())
        assert provider.children_calls == []

    async def test_finds_a_target_nested_several_levels_deep(self) -> None:
        nodes = [_node(*[f"n{j}" for j in range(i + 1)], is_leaf=(i == 3)) for i in range(4)]
        children_by_ref = {str(nodes[i].ref): [nodes[i + 1]] for i in range(3)}
        provider = _RecordingProvider(nodes[0], children_by_ref)

        result = await find_path_with_pages(provider, nodes[3].ref)

        assert result == PagedPath(
            tuple(nodes),
            tuple(ChildPage(0, (nodes[i + 1],), exhausted=True, size=CHILDREN_PAGE_SIZE) for i in range(3)),
        )

    async def test_a_leaf_root_that_is_not_the_target_has_no_path(self) -> None:
        root = _node("root", is_leaf=True)
        provider = _RecordingProvider(root, {})

        assert await find_path_with_pages(provider, browse_ref("repo", "root", "x")) is None
        assert provider.children_calls == []

    async def test_target_not_present_anywhere_returns_none(self) -> None:
        root = _node("root")
        child = _node("root", "child", is_leaf=True)
        missing_ref = browse_ref("repo", "root", "missing")
        provider = _RecordingProvider(root, {str(root.ref): [child]})

        assert await find_path_with_pages(provider, missing_ref) is None

    async def test_the_whole_page_holding_the_match_is_returned_but_no_other_subtree_listed(self) -> None:
        """Every sibling on the match's page (the TUI shows that page), but no
        non-matching subtree listed."""
        expensive_dir = _node("root", "expensive")
        target = _node("root", "target", is_leaf=True)
        root = _node("root")
        provider = _RecordingProvider(root, {str(root.ref): [target, expensive_dir]})  # target listed FIRST

        result = await find_path_with_pages(provider, target.ref)

        assert result == PagedPath(
            (root, target), (ChildPage(0, (target, expensive_dir), exhausted=True, size=CHILDREN_PAGE_SIZE),)
        )
        assert provider.children_calls == [str(root.ref)]

    async def test_only_the_page_holding_the_match_is_kept_of_a_wide_level(self) -> None:
        others = [_node("root", f"other{i}", is_leaf=True) for i in range(5)]
        target = _node("root", "target", is_leaf=True)
        root = _node("root")
        provider = _RecordingProvider(root, {str(root.ref): [*others, target, _node("root", "after", is_leaf=True)]})

        result = await find_path_with_pages(provider, target.ref, page_size=2)

        assert result is not None
        assert result.pages == (ChildPage(4, (others[4], target), exhausted=False, size=2),)
        assert provider.children_calls == [str(root.ref)] * 3  # stops at the match's page

    async def test_a_prefix_candidate_keeps_the_page_it_is_on(self) -> None:
        """No exact match on a level: the candidate a later level resolves through is
        returned with its own page, not the last one listed."""
        branch = _node("a", "b")
        root = _node("a")
        leaf = _node("a", "b", "c", is_leaf=True)
        tail = [_node("a", f"z{i}", is_leaf=True) for i in range(3)]
        provider = _RecordingProvider(root, {str(root.ref): [branch, *tail], str(branch.ref): [leaf]})

        result = await find_path_with_pages(provider, leaf.ref, page_size=2)

        assert result is not None
        assert result.pages == (
            ChildPage(0, (branch, tail[0]), exhausted=False, size=2),
            ChildPage(0, (leaf,), exhausted=True, size=2),
        )

    async def test_a_page_size_that_is_not_positive_is_refused(self) -> None:
        root = _node("root")
        with pytest.raises(ValueError, match="page_size must be positive"):
            await find_path_with_pages(_RecordingProvider(root, {}), root.ref, page_size=0)


class TestSupportsDirectRefLookupDispatch:
    """Drive's shape: ``extra_segments`` is a flat, depth-independent id,
    so resolution goes through ``SupportsDirectRefLookup.resolve_extra``/
    ``parent_of`` instead of the prefix descent."""

    def _provider(self) -> _FlatIdProvider:
        root = _node("root_sentinel")
        folder = _node("folder1")
        leaf = _node("leaf1", is_leaf=True)
        return _FlatIdProvider(
            nodes_by_id={"root_sentinel": root, "folder1": folder, "leaf1": leaf},
            parent_by_id={"folder1": "root_sentinel", "leaf1": "folder1"},
        )

    async def test_find_node_resolves_directly_without_any_children_call(self) -> None:
        provider = self._provider()
        leaf = provider._nodes_by_id["leaf1"]

        assert await find_node(provider, leaf.ref) == leaf
        assert provider.children_calls == []

    async def test_find_node_returns_none_for_an_unknown_id(self) -> None:
        provider = self._provider()
        missing_ref = browse_ref("repo", "does-not-exist")

        assert await find_node(provider, missing_ref) is None

    async def test_find_path_with_pages_rebuilds_the_nested_ancestor_chain(self) -> None:
        provider = self._provider()
        root, folder, leaf = (provider._nodes_by_id[k] for k in ("root_sentinel", "folder1", "leaf1"))

        result = await find_path_with_pages(provider, leaf.ref)

        assert result == PagedPath(
            (root, folder, leaf),
            (
                ChildPage(0, (folder,), exhausted=True, size=CHILDREN_PAGE_SIZE),
                ChildPage(0, (leaf,), exhausted=True, size=CHILDREN_PAGE_SIZE),
            ),
        )

    async def test_find_path_with_pages_returns_none_for_an_unknown_id(self) -> None:
        provider = self._provider()
        missing_ref = browse_ref("repo", "does-not-exist")

        assert await find_path_with_pages(provider, missing_ref) is None

    async def test_find_path_with_pages_keeps_the_page_of_a_wide_ancestor_level_holding_the_step(self) -> None:
        nodes_by_id = {"root_sentinel": _node("root_sentinel")}
        parent_by_id: dict[str, str | None] = {}
        for i in range(CHILDREN_PAGE_SIZE):
            child_id = f"sibling{i}"
            nodes_by_id[child_id] = _node(child_id, is_leaf=True)
            parent_by_id[child_id] = "root_sentinel"
        nodes_by_id["leaf1"] = _node("leaf1", is_leaf=True)
        parent_by_id["leaf1"] = "root_sentinel"
        provider = _FlatIdProvider(nodes_by_id, parent_by_id)
        leaf = nodes_by_id["leaf1"]

        result = await find_path_with_pages(provider, leaf.ref)

        assert result is not None
        assert result.pages == (ChildPage(CHILDREN_PAGE_SIZE, (leaf,), exhausted=True, size=CHILDREN_PAGE_SIZE),)

    async def test_a_step_its_parent_does_not_list_has_no_path(self) -> None:
        """A provider whose ``parent_of`` names a folder that does not list the node:
        browsing cannot reach it, so neither does a path."""
        root, stray, listed = _node("root_sentinel"), _node("stray", is_leaf=True), _node("listed", is_leaf=True)

        class _Unlisting(_FlatIdProvider):
            async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
                return Page([n for n in (await super().children(node, offset, limit)).nodes if n is not stray])

        provider = _Unlisting(
            {"root_sentinel": root, "stray": stray, "listed": listed},
            {"stray": "root_sentinel", "listed": "root_sentinel"},
        )

        assert await find_path_with_pages(provider, stray.ref) is None


class TestPagedPath:
    def test_the_target_and_each_page_by_the_node_whose_children_it_holds(self) -> None:
        root, folder, leaf = _node("r"), _node("r", "f"), _node("r", "f", "x", is_leaf=True)
        pages = (ChildPage(0, (folder,), exhausted=True, size=2), ChildPage(0, (leaf,), exhausted=True, size=2))

        path = PagedPath((root, folder, leaf), pages)

        assert path.target == leaf
        assert path.pages_by_ref == {root.ref: pages[0], folder.ref: pages[1]}

    @pytest.mark.parametrize("count", [0, 2])
    def test_a_page_per_step_but_the_target_is_required(self, count: int) -> None:
        root, folder = _node("r"), _node("r", "f")
        page = ChildPage(0, (folder,), exhausted=True, size=2)
        with pytest.raises(ValueError, match="steps need"):
            PagedPath((root, folder), (page,) * count)

    def test_an_empty_chain_is_refused(self) -> None:
        with pytest.raises(ValueError, match="steps need"):
            PagedPath((), ())

    def test_a_page_that_does_not_hold_its_step_is_refused(self) -> None:
        root, folder, other = _node("r"), _node("r", "f"), _node("r", "g")
        with pytest.raises(ValueError, match="does not hold"):
            PagedPath((root, folder), (ChildPage(0, (other,), exhausted=True, size=2),))
