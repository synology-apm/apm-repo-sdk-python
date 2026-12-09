"""Unit tests for ``synology_apm_repo.sdk.units.pages``: a node's children a page at a
time, with an exact ``exhausted``."""

from __future__ import annotations

import pytest

from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk import Page
from synology_apm_repo.sdk.units.base import Node, RestorableUnit
from synology_apm_repo.sdk.units.pages import ChildPage, all_children, children_page, iter_pages
from synology_apm_repo.sdk.units.unit_provider import UnitProvider


def _node(name: str) -> Node:
    return Node(ref=browse_ref("repo", "root", name), name=name, is_leaf=True)


_ROOT = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)


@faithful_to(UnitProvider)
class _Provider(UnitProvider):
    """``count`` children of the root, recording each ``children()`` call's range."""

    def __init__(self, count: int) -> None:
        self._children = [_node(f"c{i}") for i in range(count)]
        self.calls: list[tuple[int, int | None]] = []

    def root(self) -> Node:
        return _ROOT

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        self.calls.append((offset, limit))
        return Page(self._children[offset : offset + limit if limit is not None else None])

    async def _open(self, node: Node) -> RestorableUnit:
        raise NotImplementedError


@pytest.mark.parametrize(
    ("count", "offset", "names", "exhausted"),
    [
        (5, 0, ["c0", "c1"], False),
        (4, 2, ["c2", "c3"], True),  # ends exactly where the listing does
        (3, 2, ["c2"], True),
        (2, 4, [], True),  # past the end
    ],
)
async def test_a_page_says_exactly_whether_children_follow(
    count: int, offset: int, names: list[str], exhausted: bool
) -> None:
    provider = _Provider(count)

    page = await children_page(provider, _ROOT, offset, size=2)

    assert ([c.name for c in page.children], page.offset, page.exhausted) == (names, offset, exhausted)
    assert provider.calls == [(offset, 3)]  # one child past the page


@pytest.mark.parametrize(("offset", "size"), [(-1, 2), (0, 0)])
async def test_a_negative_offset_or_an_empty_page_is_refused(offset: int, size: int) -> None:
    with pytest.raises(ValueError, match="offset >= 0 and size > 0"):
        await children_page(_Provider(1), _ROOT, offset, size)


async def test_pages_run_from_the_first_to_the_last_and_no_further() -> None:
    provider = _Provider(4)

    pages = [page async for page in iter_pages(provider, _ROOT, size=2)]

    assert [(p.offset, len(p.children), p.exhausted) for p in pages] == [(0, 2, False), (2, 2, True)]
    assert provider.calls == [(0, 3), (2, 3)]


async def test_all_children_are_every_page_together() -> None:
    provider = _Provider(1201)

    assert [c.name for c in await all_children(provider, _ROOT)] == [f"c{i}" for i in range(1201)]


def test_a_child_page_is_a_value() -> None:
    assert ChildPage(0, (), exhausted=True, size=2) == ChildPage(0, (), exhausted=True, size=2)


@pytest.mark.parametrize(
    ("offset", "exhausted", "previous", "next_", "whole"),
    [
        (0, True, None, None, True),
        (0, False, None, 2, False),
        (2, False, 0, 4, False),
        (3, True, 1, None, False),  # an unaligned page still turns by its own size
        (1, True, 0, None, False),  # and never before the first child
    ],
)
def test_a_page_knows_its_neighbours(
    offset: int, exhausted: bool, previous: int | None, next_: int | None, whole: bool
) -> None:
    children = (_node("a"),) if exhausted else (_node("a"), _node("b"))  # a page that is not the last is full
    page = ChildPage(offset, children, exhausted=exhausted, size=2)

    assert (page.previous_offset, page.next_offset, page.whole) == (previous, next_, whole)


@pytest.mark.parametrize(
    ("offset", "count", "size", "exhausted"),
    [(-1, 0, 2, True), (0, 0, 0, True), (0, 3, 2, True), (0, 1, 2, False)],
    ids=["negative-offset", "empty-size", "more-children-than-size", "short-but-not-last"],
)
def test_an_impossible_page_is_refused(offset: int, count: int, size: int, exhausted: bool) -> None:
    """A short page that is not the last would make ``next_offset`` skip children."""
    with pytest.raises(ValueError, match="fewer only on the last page"):
        ChildPage(offset, tuple(_node(f"c{i}") for i in range(count)), exhausted=exhausted, size=size)
