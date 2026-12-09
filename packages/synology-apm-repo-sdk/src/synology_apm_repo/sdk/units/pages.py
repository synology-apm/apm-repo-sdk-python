"""A node's children a page at a time: ``children_page`` and the ``ChildPage`` it returns,
shared by ``resolve.py`` and every frontend that lists a folder page by page (the TUI
shows one page of a folder at a time)."""

from __future__ import annotations

import dataclasses
from collections.abc import AsyncIterator

from .base import FolderNote, Node
from .unit_provider import UnitProvider

CHILDREN_PAGE_SIZE = 500
"""The default page size, large enough that a real tree level usually fits in one page and
small enough that a wide level is never fetched, nor kept in memory, whole."""


@dataclasses.dataclass(frozen=True, slots=True)
class ChildPage:
    """One page of a node's children: ``children`` start at ``offset`` among them, exactly
    ``size`` of them unless the page is the last; ``exhausted`` when none follow; ``notes``
    what the folder's listing leaves out (``Page.notes``). A page
    knows its own neighbours (``next_offset``, ``previous_offset``), so turning it needs
    no page size from elsewhere and skips no child.

    Raises:
        ValueError: ``offset`` is negative, ``size`` not positive, ``children`` more
            than ``size``, or fewer on a page that is not the last.
    """

    offset: int
    children: tuple[Node, ...]
    exhausted: bool
    size: int = dataclasses.field(kw_only=True)
    notes: tuple[FolderNote, ...] = dataclasses.field(default=(), kw_only=True)

    def __post_init__(self) -> None:
        count = len(self.children)
        if self.offset < 0 or self.size <= 0 or count > self.size or (count < self.size and not self.exhausted):
            raise ValueError(
                f"ChildPage(offset={self.offset}, size={self.size}, {count} children,"
                f" exhausted={self.exhausted}): offset >= 0, size > 0 and size children"
                " (fewer only on the last page) required"
            )

    @property
    def next_offset(self) -> int | None:
        """Where the next page starts; ``None`` on the last page."""
        return None if self.exhausted else self.offset + self.size

    @property
    def previous_offset(self) -> int | None:
        """Where the previous page starts; ``None`` on the first page."""
        return None if self.offset == 0 else max(self.offset - self.size, 0)

    @property
    def whole(self) -> bool:
        """Whether this page holds every child, being both the first page and the last."""
        return self.offset == 0 and self.exhausted


async def children_page(
    provider: UnitProvider, node: Node, offset: int = 0, size: int = CHILDREN_PAGE_SIZE
) -> ChildPage:
    """The page of ``node``'s children from ``offset``, at most ``size`` of them.

    ``exhausted`` is exact (one child past the page is read to tell).

    Raises:
        ValueError: ``offset`` is negative or ``size`` not positive.
    """
    if offset < 0 or size <= 0:
        raise ValueError(f"children_page(offset={offset}, size={size}): offset >= 0 and size > 0 required")
    page = await provider.children(node, offset=offset, limit=size + 1)
    children = page.nodes
    return ChildPage(offset, tuple(children[:size]), exhausted=len(children) <= size, size=size, notes=page.notes)


async def iter_pages(provider: UnitProvider, node: Node, size: int = CHILDREN_PAGE_SIZE) -> AsyncIterator[ChildPage]:
    """``node``'s children page after page, from the first to the last. A consumer that
    stops early never asks for the next page."""
    offset: int | None = 0
    while offset is not None:
        page = await children_page(provider, node, offset, size)
        yield page
        offset = page.next_offset


async def all_children(provider: UnitProvider, node: Node) -> list[Node]:
    """Every child of ``node``, page after page."""
    return [child async for page in iter_pages(provider, node) for child in page.children]
