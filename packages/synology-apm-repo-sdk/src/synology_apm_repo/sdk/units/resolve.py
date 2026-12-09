"""Resolving a ``NodeRef`` against a provider's tree without visiting every
node in it — shared by ``Repository.resolve`` (which only needs the final
``Node``) and the TUI's goto-ref feature (which also needs the ancestor
chain and, for each ancestor, the page of its children that holds the next
step, to show it the way browsing to it would).

For a provider whose ``extra_segments`` grow by exactly one segment per
tree level (true for every provider except Drive/Team Drive, which key
nodes by a depth-independent id instead), a target's ``extra_segments``
is a checkable prefix relationship: a child is only worth descending
into when its ref is a prefix of the target's. ``find_node``/
``find_path_with_pages`` use exactly that to visit only the nodes on
the real path to the target. A provider that can't support this instead
implements ``SupportsDirectRefLookup``, checked via ``isinstance`` before
falling back to descent. A provider implementing ``SupportsNamedChildren`` finds each
step by name, when only the target (not each level's children) is needed.
"""

from __future__ import annotations

import dataclasses
import itertools
from collections.abc import Mapping, Sequence

from ..errors import InvalidArgumentError, NotFoundError
from ..presentation.format import quote
from .base import Node, SupportsDirectRefLookup, SupportsNamedChildren
from .node_ref import NodeRef, ambiguous_matches, match_display_name
from .pages import CHILDREN_PAGE_SIZE, ChildPage, iter_pages
from .unit_provider import UnitProvider


@dataclasses.dataclass(frozen=True, slots=True)
class PagedPath:
    """A node and the pages that show it: ``chain`` is ``(root, ..., target)`` and
    ``pages[i]`` the page of ``chain[i]``'s children that holds ``chain[i + 1]``, so a
    frontend shows ``target`` the way browsing to it would.

    Raises:
        ValueError: ``chain`` is empty, or a page is missing or does not hold its step.
    """

    chain: tuple[Node, ...]
    pages: tuple[ChildPage, ...]

    def __post_init__(self) -> None:
        if not self.chain or len(self.pages) != len(self.chain) - 1:
            raise ValueError(
                f"PagedPath: {len(self.chain)} steps need {len(self.chain) - 1} pages, got {len(self.pages)}"
            )
        for page, step in zip(self.pages, self.chain[1:], strict=True):
            if all(child.ref != step.ref for child in page.children):
                raise ValueError(f"PagedPath: the page at {page.offset} does not hold {step.ref}")

    @property
    def target(self) -> Node:
        """The node the path leads to."""
        return self.chain[-1]

    @property
    def pages_by_ref(self) -> Mapping[NodeRef, ChildPage]:
        """Each page keyed by the ref of the node whose children it holds."""
        return {step.ref: page for step, page in zip(self.chain[:-1], self.pages, strict=True)}


def _is_strict_prefix(shorter: tuple[str, ...], longer: tuple[str, ...]) -> bool:
    return len(shorter) < len(longer) and longer[: len(shorter)] == shorter


async def _children_matching(
    provider: UnitProvider, node: Node, target_extra: tuple[str, ...], page_size: int
) -> tuple[tuple[Node, ChildPage] | None, list[tuple[Node, ChildPage]]]:
    """Fetches ``node``'s children, paginated, returning ``(exact, candidates)``, each
    child with the page it is on.

    ``exact`` is the one child (if any) whose ``extra_segments`` equals
    ``target_extra`` — unambiguous, so paginating stops the instant it's
    found.

    ``candidates`` is every non-leaf child whose ``extra_segments`` is a
    strictly shorter prefix of ``target_extra`` — normally at most one, but
    a provider may give a child a ref that extends a sibling's. With no exact
    match every page is fetched."""
    candidates: list[tuple[Node, ChildPage]] = []
    async for page in iter_pages(provider, node, page_size):
        for child in page.children:
            child_extra = child.ref.extra_segments
            if child_extra == target_extra:
                return (child, page), candidates
            if not child.is_leaf and _is_strict_prefix(child_extra, target_extra):
                candidates.append((child, page))
    return None, candidates


def _worth_trying(
    exact: tuple[Node, ChildPage] | None, candidates: list[tuple[Node, ChildPage]]
) -> list[tuple[Node, ChildPage]]:
    """An exact match is unambiguous, so only it; otherwise each prefix candidate in
    turn, since an earlier one's subtree may not hold the target."""
    return [exact] if exact is not None else candidates


async def _find_below(provider: UnitProvider, node: Node, target: tuple[str, ...]) -> Node | None:
    """The node at or below ``node`` whose ``extra_segments`` are ``target``; a
    ``SupportsNamedChildren`` provider finds each step by name."""
    if node.ref.extra_segments == target:
        return node
    if node.is_leaf:
        return None
    if isinstance(provider, SupportsNamedChildren):
        own = node.ref.extra_segments
        if not _is_strict_prefix(own, target):
            return None
        step: Node | None = node
        for name in target[len(own) :]:
            step = await child_by_segment(provider, step, name, human=False) if step is not None else None
        return step
    exact, candidates = await _children_matching(provider, node, target, CHILDREN_PAGE_SIZE)
    for child, _ in _worth_trying(exact, candidates):
        found = await _find_below(provider, child, target)
        if found is not None:
            return found
    return None


async def _path_below(
    provider: UnitProvider, node: Node, target: tuple[str, ...], page_size: int
) -> tuple[list[Node], list[ChildPage]] | None:
    """The chain from ``node`` down to ``target`` and each step's page holding the next,
    found by listing: the pages are what the caller wants, so ``SupportsNamedChildren``
    is no shortcut here."""
    if node.ref.extra_segments == target:
        return [node], []
    if node.is_leaf:
        return None
    exact, candidates = await _children_matching(provider, node, target, page_size)
    for child, page in _worth_trying(exact, candidates):
        deeper = await _path_below(provider, child, target, page_size)
        if deeper is not None:
            chain, pages = deeper
            return [node, *chain], [page, *pages]
    return None


async def _direct_ancestor_chain(provider: SupportsDirectRefLookup, leaf: Node) -> list[Node]:
    """``[root, ..., leaf]`` for a provider that can't expose ancestry via
    ``extra_segments`` itself — walks ``SupportsDirectRefLookup.parent_of``
    up from ``leaf`` until it returns ``None`` (the version root)."""
    chain = [leaf]
    current = leaf
    while True:
        parent = await provider.parent_of(current)
        if parent is None:
            return list(reversed(chain))
        chain.append(parent)
        current = parent


async def find_node(provider: UnitProvider, target: NodeRef) -> Node | None:
    """The single ``Node`` whose own ``ref`` equals ``target``, or ``None``.
    Visits only the nodes on the real path to ``target`` — never a
    non-matching sibling's subtree."""
    if isinstance(provider, SupportsDirectRefLookup):
        return await provider.resolve_extra(target.extra_segments)
    return await _find_below(provider, provider.root(), target.extra_segments)


async def _page_holding(provider: UnitProvider, node: Node, child: Node, page_size: int) -> ChildPage | None:
    """The page of ``node``'s children that holds ``child`` (by ref); ``None`` when
    ``node`` does not list it."""
    async for page in iter_pages(provider, node, page_size):
        if any(c.ref == child.ref for c in page.children):
            return page
    return None


async def find_path_with_pages(
    provider: UnitProvider, target: NodeRef, *, page_size: int = CHILDREN_PAGE_SIZE
) -> PagedPath | None:
    """``target`` with its ancestors and, for each, the ``page_size`` page of its children
    holding the next step. Only those pages are kept: a goto into a folder of tens of
    thousands of entries holds one page of it, as browsing there page by page would.

    ``None`` if ``target`` isn't in this tree, or a step on its path is one its parent
    does not list (browsing could not reach it either).

    Raises:
        ValueError: ``page_size`` is not positive.
    """
    if page_size <= 0:
        raise ValueError(f"page_size must be positive, got {page_size}")
    if isinstance(provider, SupportsDirectRefLookup):
        node = await provider.resolve_extra(target.extra_segments)
        if node is None:
            return None
        chain = await _direct_ancestor_chain(provider, node)
        pages = []
        for parent, child in itertools.pairwise(chain):
            page = await _page_holding(provider, parent, child, page_size)
            if page is None:
                return None
            pages.append(page)
        return PagedPath(tuple(chain), tuple(pages))
    found = await _path_below(provider, provider.root(), target.extra_segments, page_size)
    return PagedPath(tuple(found[0]), tuple(found[1])) if found is not None else None


async def child_by_segment(provider: UnitProvider, node: Node, segment: str, *, human: bool) -> Node | None:
    """``node``'s child ``segment`` names: by display name in a human ref (``disambiguate``
    suffixes included), by its ref's next segment in a canonical one; ``None`` when there
    is none. A ``SupportsNamedChildren`` provider finds it without listing.

    Raises:
        InvalidArgumentError: A human ``segment`` is the name several children share.
    """
    if node.is_leaf:
        return None
    if isinstance(provider, SupportsNamedChildren):
        return await provider.child_named(node, segment, human=human)
    children = (await provider.children(node)).nodes
    if not human:
        target = (*node.ref.extra_segments, segment)
        return next((c for c in children if c.ref.extra_segments == target), None)
    pairs = [(c.name, str(c.ref)) for c in children]
    found = match_display_name(segment, pairs, children)
    if found is None and (candidates := ambiguous_matches(segment, pairs)):
        raise InvalidArgumentError(
            f"item named {quote(segment)} is ambiguous ({len(candidates)} matches) — "
            f"use one of: {', '.join(quote(c) for c in candidates)}",
            ref=segment,
        )
    return found


async def deepest(provider: UnitProvider, segments: Sequence[str], *, human: bool) -> tuple[Node, int]:
    """How far ``segments`` (a ref's below its version) lead down from the root: the
    deepest node reached and how many of them led there.

    Raises:
        InvalidArgumentError: A human segment is the name several children share.
    """
    node = provider.root()
    if isinstance(provider, SupportsDirectRefLookup) and not human:
        found = await provider.resolve_extra(tuple(segments))
        return (found, len(segments)) if found is not None else (node, 0)
    for depth, segment in enumerate(segments):
        child = await child_by_segment(provider, node, segment, human=human)
        if child is None:
            return node, depth
        node = child
    return node, len(segments)


def not_in_folder(ref: NodeRef, depth: int) -> NotFoundError:
    """The error for ``ref`` (as given) whose segments stop matching at ``depth``: no
    such name in the folder before it."""
    return NotFoundError(
        f"no {quote(ref.segments[depth])} in {quote(str(dataclasses.replace(ref, segments=ref.segments[:depth])))}",
        ref=str(ref),
    )
