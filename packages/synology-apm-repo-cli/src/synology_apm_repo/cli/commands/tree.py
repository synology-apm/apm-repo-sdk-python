"""``synology-apm-repo-cli tree <ref>`` — recursive listing, depth-limited
so a huge item tree (thousands of mail/Drive items) doesn't get dumped in
full by accident.

``--json`` prints ``{"entries": [...], "notes": [...]}`` as ``ls`` does: an entry is
``ls``'s plus ``is_leaf``, ``children`` and, for a folder that leaves something out,
its own ``notes``; the top-level ``notes`` are those of a version's root, whose entries
are listed at the top level.
"""

from __future__ import annotations

import asyncio
import dataclasses
from contextlib import aclosing
from typing import Annotated, assert_never

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.browse import Walked, walked_ref
from synology_apm_repo.cli.consoles import console
from synology_apm_repo.cli.naming import (
    named_catalogs,
    named_versions,
    named_workloads,
    node_json,
    node_suffix,
    note_json,
    note_line,
)
from synology_apm_repo.cli.options import KeyOption, NoBrowseOption, ObjectDbIdOption, ProfileOption, ref_view
from synology_apm_repo.cli.paging import render
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import REF_HELP_TREE, SHOW_REF_HELP, TREE_DEPTH_HELP
from synology_apm_repo.sdk import (
    Catalog,
    CatalogFrame,
    FolderNote,
    Located,
    Node,
    RawFrame,
    Repository,
    RootFrame,
    TreeWalkOptions,
    UnitProvider,
    Workload,
    WorkloadFrame,
)
from synology_apm_repo.sdk.presentation import safe, visible


@dataclasses.dataclass(frozen=True, slots=True)
class TreeEntry:
    name: str
    #: ``"catalog"``/``"workload"``/``"version"``; empty for an item, whose ``kind``
    #: comes from its ``node``, and for a bare list (``_result_for_frame``).
    kind: str
    is_leaf: bool
    #: An item-tree entry's node, shown as ``ls`` shows it; ``None`` for a
    #: catalog/workload/version-level entry, which has no ``Node`` of its own.
    node: Node | None = None
    children: list[TreeEntry] = dataclasses.field(default_factory=list)
    #: What the listed folder leaves out (``Page.notes``).
    notes: list[FolderNote] = dataclasses.field(default_factory=list)


@dataclasses.dataclass(frozen=True, slots=True)
class _Show:
    """How entries are shown: refs relative to ``fs_path`` (``None`` without ``--ref``)."""

    fs_path: str | None
    verbose: bool


def _item_entry(node: Node) -> TreeEntry:
    return TreeEntry(name=node.name, kind="", is_leaf=node.is_leaf, node=node)


async def _node_entry(node: Node, provider: UnitProvider | None, depth: int) -> TreeEntry:
    """``node`` with ``depth`` levels of folders below it (``UnitProvider.walk``)."""
    top = _item_entry(node)
    if provider is None or node.is_leaf or depth < 1:
        return top
    # The folders listed, waiting for their batch.
    folders = {node.ref: top}
    async with aclosing(provider.walk(node, TreeWalkOptions(max_depth=depth))) as batches:
        async for batch in batches:
            if batch.failed is not None:
                raise batch.failed
            folder = folders.pop(batch.dir.ref)
            folder.notes.extend(batch.notes)
            for child in batch.entries:
                folder.children.append(entry := _item_entry(child))
                if not child.is_leaf:
                    folders[child.ref] = entry
    return top


def _entry_to_json(entry: TreeEntry, show: _Show) -> dict[str, object]:
    """``entry`` as a ``--json`` object: ``ls --json``'s entry plus ``is_leaf``,
    ``children`` and, where the folder leaves something out, ``notes``."""
    if entry.node is not None:
        payload = node_json(entry.node, fs_path=show.fs_path)
    else:
        payload = {"name": entry.name, "kind": entry.kind, "size": None}
    payload["is_leaf"] = entry.is_leaf
    payload["children"] = [_entry_to_json(child, show) for child in entry.children]
    if entry.notes:
        payload["notes"] = [note_json(note, fs_path=show.fs_path) for note in entry.notes]
    return payload


def _render_human(entry: TreeEntry, show: _Show, indent: str = "") -> None:
    marker = "" if entry.is_leaf else "/"
    if entry.node is not None:
        suffix = node_suffix(entry.node, fs_path=show.fs_path, verbose=show.verbose, with_size=False)
        console.print(f"{indent}{safe(visible(entry.node.name))}{marker}{suffix}")
    else:
        console.print(f"{indent}{safe(visible(entry.name))}{marker}")
    for child in entry.children:
        _render_human(child, show, indent + "  ")
    for note in entry.notes:
        console.print(f"{indent}  {note_line(note)}")


def _render_human_entries(entries: list[TreeEntry], show: _Show) -> None:
    for entry in entries:
        _render_human(entry, show)


async def _version_entries(catalog: Catalog, workload: Workload) -> list[TreeEntry]:
    return [
        TreeEntry(name=name, kind="version", is_leaf=True) for name, _version in await named_versions(catalog, workload)
    ]


async def _workload_entries(catalog: Catalog, *, with_versions: bool) -> list[TreeEntry]:
    named = await named_workloads(catalog)
    if not with_versions:
        return [TreeEntry(name=name, kind="workload", is_leaf=False) for name, _workload in named]
    # Gathered: a catalog's workload count is small and bounded.
    children_lists = await asyncio.gather(*(_version_entries(catalog, workload) for _name, workload in named))
    return [
        TreeEntry(name=name, kind="workload", is_leaf=False, children=children)
        for (name, _workload), children in zip(named, children_lists, strict=True)
    ]


async def _catalog_tree(frame: CatalogFrame | WorkloadFrame, depth: int) -> TreeEntry:
    """The tree rooted at a REF that landed on a catalog or workload, neither
    of which is a ``Node``."""
    match frame:
        case WorkloadFrame(catalog=catalog, workload=workload):
            children = await _version_entries(catalog, workload) if depth >= 1 else []
            return TreeEntry(name=workload.display_name, kind="workload", is_leaf=False, children=children)
        case CatalogFrame(catalog=catalog):
            children = await _workload_entries(catalog, with_versions=depth >= 2) if depth >= 1 else []
            return TreeEntry(name=catalog.display_name, kind="catalog", is_leaf=False, children=children)
        case _:
            assert_never(frame)


async def _root_catalog_entries(repo: Repository, depth: int) -> list[TreeEntry]:
    """The repository root's catalogs, as a bare list with no wrapping
    entry. Shown at any ``--depth``, as ``ls`` shows them; ``depth`` gates
    only the workload and version levels below."""
    named = await named_catalogs(repo)
    if depth < 1:
        return [TreeEntry(name=name, kind="catalog", is_leaf=False) for name, _catalog in named]
    # Gathered, as in _workload_entries.
    children_lists = await asyncio.gather(
        *(_workload_entries(catalog, with_versions=depth >= 2) for _name, catalog in named)
    )
    return [
        TreeEntry(name=name, kind="catalog", is_leaf=False, children=children)
        for (name, _catalog), children in zip(named, children_lists, strict=True)
    ]


async def _result_for_frame(repo: Repository, frame: Walked, *, depth: int) -> TreeEntry:
    """The tree at ``frame``; a bare list (the repository's catalogs, a version's
    entries) is the children of an entry with no ``node`` and an empty ``kind``."""
    match frame:
        case RootFrame():
            return TreeEntry(name="", kind="", is_leaf=False, children=await _root_catalog_entries(repo, depth))
        case Located() | RawFrame():
            if frame.node.is_leaf:
                return await _node_entry(frame.node, None, 0)
            if frame.node == frame.provider.root():
                # A version's root (its label, e.g. "Disks", is no addressable entry):
                # its entries at the top level, its notes as the listing's.
                root = await _node_entry(frame.node, frame.provider, depth + 1)
                return dataclasses.replace(root, node=None)
            return await _node_entry(frame.node, frame.provider, depth)
        case CatalogFrame() | WorkloadFrame():
            return await _catalog_tree(frame, depth)
        case _:
            assert_never(frame)


@typer_async
async def tree(
    ctx: typer.Context,
    ref: Annotated[str, typer.Argument(help=REF_HELP_TREE)],
    key: KeyOption = None,
    depth: Annotated[int, typer.Option("--depth", help=TREE_DEPTH_HELP)] = 3,
    show_ref: Annotated[bool, typer.Option("--ref", help=SHOW_REF_HELP)] = False,
    no_browse: NoBrowseOption = False,
    object_db_id: ObjectDbIdOption = None,
    profile: ProfileOption = None,
) -> None:
    """Recursively list everything under REF, up to --depth levels deep."""
    state: CliState = ctx.obj
    view = ref_view(ctx, no_browse=no_browse, object_db_id=object_db_id)
    async with walked_ref(state, ref, key, profile=profile, view=view, show_ref=show_ref) as walked:
        result = await _result_for_frame(walked.repo, walked.frame, depth=depth)
        show = _Show(walked.fs_path if walked.show_ref else None, state.verbose)

    # One shape whatever REF names: a bare list's entries, or the one entry REF names.
    bare = result.node is None and not result.kind
    entries = result.children if bare else [result]
    notes = result.notes if bare else []

    def human() -> None:
        _render_human_entries(entries, show)
        for note in notes:
            console.print(note_line(note))

    payload: dict[str, object] = {
        "entries": [_entry_to_json(entry, show) for entry in entries],
        "notes": [note_json(note, fs_path=show.fs_path) for note in notes],
    }
    render(console, state, json=payload, human=human, page=True)
