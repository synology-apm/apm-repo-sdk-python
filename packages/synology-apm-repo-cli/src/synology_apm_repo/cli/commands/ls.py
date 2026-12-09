"""``synology-apm-repo-cli ls <ref>`` — lists REF's children. REF is a
filesystem/store path, optionally followed by ``#name/name/...`` to
navigate into a specific catalog/workload/version/item.

``--json`` prints ``{"entries": [...], "notes": [...]}``: an entry is ``naming.node_json``'s
object for an item (or ``name``/``kind``/``size``, and ``id`` under ``--ref``, for a
catalog, workload or version), a note ``naming.note_json``'s.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from typing import Annotated, assert_never

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.browse import walked_ref
from synology_apm_repo.cli.consoles import console
from synology_apm_repo.cli.naming import (
    named_catalogs,
    named_versions,
    named_workloads,
    node_json,
    node_line,
    note_json,
    note_line,
)
from synology_apm_repo.cli.options import KeyOption, NoBrowseOption, ObjectDbIdOption, ProfileOption, ref_view
from synology_apm_repo.cli.paging import render
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import REF_HELP_LS, SHOW_REF_HELP
from synology_apm_repo.sdk import (
    Catalog,
    CatalogFrame,
    FolderNote,
    Located,
    Page,
    RawFrame,
    RootFrame,
    Version,
    Workload,
    WorkloadFrame,
)
from synology_apm_repo.sdk.presentation import safe, visible


@dataclasses.dataclass(frozen=True, slots=True)
class _Listing:
    """What ``ls`` shows: each entry's ``--json`` object and human-readable line, and the
    folder's notes."""

    entries: list[dict[str, object]]
    lines: list[str]
    notes: tuple[FolderNote, ...] = ()


def _stable_id(obj: Catalog | Workload | Version) -> int | str:
    """A catalog's ``catalog_id`` (a string), a workload's or version's integer id."""
    if isinstance(obj, Catalog):
        return str(obj.catalog_id)
    if isinstance(obj, Workload):
        return obj.workload_id
    return obj.version_id


def _catalog_listing(
    named: Sequence[tuple[str, Catalog | Workload | Version]], kind: str, *, show_ref: bool
) -> _Listing:
    """Catalog-level entries, which have no ``Node``: ``name``, ``kind``, ``size``
    (``null``), and under ``--ref`` their internal ``id``, as ``doctor --verbose`` shows it."""
    entries: list[dict[str, object]] = []
    lines: list[str] = []
    for name, obj in named:
        entry: dict[str, object] = {"name": name, "kind": kind, "size": None}
        id_suffix = ""
        if show_ref:
            entry["id"] = _stable_id(obj)
            id_suffix = f"  [dim]id={entry['id']}[/dim]"
        entries.append(entry)
        lines.append(f"{safe(visible(name))}{id_suffix}")
    return _Listing(entries, lines)


async def _node_listing(frame: Located | RawFrame, *, fs_path: str | None, verbose: bool) -> _Listing:
    """``ls`` for a REF inside a version's item tree; a leaf lists itself, like Unix
    ``ls`` on a plain file."""
    page = Page([frame.node]) if frame.node.is_leaf else await frame.provider.children(frame.node)
    return _Listing(
        [node_json(node, fs_path=fs_path) for node in page.nodes],
        [node_line(node, fs_path=fs_path, verbose=verbose) for node in page.nodes],
        page.notes,
    )


def _render_human(listing: _Listing) -> None:
    if not listing.lines and not listing.notes:
        console.print("[dim](empty)[/dim]")
        return
    for line in listing.lines:
        console.print(line)
    for note in listing.notes:
        console.print(note_line(note))


@typer_async
async def ls(
    ctx: typer.Context,
    ref: Annotated[str, typer.Argument(help=REF_HELP_LS)],
    key: KeyOption = None,
    show_ref: Annotated[bool, typer.Option("--ref", help=SHOW_REF_HELP)] = False,
    no_browse: NoBrowseOption = False,
    object_db_id: ObjectDbIdOption = None,
    profile: ProfileOption = None,
) -> None:
    """List REF's children. REF is <path>, optionally followed by
    #<name>/<name>/...: <path> is where the repository lives (a filesystem
    path, or a store-relative path with --profile) and is opened as-is — no
    '#' at all lists the repository's catalogs (backup sources). Add names
    after that single '#', separated by '/', to navigate deeper: the first
    name picks a catalog, the second a workload, the third a version, and
    any further ones go into that version's own item tree. A name
    containing a literal '/' (rare, but real — e.g. a workload named
    '../A') must be percent-encoded within its own segment ('..%2FA') or
    it reads as an extra navigation level instead of part of the name. A
    canonical ref (what --ref prints) starts with '@' instead
    (#@cat:<id>/wl:<id>/ver:<uid>/...), so a first name that itself starts
    with '@' is written '%40...'."""
    state: CliState = ctx.obj
    view = ref_view(ctx, no_browse=no_browse, object_db_id=object_db_id)
    async with walked_ref(state, ref, key, profile=profile, view=view, show_ref=show_ref) as walked:
        frame, show = walked.frame, walked.show_ref
        fs_path_for_notes = walked.fs_path if show else None
        match frame:
            case RootFrame():
                listing = _catalog_listing(await named_catalogs(walked.repo), "catalog", show_ref=show)
            case CatalogFrame(catalog=catalog):
                listing = _catalog_listing(await named_workloads(catalog), "workload", show_ref=show)
            case WorkloadFrame(catalog=catalog, workload=workload):
                listing = _catalog_listing(await named_versions(catalog, workload), "version", show_ref=show)
            case Located() | RawFrame():
                fs_path = walked.fs_path if show else None
                listing = await _node_listing(frame, fs_path=fs_path, verbose=state.verbose)
            case _:
                assert_never(frame)

    payload: dict[str, object] = {
        "entries": listing.entries,
        "notes": [note_json(note, fs_path=fs_path_for_notes) for note in listing.notes],
    }
    render(console, state, json=payload, human=lambda: _render_human(listing), page=True)
