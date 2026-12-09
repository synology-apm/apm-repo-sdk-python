"""``synology-apm-repo-cli find <ref> [--name G] [--type file|dir|symlink|other]
[--size MIN..MAX] [--max-depth N] [--ref]`` — the entries below a folder that match every
condition given (``sdk.find``), from any folder of a version's item tree.

``--json`` prints ``{"entries": [...]}``: each entry is ``path``, its names from REF
joined by ``/``, then ``ls --json``'s keys. A folder that cannot be listed is left out
with a warning on stderr; the rest is still searched.
"""

from __future__ import annotations

from typing import Annotated

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.browse import walked_ref
from synology_apm_repo.cli.consoles import console, err_console
from synology_apm_repo.cli.errors import fail
from synology_apm_repo.cli.naming import node_json, node_suffix
from synology_apm_repo.cli.options import KeyOption, NoBrowseOption, ObjectDbIdOption, ProfileOption, ref_view
from synology_apm_repo.cli.paging import render
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import (
    FIND_MAX_DEPTH_HELP,
    FIND_NAME_HELP,
    FIND_SIZE_HELP,
    FIND_SIZE_INVALID,
    FIND_TYPE_HELP,
    NOT_A_FOLDER,
    REF_HELP_TREE,
    SHOW_REF_HELP,
)
from synology_apm_repo.sdk import EntryKind, FindQuery, Found, Glob, Located, RawFrame, UnreadableFolder, find
from synology_apm_repo.sdk.presentation import safe, visible
from synology_apm_repo.sdk.presentation.wording import unreadable_folder_text

#: The largest size ``--size MIN..`` stands for.
_NO_LIMIT = 2**63 - 1


def parse_size(value: str) -> tuple[int, int]:
    """``--size``'s ``MIN..MAX`` as inclusive bounds; either end may be left out.

    Raises:
        typer.BadParameter: ``value`` is not of that form, or ``MIN`` exceeds ``MAX``.
    """
    low, sep, high = value.partition("..")
    try:
        bounds = (int(low) if low else 0, int(high) if high else _NO_LIMIT)
    except ValueError:
        bounds = None
    if not sep or bounds is None or bounds[0] < 0 or bounds[0] > bounds[1]:
        raise typer.BadParameter(FIND_SIZE_INVALID.format(value=value))
    return bounds


def _glob(value: str | None) -> Glob | None:
    """``--name``'s pattern.

    Raises:
        typer.BadParameter: It ends in a lone backslash.
    """
    if value is None:
        return None
    try:
        return Glob(value)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc


def _line(found: Found, *, fs_path: str | None, verbose: bool) -> str:
    marker = "" if found.node.is_leaf else "/"
    return f"{safe(visible(found.path))}{marker}{node_suffix(found.node, fs_path=fs_path, verbose=verbose)}"


@typer_async
async def find_entries(
    ctx: typer.Context,
    ref: Annotated[str, typer.Argument(help=REF_HELP_TREE)],
    name: Annotated[str | None, typer.Option("--name", help=FIND_NAME_HELP)] = None,
    kind: Annotated[EntryKind | None, typer.Option("--type", help=FIND_TYPE_HELP)] = None,
    size: Annotated[str | None, typer.Option("--size", metavar="MIN..MAX", help=FIND_SIZE_HELP)] = None,
    max_depth: Annotated[int | None, typer.Option("--max-depth", min=1, help=FIND_MAX_DEPTH_HELP)] = None,
    key: KeyOption = None,
    show_ref: Annotated[bool, typer.Option("--ref", help=SHOW_REF_HELP)] = False,
    no_browse: NoBrowseOption = False,
    object_db_id: ObjectDbIdOption = None,
    profile: ProfileOption = None,
) -> None:
    """List the entries below the folder REF names that match every condition given."""
    state: CliState = ctx.obj
    view = ref_view(ctx, no_browse=no_browse, object_db_id=object_db_id)
    query = FindQuery(
        name=_glob(name),
        kind=kind,
        size=parse_size(size) if size is not None else None,
        max_depth=max_depth,
    )
    async with walked_ref(state, ref, key, profile=profile, view=view, show_ref=show_ref) as walked:
        frame = walked.frame
        if not isinstance(frame, Located | RawFrame) or frame.node.is_leaf:
            fail(NOT_A_FOLDER.format(ref=ref))
        found: list[Found] = []
        async for entry in find(frame.provider, frame.node, query):
            if isinstance(entry, UnreadableFolder):
                err_console.print(f"[yellow]warning: {safe(visible(unreadable_folder_text(entry)))}[/yellow]")
            else:
                found.append(entry)
        fs_path = walked.fs_path if walked.show_ref else None

    def human() -> None:
        for entry in found:
            console.print(_line(entry, fs_path=fs_path, verbose=state.verbose))

    payload = {"entries": [{"path": entry.path, **node_json(entry.node, fs_path=fs_path)} for entry in found]}
    render(console, state, json=payload, human=human, page=True)
