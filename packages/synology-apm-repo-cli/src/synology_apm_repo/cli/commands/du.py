"""``synology-apm-repo-cli du <ref>`` — what the folder REF names holds below it
(``sdk.du``): its regular files' sizes and the bytes their data takes, its files and
folders.

``--json`` prints ``{"bytes", "allocated", "files", "dirs"}``. A folder that cannot be
listed is left out with a warning on stderr; the rest is still summed.
"""

from __future__ import annotations

from typing import Annotated

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.browse import walked_ref
from synology_apm_repo.cli.consoles import console, err_console
from synology_apm_repo.cli.errors import fail
from synology_apm_repo.cli.options import KeyOption, NoBrowseOption, ObjectDbIdOption, ProfileOption, ref_view
from synology_apm_repo.cli.paging import render
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import NOT_A_FOLDER, REF_HELP_TREE
from synology_apm_repo.sdk import Located, RawFrame, du
from synology_apm_repo.sdk.presentation import safe, visible
from synology_apm_repo.sdk.presentation.wording import disk_usage_text, unreadable_folder_text


@typer_async
async def disk_usage(
    ctx: typer.Context,
    ref: Annotated[str, typer.Argument(help=REF_HELP_TREE)],
    key: KeyOption = None,
    no_browse: NoBrowseOption = False,
    object_db_id: ObjectDbIdOption = None,
    profile: ProfileOption = None,
) -> None:
    """Sum up what the folder REF names holds below it: its files' sizes, the bytes their
    data takes, and how many files and folders there are."""
    state: CliState = ctx.obj
    view = ref_view(ctx, no_browse=no_browse, object_db_id=object_db_id)
    async with walked_ref(state, ref, key, profile=profile, view=view, show_ref=False) as walked:
        frame = walked.frame
        if not isinstance(frame, Located | RawFrame) or frame.node.is_leaf:
            fail(NOT_A_FOLDER.format(ref=ref))
        usage = await du(frame.provider, frame.node)
    for folder in usage.unreadable:
        err_console.print(f"[yellow]warning: {safe(visible(unreadable_folder_text(folder)))}[/yellow]")

    payload = {"bytes": usage.bytes, "allocated": usage.allocated, "files": usage.files, "dirs": usage.dirs}
    render(console, state, json=payload, human=lambda: console.print(disk_usage_text(usage)))
