"""``synology-apm-repo-cli cache info|clear`` — what the disk cache of
remote stores' backup data holds (``--disk-cache-dir``, else the SDK's
default directory), and deleting it."""

from __future__ import annotations

import asyncio
from typing import Annotated

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.consoles import console, err_console
from synology_apm_repo.cli.errors import unwrap
from synology_apm_repo.cli.paging import render
from synology_apm_repo.cli.repo_session import disk_cache_dir
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import CACHE_HELP, CACHE_PROFILE_HELP
from synology_apm_repo.sdk import clear_disk_cache, disk_cache_usage
from synology_apm_repo.sdk.presentation import format_bytes, pluralize
from synology_apm_repo.sdk.profiles import get_profile

app = typer.Typer(help=CACHE_HELP)

ProfileFilter = Annotated[str | None, typer.Option("--profile", help=CACHE_PROFILE_HELP)]


async def _identity(state: CliState, profile: str | None) -> str | None:
    if profile is None:
        return None
    return (await unwrap(get_profile(profile), verbose=state.verbose)).config.descriptor().cache_identity


@typer_async
async def info(ctx: typer.Context, profile: ProfileFilter = None) -> None:
    """Print where the disk cache is and what it holds."""
    state: CliState = ctx.obj
    directory = disk_cache_dir(state)
    usage = await asyncio.to_thread(disk_cache_usage, directory, await _identity(state, profile))
    max_bytes = state.disk_cache_mib << 20
    render(
        console,
        state,
        json={
            "dir": str(directory),
            "profile": profile,
            "blocks": usage.blocks,
            "bytes": usage.size,
            "max_bytes": max_bytes,
        },
        human=lambda: console.print(
            f'Disk cache "{directory}": {format_bytes(usage.size)} in '
            f"{usage.blocks} {pluralize(usage.blocks, 'block')} of {format_bytes(max_bytes)}",
            markup=False,
            highlight=False,
            soft_wrap=True,
        ),
    )


@typer_async
async def clear(ctx: typer.Context, profile: ProfileFilter = None) -> None:
    """Delete what the disk cache holds; commands reading a store fetch
    what they need again."""
    state: CliState = ctx.obj
    directory = disk_cache_dir(state)
    clearing = await asyncio.to_thread(clear_disk_cache, directory, await _identity(state, profile))
    gone, left = clearing.cleared, clearing.kept
    if left.blocks:
        err_console.print(
            f"warning: {left.blocks} {pluralize(left.blocks, 'block')} ({format_bytes(left.size)}) "
            "in use by another process were kept",
            markup=False,
            highlight=False,
            soft_wrap=True,
        )
    if state.quiet and not state.json:
        return
    render(
        console,
        state,
        json={
            "dir": str(directory),
            "profile": profile,
            "blocks": gone.blocks,
            "bytes": gone.size,
            "kept_blocks": left.blocks,
        },
        human=lambda: console.print(
            f"Cleared {format_bytes(gone.size)} in {gone.blocks} {pluralize(gone.blocks, 'block')} "
            f'from the disk cache "{directory}"',
            markup=False,
            highlight=False,
            soft_wrap=True,
        ),
    )


app.command("info")(info)
app.command("clear")(clear)
