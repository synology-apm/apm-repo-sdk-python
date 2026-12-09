"""The CLI's ``Session`` lifecycle: ``cli_session`` (shared by every
command that opens one) and, built on it, ``open_repo``/``opened_repo``,
which discover exactly one repository at a filesystem path or in a
``--profile``-resolved store.
"""

from __future__ import annotations

import contextlib
import dataclasses
from collections.abc import AsyncIterator, Callable
from pathlib import Path

import typer

from synology_apm_repo.cli.consoles import err_console
from synology_apm_repo.cli.errors import fail_from_apm_error, require_one_of
from synology_apm_repo.cli.progress_render import build_progress_meter, finish_live_progress
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.trace_render import build_trace_callback
from synology_apm_repo.sdk import (
    ApmRepoError,
    DiskCache,
    InvalidArgumentError,
    NotFoundError,
    ObjectStore,
    Repository,
    Session,
    TraceEvent,
    default_disk_cache_dir,
)
from synology_apm_repo.sdk.presentation import ProgressCallback
from synology_apm_repo.sdk.profiles import store_from_profile


@dataclasses.dataclass(frozen=True, slots=True)
class CliSession:
    """A ``Session`` with the progress and trace callbacks the CLI's flags
    select, and the ``--profile`` whose store it reads (``None``: a local
    path)."""

    session: Session
    progress: ProgressCallback
    trace: Callable[[TraceEvent], None] | None
    state: CliState
    profile: str | None


@contextlib.asynccontextmanager
async def cli_session(
    state: CliState, *, profile: str | None = None, error_context: Callable[[str], str] | None = None
) -> AsyncIterator[CliSession]:
    """Yield a ``CliSession`` for a command reading ``profile``'s store (or a
    local path), its session reading through the disk cache the global
    options give it (``open_disk_cache``); an ``ApmRepoError`` from opening
    that cache or from the body becomes ``fail_from_apm_error``'s CLI error
    exit (its message put in ``error_context``, called at failure time), and
    the live progress line is cleared and the session closed however the
    body ends."""
    session: Session | None = None
    try:
        session = Session(disk_cache=await open_disk_cache(state, profile))
        yield CliSession(session, build_progress_meter(state).update, build_trace_callback(state), state, profile)
    except ApmRepoError as exc:
        fail_from_apm_error(exc, state, context=error_context)
    finally:
        finish_live_progress(state)
        if session is not None:
            await session.close()


async def open_single_repo(
    session: Session,
    fs_path: str,
    key: str | None,
    *,
    store: ObjectStore | None = None,
    progress: ProgressCallback | None = None,
    trace: Callable[[TraceEvent], None] | None = None,
) -> Repository:
    """Discover exactly one repository at ``fs_path``.

    ``store``, when given (a ``--profile``-resolved ``ObjectStore``), is
    scanned with ``fs_path`` as the store-relative ``root``; otherwise
    ``fs_path`` is a local filesystem path.

    Raises:
        NotFoundError: No repository is found under ``fs_path``.
        InvalidArgumentError: Several are (sibling repo-ids in one bucket
            are one ``Repository`` with several catalogs).
    """
    if store is not None:
        repos = await session.open(store, key, root=fs_path, progress=progress, trace=trace)
    else:
        repos = await session.open(fs_path, key, progress=progress, trace=trace)
    if not repos:
        raise NotFoundError(f"no repository found at {fs_path!r}", ref=fs_path)
    if len(repos) > 1:
        roots = ", ".join(repo.layout.repo_root for repo in repos)
        raise InvalidArgumentError(
            f"{len(repos)} repositories found under {fs_path!r} ({roots}) — point at one specifically",
            ref=fs_path,
        )
    return repos[0]


def disk_cache_dir(state: CliState) -> Path:
    """``--disk-cache-dir``, else the SDK's default directory."""
    return state.disk_cache_dir if state.disk_cache_dir is not None else default_disk_cache_dir()


async def open_disk_cache(state: CliState, profile: str | None) -> DiskCache | None:
    """The disk cache the global options give a command reading ``profile``'s
    store; none under ``--no-disk-cache`` or without a profile. The default
    directory is skipped, with a warning, if it cannot be used.

    Raises:
        InvalidArgumentError: ``--disk-cache-dir`` names a directory that
            cannot be used.
    """
    if profile is None or state.no_disk_cache:
        return None
    directory = disk_cache_dir(state)
    try:
        return await DiskCache.open(directory, max_bytes=state.disk_cache_mib << 20)
    except OSError as exc:
        if state.disk_cache_dir is not None:
            raise InvalidArgumentError(f"--disk-cache-dir {str(directory)!r} cannot be used: {exc}") from exc
        err_console.print(f"warning: reading without the disk cache {str(directory)!r}: {exc}", markup=False)
        return None


async def open_repo(cli: CliSession, fs_path: str, key: str | None) -> Repository:
    """``open_single_repo`` through ``cli``'s session and callbacks: ``fs_path``
    is a local path, or with ``cli.profile`` a root within that profile's
    store.

    Raises:
        InvalidArgumentError: ``--disk-cache-dir`` without ``--profile``.
    """
    profile = cli.profile
    if profile is None and cli.state.disk_cache_dir is not None:
        raise InvalidArgumentError("--disk-cache-dir caches a remote store; it needs --profile")
    store = await store_from_profile(profile) if profile is not None else None
    return await open_single_repo(cli.session, fs_path, key, store=store, progress=cli.progress, trace=cli.trace)


@contextlib.asynccontextmanager
async def opened_repo(
    fs_path: str, key: str | None, *, profile: str | None, state: CliState
) -> AsyncIterator[Repository]:
    """Open exactly one repository at ``fs_path`` via ``open_repo``
    inside a ``cli_session`` and yield it; an ``ApmRepoError`` from the open
    or from the caller's own ``async with`` body is the CLI error exit.

    Callers needing ``require_one_of(ctx, repo, profile)``-style validation of
    REPO/``--profile`` run it themselves before entering this context
    manager — a bare argument mismatch isn't an ``ApmRepoError``."""
    async with cli_session(state, profile=profile) as cli:
        yield await open_repo(cli, fs_path, key)


def opened_repo_or_profile(
    ctx: typer.Context, repo: str | None, key: str | None, *, profile: str | None
) -> contextlib.AbstractAsyncContextManager[Repository]:
    """``require_one_of`` (REPO XOR ``--profile``), checked eagerly before
    any repository is opened, then ``opened_repo``; for
    ``doctor``/``key``/``verify``."""
    require_one_of(ctx, repo, profile)
    return opened_repo(repo or "", key, profile=profile, state=ctx.obj)
