"""The connect dialog's I/O: listing local directories and places, building
an ``ObjectStore`` from its fields and scanning one for repositories. The
dialog keeps only its widgets."""

from __future__ import annotations

import asyncio
import os
import sys

from synology_apm_repo.browser.core.connect.local_picker import Folders, Listing, Places
from synology_apm_repo.browser.core.connect.local_places import (
    Folder,
    Place,
    is_hidden,
    local_places,
    mount_parents,
)
from synology_apm_repo.browser.core.connect.validate import (
    ConnectValidationError,
    local_path,
    remote_config,
    validate_local,
)
from synology_apm_repo.browser.strings import CONNECT_PATH_NOT_A_DIRECTORY_WARNING
from synology_apm_repo.sdk import (
    LocalFsStore,
    NotFoundError,
    ObjectStore,
    Repository,
    Session,
)
from synology_apm_repo.sdk.presentation import ProgressCallback, ProgressMeter
from synology_apm_repo.sdk.profiles import BackendKind, store_from_config

#: Whether ``scandir`` reads file attributes along with the names (Windows),
#: so the hidden attribute costs no extra call.
_HAS_FILE_ATTRIBUTES = hasattr(os.stat_result, "st_file_attributes")


def read_listing(location: str | None) -> Listing:
    """What ``LocalPathPicker`` lists at ``location`` (``None``: the
    Places); a folder that cannot be read lists its error. Blocking: call
    it off the event loop."""
    if location is None:
        return Places(places())
    try:
        return Folders(tuple(subdirectories(location)))
    except OSError as exc:
        return Folders(error=exc.strerror or str(exc))


def subdirectories(path: str) -> list[Folder]:
    """``path``'s subfolders, sorted case-insensitively. Blocking.

    Raises:
        OSError: ``path`` cannot be listed.
    """
    with os.scandir(path) as entries:
        folders = [Folder(entry.name, is_hidden(entry.name, _attributes(entry))) for entry in entries if _is_dir(entry)]
    return sorted(folders, key=lambda folder: (folder.name.casefold(), folder.name))


def _is_dir(entry: os.DirEntry[str]) -> bool:
    try:
        return entry.is_dir()
    except OSError:
        return False


def _attributes(entry: os.DirEntry[str]) -> int | None:
    if not _HAS_FILE_ATTRIBUTES:
        return None
    try:
        return int(getattr(entry.stat(follow_symlinks=False), "st_file_attributes"))  # noqa: B009 - Windows-only field
    except OSError:
        return 0


def places() -> tuple[Place, ...]:
    """Home, the current directory and every drive or mounted volume.
    Blocking."""
    listdrives = getattr(os, "listdrives", None)
    volumes: list[str] = list(listdrives()) if listdrives is not None else ["/"]
    user = os.environ.get("USER") or os.environ.get("LOGNAME") or ""
    for parent in mount_parents(sys.platform, user):
        volumes.extend(_mounted(parent))
    home = os.path.expanduser("~")
    return local_places(volumes=volumes, home="" if home == "~" else home, cwd=os.getcwd())


def _mounted(parent: str) -> list[str]:
    """The folders directly in ``parent``, which mounts volumes there; a
    symlink (macOS's ``/Volumes/Macintosh HD`` to ``/``) is no volume."""
    try:
        with os.scandir(parent) as entries:
            names = [entry.name for entry in entries if _is_dir(entry) and not entry.is_symlink()]
    except OSError:
        return []
    return [os.path.join(parent, name) for name in sorted(names, key=lambda name: (name.casefold(), name))]


def existing_directory(raw_path: str) -> str | None:
    """The folder typed text names (``local_path``), or ``None`` when it
    names none. Blocking."""
    path = local_path(raw_path)
    return path if path is not None and os.path.isdir(path) else None


async def local_store(raw_path: str) -> tuple[ObjectStore, str]:
    """A ``LocalFsStore`` for the typed path, with the label to show for
    it; the file system is touched only off the event loop.

    Raises:
        ConnectValidationError: The path is blank or names no folder.
        PermissionDeniedError: The folder cannot be accessed.
    """
    path = validate_local(raw_path)
    return await asyncio.to_thread(_open_local, path), path


def _open_local(path: str) -> LocalFsStore:
    if not os.path.isdir(path):
        raise ConnectValidationError(CONNECT_PATH_NOT_A_DIRECTORY_WARNING)
    return LocalFsStore(path)


async def remote_store(backend: BackendKind, fields: dict[str, str | bool]) -> tuple[ObjectStore, str]:
    """The store a remote backend's form fields describe, with its label.

    Raises:
        ConnectValidationError: A field is missing or malformed.
        ProfileFieldError: Azure rejected the account URL.
    """
    config = remote_config(backend, fields)
    return await store_from_config(config, fields), config.label


async def scan_repositories(
    session: Session,
    store: ObjectStore,
    label: str,
    *,
    on_progress: ProgressCallback,
) -> list[Repository]:
    """Every repository ``session`` discovers in ``store`` (a remote one read
    through the session's disk cache); ``on_progress`` receives the scan's
    progress.

    Raises:
        NotFoundError: The store holds no repository.
    """
    meter = ProgressMeter(callback=on_progress)
    repos = [repo async for repo in session.discover(store, progress=meter.update)]
    if not repos:
        raise NotFoundError(f"no repository found at {label!r}")
    return repos
