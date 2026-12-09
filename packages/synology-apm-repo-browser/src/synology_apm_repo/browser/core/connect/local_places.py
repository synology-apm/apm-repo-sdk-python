"""Where ``LocalPathPicker`` can go: the parent of a directory, the
"Places" list above every volume root, and which folders it hides. Pure;
``runtime/connect.py`` gathers the inputs.
"""

from __future__ import annotations

import stat
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from synology_apm_repo.browser.strings import CONNECT_LOCAL_PLACE_CWD, CONNECT_LOCAL_PLACE_HOME


@dataclass(frozen=True, slots=True)
class Place:
    """One entry of the Places: home, the current directory or a volume root."""

    label: str
    path: str


@dataclass(frozen=True, slots=True)
class Folder:
    """A subfolder; ``hidden`` ones are listed only on request."""

    name: str
    hidden: bool


def is_hidden(name: str, attributes: int | None) -> bool:
    """Whether a folder is hidden: by its hidden or system attribute where
    the file system keeps them (``attributes``, Windows'
    ``st_file_attributes``), else (``None``) by a leading dot."""
    if attributes is not None:
        return bool(attributes & (stat.FILE_ATTRIBUTE_HIDDEN | stat.FILE_ATTRIBUTE_SYSTEM))
    return name.startswith(".")


def parent_of(path: str) -> str | None:
    """The directory above ``path``; ``None`` at a volume root (``/``,
    ``C:\\``, ``\\\\server\\share\\``), whose way up is the Places list."""
    here = Path(path)
    parent = here.parent
    return None if parent == here else str(parent)


def mount_parents(platform: str, user: str) -> tuple[str, ...]:
    """Directories whose subdirectories are mounted volumes on
    ``platform`` (a ``sys.platform`` value); Windows lists drives instead."""
    if platform == "darwin":
        return ("/Volumes",)
    if platform.startswith("linux"):
        return ("/mnt", f"/media/{user}", f"/run/media/{user}")
    return ()


def local_places(*, volumes: Sequence[str], home: str, cwd: str) -> tuple[Place, ...]:
    """Home, the current directory, then each volume root, without
    repeating a path."""
    places: list[Place] = []
    seen: set[str] = set()
    for label, path in [(CONNECT_LOCAL_PLACE_HOME, home), (CONNECT_LOCAL_PLACE_CWD, cwd), *((v, v) for v in volumes)]:
        if path and path not in seen:
            seen.add(path)
            places.append(Place(label, path))
    return tuple(places)
