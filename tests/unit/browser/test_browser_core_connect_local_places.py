"""Unit tests for ``browser.core.connect.local_places``."""

from __future__ import annotations

import stat
import sys

import pytest

from synology_apm_repo.browser.core.connect.local_places import (
    Place,
    is_hidden,
    local_places,
    mount_parents,
    parent_of,
)

_windows = pytest.mark.skipif(sys.platform != "win32", reason="Windows path rules")
_posix = pytest.mark.skipif(sys.platform == "win32", reason="POSIX path rules")


@pytest.mark.parametrize(
    ("path", "parent"),
    [
        pytest.param("C:\\", None, marks=_windows, id="drive-root"),
        pytest.param("Z:\\", None, marks=_windows, id="other-drive-root"),
        pytest.param("\\\\server\\share\\", None, marks=_windows, id="unc-share-root"),
        pytest.param("C:\\Users", "C:\\", marks=_windows, id="drive-child"),
        pytest.param("\\\\server\\share\\dir", "\\\\server\\share\\", marks=_windows, id="unc-child"),
        pytest.param("/", None, marks=_posix, id="root"),
        pytest.param("/home", "/", marks=_posix, id="root-child"),
        pytest.param("/Volumes/USB/dir", "/Volumes/USB", marks=_posix, id="volume-child"),
    ],
)
def test_parent_of_is_none_only_at_a_volume_root(path: str, parent: str | None) -> None:
    assert parent_of(path) == parent


@pytest.mark.parametrize(
    ("platform", "expected"),
    [
        ("win32", ()),
        ("darwin", ("/Volumes",)),
        ("linux", ("/mnt", "/media/alice", "/run/media/alice")),
    ],
)
def test_mount_parents_per_platform(platform: str, expected: tuple[str, ...]) -> None:
    assert mount_parents(platform, "alice") == expected


def test_local_places_lists_home_and_cwd_before_volumes_without_repeats() -> None:
    assert local_places(volumes=["/", "/home/alice", "/mnt/usb"], home="/home/alice", cwd="/") == (
        Place("Home", "/home/alice"),
        Place("Current directory", "/"),
        Place("/mnt/usb", "/mnt/usb"),
    )


def test_local_places_skips_an_unknown_home() -> None:
    assert local_places(volumes=["C:\\"], home="", cwd="D:\\work") == (
        Place("Current directory", "D:\\work"),
        Place("C:\\", "C:\\"),
    )


@pytest.mark.parametrize(
    ("name", "attributes", "hidden"),
    [
        pytest.param(".git", None, True, id="dot-folder-without-attributes"),
        pytest.param("data", None, False, id="plain-folder-without-attributes"),
        pytest.param("$RECYCLE.BIN", stat.FILE_ATTRIBUTE_HIDDEN | stat.FILE_ATTRIBUTE_SYSTEM, True, id="hidden-system"),
        pytest.param("ProgramData", stat.FILE_ATTRIBUTE_HIDDEN, True, id="hidden-attribute"),
        pytest.param("Recovery", stat.FILE_ATTRIBUTE_SYSTEM, True, id="system-attribute"),
        pytest.param(".vscode", stat.FILE_ATTRIBUTE_DIRECTORY, False, id="dot-folder-with-attributes"),
        pytest.param("Users", stat.FILE_ATTRIBUTE_DIRECTORY | stat.FILE_ATTRIBUTE_READONLY, False, id="readonly"),
    ],
)
def test_is_hidden_uses_attributes_where_kept_else_a_leading_dot(
    name: str, attributes: int | None, hidden: bool
) -> None:
    assert is_hidden(name, attributes) is hidden
