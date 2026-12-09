"""Unit tests for ``browser.runtime.connect``: folder listings and the local store."""

from __future__ import annotations

import os
import stat
import sys
import threading
from pathlib import Path

import pytest

from synology_apm_repo.browser.core.connect.local_picker import Folders, Places
from synology_apm_repo.browser.core.connect.local_places import Folder
from synology_apm_repo.browser.core.connect.validate import ConnectValidationError
from synology_apm_repo.browser.runtime import connect
from synology_apm_repo.browser.strings import CONNECT_NO_PATH_WARNING, CONNECT_PATH_NOT_A_DIRECTORY_WARNING
from synology_apm_repo.sdk import LocalFsStore


def _hide(path: Path) -> Path:
    """``path`` made hidden the file system's way: the hidden attribute
    where it keeps one (Windows), else a leading dot."""
    if sys.platform == "win32":
        import ctypes

        assert ctypes.windll.kernel32.SetFileAttributesW(str(path), stat.FILE_ATTRIBUTE_HIDDEN)
        return path
    return path.rename(path.with_name("." + path.name))


def test_subdirectories_lists_only_folders_sorted_case_insensitively(tmp_path: Path) -> None:
    for name in ("beta", "Alpha", "gamma"):
        (tmp_path / name).mkdir()
    (tmp_path / "a-file.txt").write_text("x")

    assert connect.subdirectories(str(tmp_path)) == [
        Folder("Alpha", False),
        Folder("beta", False),
        Folder("gamma", False),
    ]


def test_subdirectories_marks_hidden_folders(tmp_path: Path) -> None:
    (tmp_path / "shown").mkdir()
    (tmp_path / "secret").mkdir()
    secret = _hide(tmp_path / "secret")

    assert sorted(connect.subdirectories(str(tmp_path)), key=lambda f: f.name.lstrip(".")) == [
        Folder(secret.name, True),
        Folder("shown", False),
    ]


def test_read_listing_of_an_unreadable_folder_carries_the_error(tmp_path: Path) -> None:
    listing = connect.read_listing(str(tmp_path / "missing"))

    assert isinstance(listing, Folders)
    assert listing.folders == ()
    assert listing.error


def test_read_listing_above_the_volumes_is_the_places(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)

    listing = connect.read_listing(None)

    assert isinstance(listing, Places)
    paths = [place.path for place in listing.places]
    assert os.getcwd() in paths
    assert tmp_path.anchor in paths


def test_a_symlink_in_a_mount_parent_is_no_volume(tmp_path: Path) -> None:
    (tmp_path / "USB").mkdir()
    try:
        (tmp_path / "Macintosh HD").symlink_to(tmp_path.anchor, target_is_directory=True)
    except OSError:
        pytest.skip("creating a symlink needs a privilege here")

    assert connect._mounted(str(tmp_path)) == [os.path.join(str(tmp_path), "USB")]


def test_existing_directory_names_only_an_existing_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "sub").mkdir()
    (tmp_path / "a-file.txt").write_text("x")
    monkeypatch.chdir(tmp_path)

    assert connect.existing_directory(f"  {tmp_path}  ") == str(tmp_path)
    assert connect.existing_directory("sub") == str(tmp_path / "sub")
    assert connect.existing_directory("a-file.txt") is None
    assert connect.existing_directory(str(tmp_path / "missing")) is None
    assert connect.existing_directory("   ") is None


async def test_local_store_opens_the_folder_labelled_by_its_absolute_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "repo").mkdir()
    monkeypatch.chdir(tmp_path)

    store, label = await connect.local_store(" repo ")

    assert isinstance(store, LocalFsStore)
    assert label == str(tmp_path / "repo")


@pytest.mark.parametrize(
    ("typed", "warning"),
    [("   ", CONNECT_NO_PATH_WARNING), ("a-file.txt", CONNECT_PATH_NOT_A_DIRECTORY_WARNING)],
)
async def test_local_store_rejects_text_naming_no_folder(
    typed: str, warning: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a-file.txt").write_text("x")
    monkeypatch.chdir(tmp_path)

    with pytest.raises(ConnectValidationError, match=warning):
        await connect.local_store(typed)


async def test_local_store_touches_the_file_system_only_off_the_event_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A dead network drive must not freeze the dialog on Open."""
    loop_thread = threading.get_ident()
    on_loop: list[str] = []
    real_stat = os.stat

    def recording_stat(path: object, *args: object, **kwargs: object) -> os.stat_result:
        if str(tmp_path) in str(path) and threading.get_ident() == loop_thread:
            on_loop.append(str(path))
        return real_stat(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(os, "stat", recording_stat)

    await connect.local_store(str(tmp_path))

    assert on_loop == []
