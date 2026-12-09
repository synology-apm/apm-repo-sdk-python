"""``Pilot`` tests for ``LocalPathPicker``'s wiring, hosted alone in a bare
``App``: keys and clicks reach the rules (tested purely in
``test_browser_core_connect_local_picker.py``), the path field follows, and
no file-system read runs on the event loop."""

from __future__ import annotations

import os
import threading
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, override

import pytest
from textual.app import App, ComposeResult
from textual.pilot import Pilot
from textual.widgets import Input, OptionList

from support.pilot import wait_for_workers, wait_until
from synology_apm_repo.browser.core.connect.local_places import Folder, Place
from synology_apm_repo.browser.runtime import connect
from synology_apm_repo.browser.screens.local_path_picker import LocalPathPicker
from synology_apm_repo.browser.strings import CONNECT_LOCAL_LOADING


class _Host(App[None]):
    def __init__(self, path: str) -> None:
        super().__init__()
        self._path = path

    @override
    def compose(self) -> ComposeResult:
        yield LocalPathPicker(self._path)


@asynccontextmanager
async def _open_picker(path: Path | str) -> AsyncIterator[tuple[Pilot[None], LocalPathPicker]]:
    """A picker at ``path``, listed, with the list focused through ``focus()``."""
    app = _Host(str(path))
    async with app.run_test() as pilot:
        picker = app.query_one(LocalPathPicker)
        await _wait_listed(pilot, picker, str(path))
        picker.focus()
        await wait_until(pilot, lambda: _list(picker).has_focus)
        yield pilot, picker


def _list(picker: LocalPathPicker) -> OptionList:
    return picker.query_one(OptionList)


def _field(picker: LocalPathPicker) -> Input:
    return picker.query_one(Input)


def _labels(picker: LocalPathPicker) -> list[str]:
    folder_list = _list(picker)
    return [str(folder_list.get_option_at_index(i).prompt) for i in range(folder_list.option_count)]


def _highlighted(picker: LocalPathPicker) -> str | None:
    index = _list(picker).highlighted
    return None if index is None else _labels(picker)[index]


async def _wait_listed(pilot: Pilot[Any], picker: LocalPathPicker, location: str | None) -> None:
    await wait_until(
        pilot,
        lambda: picker._state.location == location and CONNECT_LOCAL_LOADING not in _labels(picker),
        message=f"{location!r} was never listed",
    )


async def _choose(pilot: Pilot[Any], picker: LocalPathPicker, label: str) -> None:
    _list(picker).highlighted = _labels(picker).index(label)
    await pilot.press("enter")


async def test_lists_up_then_the_subfolders_and_leaves_the_field(tmp_path: Path) -> None:
    for name in ("beta", "Alpha"):
        (tmp_path / name).mkdir()
    (tmp_path / "a-file.txt").write_text("x")

    async with _open_picker(tmp_path) as (_pilot, picker):
        assert _labels(picker) == ["..", "Alpha", "beta"]
        assert picker.path == str(tmp_path)


async def test_choosing_a_folder_lists_it_and_fills_the_field(tmp_path: Path) -> None:
    (tmp_path / "child" / "grandchild").mkdir(parents=True)

    async with _open_picker(tmp_path) as (pilot, picker):
        await _choose(pilot, picker, "child")
        await _wait_listed(pilot, picker, str(tmp_path / "child"))
        assert _labels(picker) == ["..", "grandchild"]
        assert picker.path == str(tmp_path / "child")


@pytest.mark.parametrize("how", ["dotdot", "backspace"])
async def test_up_lists_the_parent_fills_the_field_and_lands_on_where_it_came_from(how: str, tmp_path: Path) -> None:
    for name in ("a", "child", "z"):
        (tmp_path / name).mkdir()

    async with _open_picker(tmp_path / "child") as (pilot, picker):
        if how == "dotdot":
            await _choose(pilot, picker, "..")
        else:
            await pilot.press("backspace")
        await _wait_listed(pilot, picker, str(tmp_path))
        assert picker.path == str(tmp_path)
        assert _highlighted(picker) == "child"


async def test_moving_the_cursor_leaves_the_field(tmp_path: Path) -> None:
    for name in ("a", "b"):
        (tmp_path / name).mkdir()

    async with _open_picker(tmp_path) as (pilot, picker):
        await pilot.press("down", "down")
        await wait_until(pilot, lambda: _highlighted(picker) == "b")
        assert picker.path == str(tmp_path)


async def test_up_from_a_volume_root_reaches_the_places_and_a_place_opens(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    other_volume = tmp_path / "other-volume"
    (other_volume / "data").mkdir(parents=True)
    root = tmp_path.anchor

    def fake_places() -> tuple[Place, ...]:
        return (Place(root, root), Place("Z:\\", str(other_volume)))

    monkeypatch.setattr(connect, "places", fake_places)

    async with _open_picker(root) as (pilot, picker):
        await pilot.press("backspace")
        await _wait_listed(pilot, picker, None)
        assert _labels(picker) == [root, f"Z:\\  {other_volume}"]
        assert _highlighted(picker) == root
        assert picker.path == root, "listing the Places writes no path"

        await pilot.press("backspace")
        await wait_for_workers(pilot, node=picker)
        assert picker._state.location is None, "nothing is above the Places"

        await _choose(pilot, picker, f"Z:\\  {other_volume}")
        await _wait_listed(pilot, picker, str(other_volume))
        assert _labels(picker) == ["..", "data"]
        assert picker.path == str(other_volume)


async def test_setting_the_path_to_a_folder_lists_it_and_keeps_the_text(tmp_path: Path) -> None:
    (tmp_path / "sub" / "inner").mkdir(parents=True)
    typed = str(tmp_path / "sub") + os.sep

    async with _open_picker(tmp_path) as (pilot, picker):
        picker.path = typed
        await _wait_listed(pilot, picker, str(tmp_path / "sub"))
        assert _labels(picker) == ["..", "inner"]
        assert _field(picker).value == typed


async def test_text_naming_no_folder_leaves_the_list(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "sub").mkdir()
    checked: list[str] = []
    real = connect.existing_directory

    def recording(raw_path: str) -> str | None:
        checked.append(raw_path)
        return real(raw_path)

    monkeypatch.setattr("synology_apm_repo.browser.screens.local_path_picker.existing_directory", recording)
    typed = str(tmp_path / "nope")

    async with _open_picker(tmp_path) as (pilot, picker):
        picker.path = typed
        await wait_until(pilot, lambda: typed in checked)
        await wait_for_workers(pilot, node=picker)
        assert picker._state.location == str(tmp_path)
        assert _labels(picker) == ["..", "sub"]


async def test_ctrl_t_shows_and_hides_hidden_folders_keeping_the_cursor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("alpha", "beta", "secret"):
        (tmp_path / name).mkdir()
    real = connect.subdirectories

    def marking(path: str) -> list[Folder]:
        return [Folder(f.name, f.name == "secret") for f in real(path)]

    monkeypatch.setattr(connect, "subdirectories", marking)

    async with _open_picker(tmp_path) as (pilot, picker):
        assert _labels(picker) == ["..", "alpha", "beta", "1 hidden folder (Ctrl+T to show)"]
        _list(picker).highlighted = 2
        await pilot.press("ctrl+t")
        await wait_until(pilot, lambda: "secret" in _labels(picker))
        assert _highlighted(picker) == "beta"
        await pilot.press("ctrl+t")
        await wait_until(pilot, lambda: "secret" not in _labels(picker))
        assert _highlighted(picker) == "beta"


async def test_typeahead_jumps_to_the_first_matching_row(tmp_path: Path) -> None:
    for name in ("alpha", "beta", "gamma"):
        (tmp_path / name).mkdir()

    async with _open_picker(tmp_path) as (pilot, picker):
        await pilot.press("b")
        await wait_until(pilot, lambda: _highlighted(picker) == "beta")
        # "bg" matches nothing, so the search starts over at "g".
        await pilot.press("g")
        await wait_until(pilot, lambda: _highlighted(picker) == "gamma")
        await pilot.press("z")
        await wait_until(pilot, lambda: _list(picker)._typeahead == "")  # type: ignore[attr-defined]
        assert _highlighted(picker) == "gamma", "an unmatched key leaves the cursor"


async def test_a_listing_finishing_after_the_list_is_gone_changes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Closing the dialog removes the list before the picker: a slow
    folder's listing can finish in between."""
    (tmp_path / "slow").mkdir()
    entered = threading.Event()
    release = threading.Event()
    real = connect.subdirectories

    def blocking(path: str) -> list[Folder]:
        entered.set()
        release.wait(timeout=10)
        return real(path)

    async with _open_picker(tmp_path) as (pilot, picker):
        monkeypatch.setattr(connect, "subdirectories", blocking)
        await _choose(pilot, picker, "slow")
        await wait_until(pilot, entered.is_set)
        await _list(picker).remove()
        release.set()
        await wait_for_workers(pilot, node=picker)
        assert picker._state.location == str(tmp_path / "slow")


async def test_no_file_system_read_runs_on_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A stat or listing of a slow network drive on the event loop freezes
    the whole UI."""
    (tmp_path / "child").mkdir()
    loop_thread = threading.get_ident()
    on_loop: list[str] = []
    calls: list[str] = []

    def recording(real: Callable[..., Any]) -> Callable[..., Any]:
        def call(path: Any, *args: Any, **kwargs: Any) -> Any:
            if str(tmp_path) in str(path):
                calls.append(str(path))
                if threading.get_ident() == loop_thread:
                    on_loop.append(str(path))
            return real(path, *args, **kwargs)

        return call

    monkeypatch.setattr(os, "scandir", recording(os.scandir))
    monkeypatch.setattr(os, "stat", recording(os.stat))

    async with _open_picker(tmp_path) as (pilot, picker):
        await _choose(pilot, picker, "child")
        await _wait_listed(pilot, picker, str(tmp_path / "child"))
        picker.path = str(tmp_path)
        await _wait_listed(pilot, picker, str(tmp_path))

    assert calls, "the recording saw no listing at all"
    assert on_loop == []
