"""Unit tests for ``browser.core.connect.local_picker``."""

from __future__ import annotations

import os

from synology_apm_repo.browser.core.connect.local_picker import (
    Folders,
    Go,
    Note,
    PickerState,
    Places,
    cursor_index,
    listed,
    opened,
    rows,
    toggled_hidden,
    up,
)
from synology_apm_repo.browser.core.connect.local_places import Folder, Place

#: A volume root on this platform, whose ``..`` leads to the Places.
ROOT = os.path.abspath(os.sep)
WORK = os.path.join(ROOT, "work")


def _at(location: str | None, listing: Folders | Places | None, **kwargs: object) -> PickerState:
    return PickerState(location=location, listing=listing, **kwargs)  # type: ignore[arg-type]


def test_a_folder_lists_up_then_its_subfolders() -> None:
    state = _at(WORK, Folders((Folder("a", False), Folder("b", False))))

    assert rows(state) == (
        Go("..", ROOT, fills_input=True, cursor_on=WORK),
        Go("a", os.path.join(WORK, "a"), fills_input=True),
        Go("b", os.path.join(WORK, "b"), fills_input=True),
    )


def test_up_from_a_volume_root_goes_to_the_places_without_touching_the_field() -> None:
    assert up(_at(ROOT, None)) == Go("..", None, fills_input=False, cursor_on=ROOT)


def test_the_places_have_no_up_and_every_place_fills_the_field() -> None:
    state = _at(None, Places((Place("Home", WORK), Place(ROOT, ROOT))))

    assert up(state) is None
    assert rows(state) == (
        Go(f"Home  {WORK}", WORK, fills_input=True),
        Go(ROOT, ROOT, fills_input=True),
    )


def test_a_folder_being_read_shows_up_and_a_note() -> None:
    assert rows(_at(WORK, None)) == (Go("..", ROOT, fills_input=True, cursor_on=WORK), Note("reading..."))


def test_an_unreadable_folder_still_offers_up() -> None:
    assert rows(_at(WORK, Folders(error="Permission denied"))) == (
        Go("..", ROOT, fills_input=True, cursor_on=WORK),
        Note("cannot read: Permission denied"),
    )


def test_hidden_folders_are_counted_until_shown() -> None:
    listing = Folders((Folder("a", False), Folder(".x", True), Folder(".y", True)))

    hiding = rows(_at(WORK, listing))
    showing = rows(_at(WORK, listing, show_hidden=True))

    assert [r.label if isinstance(r, Go) else r.text for r in hiding] == [
        "..",
        "a",
        "2 hidden folders (Ctrl+T to show)",
    ]
    assert [r.label if isinstance(r, Go) else r.text for r in showing] == [
        "..",
        "a",
        ".x",
        ".y",
        "2 hidden folders shown (Ctrl+T to hide)",
    ]


def test_the_cursors_hidden_folder_stays_listed() -> None:
    state = _at(WORK, Folders((Folder("a", False), Folder(".x", True))), cursor_on=os.path.join(WORK, ".x"))

    shown = rows(state)

    assert [r.label for r in shown if isinstance(r, Go)] == ["..", "a", ".x"]
    assert cursor_index(state, shown) == 2


def test_the_cursor_lands_on_its_target_else_on_the_first_row() -> None:
    listing = Folders((Folder("a", False), Folder("b", False)))
    on_b = _at(WORK, listing, cursor_on=os.path.join(WORK, "b"))
    elsewhere = _at(WORK, listing, cursor_on=os.path.join(WORK, "gone"))

    assert cursor_index(on_b, rows(on_b)) == 2
    assert cursor_index(elsewhere, rows(elsewhere)) == 0


def test_opening_forgets_the_listing_and_keeps_show_hidden() -> None:
    state = opened(_at(WORK, Folders(), show_hidden=True), ROOT, cursor_on=WORK)

    assert state == PickerState(location=ROOT, listing=None, show_hidden=True, cursor_on=WORK)


def test_a_listing_for_another_location_is_dropped() -> None:
    state = opened(_at(WORK, None), ROOT)

    assert listed(state, WORK, Folders((Folder("late", False),))) is state
    assert listed(state, ROOT, Folders()).listing == Folders()


def test_toggling_hidden_keeps_the_cursors_target() -> None:
    state = toggled_hidden(_at(WORK, Folders()), cursor_on=os.path.join(WORK, "a"))

    assert state.show_hidden
    assert state.cursor_on == os.path.join(WORK, "a")
    assert not toggled_hidden(state, cursor_on=None).show_hidden
