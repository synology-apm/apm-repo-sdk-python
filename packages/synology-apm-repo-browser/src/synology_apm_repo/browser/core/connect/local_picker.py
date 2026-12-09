"""``LocalPathPicker``'s state, its transitions and the rows it shows. Pure:
the widget runs the listings (``runtime/connect.py``) and draws ``rows()``.

The picker lists one location at a time: a folder, or the Places
(``location`` ``None``) above every volume root. Every row but a ``Note``
is a ``Go``, ``..`` included, so choosing a row is one operation.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, replace

from synology_apm_repo.browser.core.connect.local_places import Folder, Place, parent_of
from synology_apm_repo.browser.strings import (
    CONNECT_LOCAL_CANNOT_READ,
    CONNECT_LOCAL_HIDDEN,
    CONNECT_LOCAL_HIDDEN_SHOWN,
    CONNECT_LOCAL_LOADING,
    CONNECT_LOCAL_UP,
)
from synology_apm_repo.sdk.presentation import pluralize


@dataclass(frozen=True, slots=True)
class Folders:
    """A folder's subfolders, or why it could not be read."""

    folders: tuple[Folder, ...] = ()
    error: str | None = None


@dataclass(frozen=True, slots=True)
class Places:
    """The Places: home, the current directory and every volume root."""

    places: tuple[Place, ...]


type Listing = Folders | Places


@dataclass(frozen=True, slots=True)
class PickerState:
    """``location``: the folder listed, ``None`` for the Places.
    ``listing``: what reading it found, ``None`` while it is read.
    ``cursor_on``: the target the cursor lands on; listed even if hidden."""

    location: str | None
    listing: Listing | None = None
    show_hidden: bool = False
    cursor_on: str | None = None


@dataclass(frozen=True, slots=True)
class Go:
    """A row that lists ``target`` (``None``: the Places), writing it into
    the path field when ``fills_input``, with the cursor on ``cursor_on``."""

    label: str
    target: str | None
    fills_input: bool
    cursor_on: str | None = None


@dataclass(frozen=True, slots=True)
class Note:
    """A row that only informs."""

    text: str


type Row = Go | Note


def opened(state: PickerState, location: str | None, *, cursor_on: str | None = None) -> PickerState:
    """``state`` listing ``location``, not yet read."""
    return replace(state, location=location, listing=None, cursor_on=cursor_on)


def listed(state: PickerState, location: str | None, listing: Listing) -> PickerState:
    """``state`` with ``location``'s listing; unchanged when it lists
    another location by now."""
    return replace(state, listing=listing) if state.location == location else state


def toggled_hidden(state: PickerState, *, cursor_on: str | None) -> PickerState:
    """``state`` showing hidden folders if it hid them, and the reverse."""
    return replace(state, show_hidden=not state.show_hidden, cursor_on=cursor_on)


def up(state: PickerState) -> Go | None:
    """The ``..`` row: to the parent folder, or to the Places from a volume
    root; ``None`` at the Places."""
    if state.location is None:
        return None
    parent = parent_of(state.location)
    return Go(CONNECT_LOCAL_UP, parent, fills_input=parent is not None, cursor_on=state.location)


def rows(state: PickerState) -> tuple[Row, ...]:
    """``..`` first, then the listing, then notes (reading, a read error,
    hidden folders)."""
    out: list[Row] = []
    parent_row = up(state)
    if parent_row is not None:
        out.append(parent_row)
    listing = state.listing
    if listing is None:
        out.append(Note(CONNECT_LOCAL_LOADING))
    elif isinstance(listing, Places):
        out.extend(Go(_place_label(place), place.path, fills_input=True) for place in listing.places)
    else:
        out.extend(_folder_rows(state, listing))
    return tuple(out)


def cursor_index(state: PickerState, shown: tuple[Row, ...]) -> int:
    """Where the cursor goes among ``shown``: on ``state.cursor_on``, else
    on the first row."""
    for index, row in enumerate(shown):
        if isinstance(row, Go) and row.target is not None and row.target == state.cursor_on:
            return index
    return 0


def _folder_rows(state: PickerState, listing: Folders) -> list[Row]:
    assert state.location is not None
    out: list[Row] = []
    hidden = 0
    for folder in listing.folders:
        target = os.path.join(state.location, folder.name)
        if folder.hidden:
            hidden += 1
            if not state.show_hidden and target != state.cursor_on:
                continue
        out.append(Go(folder.name, target, fills_input=True))
    if listing.error is not None:
        out.append(Note(CONNECT_LOCAL_CANNOT_READ.format(reason=listing.error)))
    if hidden:
        text = CONNECT_LOCAL_HIDDEN_SHOWN if state.show_hidden else CONNECT_LOCAL_HIDDEN
        out.append(Note(text.format(count=hidden, folders=pluralize(hidden, "folder"))))
    return out


def _place_label(place: Place) -> str:
    return place.path if place.label == place.path else f"{place.label}  {place.path}"
