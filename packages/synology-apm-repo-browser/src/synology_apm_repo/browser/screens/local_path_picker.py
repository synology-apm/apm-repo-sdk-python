"""``LocalPathPicker``: ``ConnectDialog``'s local tab -- one location's
folders listed above a path field. The field's text is what connects; the
list only fills it in.

Choosing a row (Enter or a click) lists its folder and writes it into the
field; moving the cursor writes nothing. ``..`` (also Backspace) goes up,
from a volume root to the Places: home, the current directory and every
drive or mounted volume. Ctrl+T shows or hides hidden folders. Typing a
path that names a folder lists it, leaving the typed text alone. The rules
live in ``core/connect/local_picker.py``; every file-system read runs off
the event loop.
"""

from __future__ import annotations

import asyncio
import time
from typing import ClassVar, Self, override

from textual import events
from textual.app import ComposeResult
from textual.binding import Binding, BindingType
from textual.containers import Vertical
from textual.content import Content
from textual.widgets import Input, OptionList
from textual.widgets.option_list import Option

from synology_apm_repo.browser.core.connect.local_picker import (
    Go,
    PickerState,
    Row,
    cursor_index,
    listed,
    opened,
    rows,
    toggled_hidden,
    up,
)
from synology_apm_repo.browser.runtime.connect import existing_directory, read_listing
from synology_apm_repo.browser.widgets.filter_debounce import Debouncer
from synology_apm_repo.browser.widgets.worker_progress import work


class _FolderList(OptionList):
    """An ``OptionList`` whose printable keys jump to the first enabled row
    starting with what was typed."""

    #: Seconds without a keystroke after which type-ahead starts over.
    _TYPEAHEAD_TIMEOUT = 1.0

    def __init__(self) -> None:
        super().__init__()
        self._typeahead = ""
        self._typeahead_at = 0.0

    def on_key(self, event: events.Key) -> None:
        if not event.is_printable or event.character is None:
            return
        event.stop()
        event.prevent_default()
        now = time.monotonic()
        if now - self._typeahead_at > self._TYPEAHEAD_TIMEOUT:
            self._typeahead = ""
        self._typeahead_at = now
        extended = self._typeahead + event.character
        if self._jump_to(extended):
            self._typeahead = extended
        elif self._jump_to(event.character):
            self._typeahead = event.character
        else:
            self._typeahead = ""

    def _jump_to(self, prefix: str) -> bool:
        needle = prefix.casefold()
        for index in range(self.option_count):
            option = self.get_option_at_index(index)
            if not option.disabled and str(option.prompt).casefold().startswith(needle):
                self.highlighted = index
                return True
        return False


class LocalPathPicker(Vertical):
    """The folder list above the path field, starting at the folder
    ``path``. Enter in the field bubbles up as its ``Input.Submitted``."""

    DEFAULT_CSS = """
    LocalPathPicker {
        height: auto;
    }

    LocalPathPicker > OptionList {
        height: 12;
        border: round $primary;
        margin-bottom: 1;
    }
    """

    BINDINGS: ClassVar[list[BindingType]] = [
        # The field claims Backspace for editing, so this fires from the list.
        Binding("backspace", "go_up", "Up", show=False),
        Binding("ctrl+t", "toggle_hidden", "Hidden folders", show=False),
    ]

    def __init__(self, path: str, *, id: str | None = None) -> None:  # noqa: A002 - Textual's own keyword
        super().__init__(id=id)
        self._state = PickerState(location=path)
        self._rows: tuple[Row, ...] = ()
        # Held, not queried: a listing can finish after the dialog removed them.
        self._list = _FolderList()
        # select_on_focus=False: a keystroke edits the mostly-right path
        # rather than replacing it.
        self._field = Input(value=path, select_on_focus=False)
        self._follow_typing = Debouncer(self, self._follow_typed_path)

    @override
    def compose(self) -> ComposeResult:
        yield self._list
        yield self._field

    def on_mount(self) -> None:
        self._open(self._state.location)

    @property
    def path(self) -> str:
        """The path field's text: what to connect to. Setting it is typing it."""
        return self._field.value

    @path.setter
    def path(self, value: str) -> None:
        self._field.value = value

    @override
    def focus(self, scroll_visible: bool = True) -> Self:
        """Focuses the folder list."""
        self._list.focus(scroll_visible)
        return self

    def action_go_up(self) -> None:
        row = up(self._state)
        if row is not None:
            self._go(row)

    def action_toggle_hidden(self) -> None:
        self._apply(toggled_hidden(self._state, cursor_on=self._cursor_target()))

    def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
        event.stop()
        row = self._rows[event.option_index]
        if isinstance(row, Go):
            self._go(row)

    def on_input_changed(self, event: Input.Changed) -> None:
        event.stop()
        self._follow_typing.trigger()

    def _go(self, row: Go) -> None:
        if row.fills_input and row.target is not None:
            with self._field.prevent(Input.Changed):
                self._field.value = row.target
                self._field.cursor_position = len(row.target)
        self._open(row.target, cursor_on=row.cursor_on)

    def _open(self, location: str | None, *, cursor_on: str | None = None) -> None:
        self._apply(opened(self._state, location, cursor_on=cursor_on))
        self._read(location)

    # busy=False: the list shows its own "reading..." row.
    @work(exclusive=True, group="local-listing", busy=False)
    async def _read(self, location: str | None) -> None:
        listing = await asyncio.to_thread(read_listing, location)
        self._apply(listed(self._state, location, listing))

    def _apply(self, state: PickerState) -> None:
        self._state = state
        self._rows = rows(state)
        self._list.set_options(
            Option(Content(row.label)) if isinstance(row, Go) else Option(Content(row.text), disabled=True)
            for row in self._rows
        )
        self._list.highlighted = cursor_index(state, self._rows)

    def _cursor_target(self) -> str | None:
        index = self._list.highlighted
        row = self._rows[index] if index is not None and index < len(self._rows) else None
        return row.target if isinstance(row, Go) else None

    def _follow_typed_path(self) -> None:
        self._follow(self._field.value)

    # busy=False: one stat; the list shows the result once it moves.
    @work(exclusive=True, group="local-follow", busy=False)
    async def _follow(self, text: str) -> None:
        directory = await asyncio.to_thread(existing_directory, text)
        if directory is not None and directory != self._state.location and self._field.value == text:
            self._open(directory)
