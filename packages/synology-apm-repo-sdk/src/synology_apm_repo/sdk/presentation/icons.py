"""Short glyphs a caller renders inline next to a name."""

from __future__ import annotations

#: Keyed by ``Lack.value``, not the enum, so this leaf module imports nothing from the
#: SDK; ``wording.access_suffix`` reads it.
#:
#: ``cloud_only`` is bare U+2601 without the VS16 emoji selector, so its
#: width is one cell (``Neutral``, as ``rich.cells.cell_len`` measures it)
#: rather than up to the terminal's emoji-presentation choice.
LACK_ICON: dict[str, str] = {
    "encrypted": "🔒",
    "cloud_only": "☁",
}


#: Shown before a folder's note (``Page.notes``) in every view, since it is
#: backup-completeness information, not an internal identifier. Bare U+26A0 without
#: VS16, for the same reason as ``LACK_ICON``'s ``cloud_only``.
NOTE_ICON = "⚠"
