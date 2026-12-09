"""Selectors over ``UnitModel``: the folder tree's ``NodeSpec``s (for
``view/reconcile.py``), the file table's columns and ``FileRow``s, and the
per-kind preview dispatch.

The folder tree shows containers only; every child, leaf or subfolder,
appears as a ``FileRow`` in its folder's file table. The whole tree, root
included, is keyed by ``NodeRef``.

**File-table columns** (``ColumnSpec``): the selected folder's
``Node.leaf_kind`` picks one column set per folder.

**Preview dispatch** (``preview_plan``/``is_content_only_preview``): a leaf's
metadata alone decides whether it has a preview (its ``content_preview``
renderer and which end of long content is read) and whether the detail
pane's generic header is shown."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from datetime import datetime

from rich.cells import cell_len
from rich.text import Text

from synology_apm_repo.browser.content_preview import (
    render_calendar_event_preview,
    render_contact_preview,
    render_html_preview,
    render_mail_preview,
    render_teams_chat_preview,
)
from synology_apm_repo.browser.core.text_filter import matches_filter
from synology_apm_repo.browser.core.unit.model import FilterState, UnitModel
from synology_apm_repo.browser.strings import (
    UNIT_PAGE_EMPTY_LABEL,
    UNIT_PAGE_LABEL,
    UNIT_PAGE_NEXT_HINT,
    UNIT_PAGE_PREVIOUS_HINT,
    UNIT_VIEW_BACKUP_LABEL,
    UNIT_VIEW_BROWSE_LABEL,
)
from synology_apm_repo.browser.view.reconcile import NodeSpec
from synology_apm_repo.sdk import (
    BackupView,
    FolderNote,
    GuestMount,
    Lack,
    Node,
    NodeRef,
    NodeRole,
    Unavailable,
    UnitKind,
    View,
    VolumeFacts,
)
from synology_apm_repo.sdk.presentation import (
    LACK_ICON,
    NOTE_ICON,
    format_bytes,
    format_timestamp,
    safe,
    visible,
)
from synology_apm_repo.sdk.presentation.wording import access_suffix, note_text, unavailable_text

#: A file-table cell: a ``str``, which ``DataTable`` parses as Rich markup,
#: or a ``Text`` for formatting ``add_column`` can't express (the
#: right-aligned Size column).
CellValue = str | Text


def node_label(node: Node) -> str:
    """This node's tree/table-row label: its name, made ``visible`` and escaped, plus the
    icon of what its content lacks (``access_suffix``), shown outside verbose mode too."""
    return f"{_bare_name(node)}{access_suffix(node.access)}"


def volume_mount(model: UnitModel, node: Node) -> GuestMount | None:
    """Where the guest systems mount volume ``node``, when read and it has a mount."""
    if model.guest is None or not isinstance(node.of, VolumeFacts):
        return None
    return model.guest.mounts.get(node.of.key)


def _tree_label(model: UnitModel, node: Node) -> str:
    """``node_label``, a volume's mount point dimmed after it: shown only, never part of
    its name or ref."""
    mount = volume_mount(model, node)
    label = node_label(node)
    return label if mount is None else f"{label}  [dim]{safe(visible(mount.at))}[/dim]"


def _is_container(node: Node) -> bool:
    """Whether ``node`` is expandable in the folder tree: a non-leaf other
    than a ``LIST_OVERVIEW`` node (its items show as one overview) or a
    ``FLAT_CATEGORY`` node (its children show as file-table rows only)."""
    return not node.is_leaf and node.role is not NodeRole.LIST_OVERVIEW and node.role is not NodeRole.FLAT_CATEGORY


def _needle_for(model: UnitModel, ref: NodeRef) -> str:
    filter_state: FilterState | None = model.filter
    if filter_state is not None and filter_state.ref == ref:
        return filter_state.text
    return ""


def error_leaf_ref(ref: NodeRef) -> NodeRef:
    """Key of the error leaf under ``ref`` after its first children fetch
    failed; no real child carries that segment."""
    return ref.child("__error__")


def _folder_node_spec(model: UnitModel, node: Node) -> NodeSpec[NodeRef]:
    is_container = _is_container(node)
    children: tuple[NodeSpec[NodeRef], ...] | None = None
    if is_container:
        level = model.loaded.get(node.ref)
        if level is not None:
            needle = _needle_for(model, node.ref)
            children = tuple(
                _folder_node_spec(model, child)
                for child in level.children
                if not child.is_leaf and matches_filter(needle, child.name)
            )
        else:
            error = model.errors.get(node.ref)
            if error is not None:
                # Exception text is arbitrary: escape it.
                error_spec = NodeSpec(
                    key=error_leaf_ref(node.ref),
                    label=f"error: {safe(error)}",
                    payload=None,
                    allow_expand=False,
                )
                children = (error_spec,)
    return NodeSpec(
        key=node.ref, label=_tree_label(model, node), payload=node, allow_expand=is_container, children=children
    )


def folder_tree_spec(model: UnitModel) -> NodeSpec[NodeRef] | None:
    """The folder tree's root ``NodeSpec``, or ``None`` before the root
    loads."""
    if model.root is None:
        return None
    return _folder_node_spec(model, model.root)


def _modified_text(node: Node) -> str:
    dt = node.mtime
    return format_timestamp(dt) if dt is not None else ""


def _attr_text(value: str | None) -> str:
    # Backup content: escape it.
    return safe(value) if value else ""


def _attr_timestamp_text(value: datetime | None) -> str:
    return format_timestamp(value) if value is not None else ""


@dataclasses.dataclass(frozen=True, slots=True)
class FixedColumnWidth:
    """A column whose values have a bounded width (a fixed format or a
    closed vocabulary)."""

    cells: int


@dataclasses.dataclass(frozen=True, slots=True)
class FlexibleColumnWidth:
    """A column with open-ended values, sharing the width the fixed
    columns leave, by ``weight``."""

    weight: int = 1

    def __post_init__(self) -> None:
        if self.weight <= 0:
            raise ValueError(f"FlexibleColumnWidth.weight must be positive, got {self.weight!r}")


#: ``None`` keeps ``DataTable``'s plain content-driven auto width.
ColumnWidth = FixedColumnWidth | FlexibleColumnWidth | None


@dataclasses.dataclass(frozen=True, slots=True)
class ColumnSpec:
    """One folder's file-table column headers and per-child cell values."""

    headers: tuple[str, ...]
    cells: Callable[[Node], tuple[CellValue, ...]]
    #: Leaf-only columns (Mail, Contact, Calendar Event): ``file_table_rows``
    #: drops the folder's non-leaf children.
    leaves_only: bool = False
    #: Width policy per header; empty means ``None`` for each.
    widths: tuple[ColumnWidth, ...] = ()

    def __post_init__(self) -> None:
        if not self.widths:
            object.__setattr__(self, "widths", (None,) * len(self.headers))
        elif len(self.widths) != len(self.headers):
            raise ValueError(f"ColumnSpec.widths must match headers 1:1 ({self.widths!r} vs {self.headers!r})")


def _bare_name(node: Node) -> str:
    """``node_label()`` without the glyph of what its content lacks, which
    ``_DEFAULT_COLUMN_SPEC`` shows in its own column."""
    return safe(visible(node.name))


def _lack_icon(node: Node) -> str:
    access = node.access
    return (
        LACK_ICON.get(access.reason, "") if isinstance(access, Unavailable) and isinstance(access.reason, Lack) else ""
    )


def _default_cells(node: Node) -> tuple[CellValue, ...]:
    size_text = format_bytes(node.size) if node.size is not None else ""
    return (
        _bare_name(node),
        _lack_icon(node),
        Text(size_text, justify="right"),
        _modified_text(node),
    )


#: ``format_bytes``'s longest rendering is ``"1024.0 MiB"`` (a value just
#: under a unit boundary rounds up), the same width as ``" 999.9 MiB"``.
#: ``format_timestamp``'s ``strftime`` pattern is always exactly 19
#: characters.
_SIZE_COLUMN_WIDTH = len(" 999.9 MiB")
_TIMESTAMP_COLUMN_WIDTH = len(" 2024-05-30 12:06:31")

#: The widest glyph of what a file's content lacks.
_FILE_STATE_COLUMN_WIDTH = max(cell_len(icon) for icon in LACK_ICON.values())

#: Every recurrence label is shorter than the header.
_RECURRENCE_COLUMN_WIDTH = cell_len("Recurrence")

#: A display cap, not a worst case: a longer name clips, leaving Email the
#: flexible width.
_CONTACT_FULL_NAME_COLUMN_WIDTH = 30

#: Every disk/device kind, Drive/OneDrive and Document Library items, and
#: the fallback for any other kind. The untitled second column holds the
#: glyph of what a file's content lacks, so it lines up; only guest file systems
#: produce one, so the other specs keep it inline.
_DEFAULT_COLUMN_SPEC = ColumnSpec(
    headers=("Name", "", "Size", "Modified"),
    cells=_default_cells,
    widths=(
        FlexibleColumnWidth(),
        FixedColumnWidth(_FILE_STATE_COLUMN_WIDTH),
        FixedColumnWidth(_SIZE_COLUMN_WIDTH),
        FixedColumnWidth(_TIMESTAMP_COLUMN_WIDTH),
    ),
)

#: "Name, Created", for the containers ``_COLUMN_SPECS`` maps to it.
_NAME_CREATED_COLUMN_SPEC = ColumnSpec(
    headers=("Name", "Created"),
    cells=lambda node: (node_label(node), _modified_text(node)),
    widths=(FlexibleColumnWidth(), FixedColumnWidth(_TIMESTAMP_COLUMN_WIDTH)),
)

_COLUMN_SPECS: dict[UnitKind, ColumnSpec] = {
    UnitKind.MAIL: ColumnSpec(
        headers=("Sender", "Subject", "Date"),
        cells=lambda node: (_attr_text(node.columns.sender), node_label(node), _modified_text(node)),
        leaves_only=True,
        # Sender:Subject 1:3 -- a sender is typically a short name/email,
        # a subject often much longer.
        widths=(FlexibleColumnWidth(1), FlexibleColumnWidth(3), FixedColumnWidth(_TIMESTAMP_COLUMN_WIDTH)),
    ),
    UnitKind.CONTACT: ColumnSpec(
        headers=("Full Name", "Email"),
        cells=lambda node: (node_label(node), _attr_text(node.columns.email)),
        leaves_only=True,
        widths=(FixedColumnWidth(_CONTACT_FULL_NAME_COLUMN_WIDTH), FlexibleColumnWidth()),
    ),
    UnitKind.CALENDAR_EVENT: ColumnSpec(
        headers=("Title", "Start Time", "End Time", "Recurrence"),
        cells=lambda node: (
            node_label(node),
            _attr_timestamp_text(node.columns.event_start),
            _attr_timestamp_text(node.columns.event_end),
            _attr_text(node.columns.recurrence),
        ),
        leaves_only=True,
        widths=(
            FlexibleColumnWidth(),
            FixedColumnWidth(_TIMESTAMP_COLUMN_WIDTH),
            FixedColumnWidth(_TIMESTAMP_COLUMN_WIDTH),
            FixedColumnWidth(_RECURRENCE_COLUMN_WIDTH),
        ),
    ),
    # Containers with a creation time but no size: SharePoint's "List" and
    # Calendar's My/Other Calendars categories (CATEGORY_GROUP), and
    # Teams/Chat's containers.
    UnitKind.CATEGORY_GROUP: _NAME_CREATED_COLUMN_SPEC,
    UnitKind.TEAMS_CHAT_MESSAGE: _NAME_CREATED_COLUMN_SPEC,
}


def _column_spec_for(node: Node | None) -> ColumnSpec:
    kind = node.leaf_kind if node is not None else None
    if kind is None:
        return _DEFAULT_COLUMN_SPEC
    return _COLUMN_SPECS.get(kind, _DEFAULT_COLUMN_SPEC)


def column_headers_for(model: UnitModel, ref: NodeRef | None) -> tuple[str, ...]:
    """The file-table column headers for the folder ``ref`` names."""
    node = find_node_in_model(model, ref) if ref is not None else None
    return _column_spec_for(node).headers


def column_widths_for(model: UnitModel, ref: NodeRef | None) -> tuple[ColumnWidth, ...]:
    """The width policy for each of ``column_headers_for``'s headers."""
    node = find_node_in_model(model, ref) if ref is not None else None
    return _column_spec_for(node).widths


@dataclasses.dataclass(frozen=True, slots=True)
class FileRow:
    """One file-table row; ``node`` is ``None`` for the error row and a folder's note
    rows. ``cells`` match ``column_headers_for``."""

    node: Node | None
    cells: tuple[CellValue, ...]


def _error_row(message: str, num_columns: int) -> FileRow:
    """The error row: the message in the first of ``num_columns`` cells."""
    cells: tuple[CellValue, ...] = (f"error: {safe(message)}", *([""] * max(num_columns - 1, 0)))
    return FileRow(node=None, cells=cells)


def note_row(note: FolderNote, num_columns: int) -> FileRow:
    """A folder's note (``Page.notes``) as a row after its children: the icon and the
    note's text in the first of ``num_columns`` cells."""
    cells: tuple[CellValue, ...] = (
        f"[yellow]{NOTE_ICON} {safe(note_text(note))}[/yellow]",
        *([""] * max(num_columns - 1, 0)),
    )
    return FileRow(node=None, cells=cells)


def file_table_rows(model: UnitModel, ref: NodeRef | None) -> tuple[FileRow, ...]:
    """The file table's rows for ``ref``'s children, files and subfolders
    (files only under a ``leaves_only`` spec), then the folder's notes. Empty for a
    ``LIST_OVERVIEW`` node, whose items show in the detail pane."""
    if ref is None:
        return ()
    node = find_node_in_model(model, ref)
    if node is not None and (node.role is NodeRole.LIST_OVERVIEW):
        return ()
    spec = _column_spec_for(node)
    level = model.loaded.get(ref)
    if level is None:
        error = model.errors.get(ref)
        if error is not None:
            return (_error_row(error, len(spec.headers)),)
        return ()
    needle = _needle_for(model, ref)
    rows: list[FileRow] = []
    for child in level.children:
        if spec.leaves_only and not child.is_leaf:
            continue
        if not matches_filter(needle, child.name):
            continue
        rows.append(FileRow(node=child, cells=spec.cells(child)))
    rows.extend(note_row(note, len(spec.headers)) for note in level.notes)
    return tuple(rows)


def page_label(model: UnitModel, ref: NodeRef | None) -> str:
    """Which page of ``ref``'s children the file table shows, and which way it
    turns; empty when they all fit on the one shown."""
    page = model.loaded.get(ref) if ref is not None else None
    if page is None or page.whole:
        return ""
    hints = ", ".join(
        hint
        for hint, offset in ((UNIT_PAGE_PREVIOUS_HINT, page.previous_offset), (UNIT_PAGE_NEXT_HINT, page.next_offset))
        if offset is not None
    )
    first = page.offset + 1
    if not page.children:
        # The listing shrank since the page before this one was read.
        return UNIT_PAGE_EMPTY_LABEL.format(first=first, hints=hints)
    return UNIT_PAGE_LABEL.format(first=first, last=page.offset + len(page.children), hints=hints)


#: ``preview_plan``'s per-kind renderers.
_PREVIEW_RENDERERS: dict[UnitKind, Callable[[bytes], str | None]] = {
    UnitKind.MAIL: render_mail_preview,
    UnitKind.CALENDAR_EVENT: render_calendar_event_preview,
    UnitKind.CONTACT: render_contact_preview,
    UnitKind.TEAMS_CHAT_MESSAGE: render_teams_chat_preview,
}

#: Kinds whose preview already states what the generic header would.
_CONTENT_ONLY_KINDS = frozenset(_PREVIEW_RENDERERS)


def is_content_only_preview(node: Node) -> bool:
    """Whether the detail pane drops its generic header for ``node``,
    whose preview already states the same."""
    return node.kind in _CONTENT_ONLY_KINDS


#: Kinds whose content may be an HTML document (a SharePoint page), sniffed from its bytes.
_HTML_KINDS = frozenset({UnitKind.SITE_ITEM})

#: File names whose content is an HTML document, sniffed from its bytes.
_HTML_NAME_SUFFIXES = (".htm", ".html", ".xhtml", ".mht", ".mhtml", ".aspx")


@dataclasses.dataclass(frozen=True, slots=True)
class PreviewPlan:
    """How a leaf's detail preview is read and rendered.

    Attributes:
        render: The ``content_preview`` renderer for its content bytes.
        from_end: Read the content's end rather than its start when it exceeds the
            read cap: a Teams/Chat transcript, whose newest messages come last.
    """

    render: Callable[[bytes], str | None]
    from_end: bool = False


def unavailable_warning(node: Node) -> str | None:
    """The plain-text warning shown instead of opening or exporting ``node`` when its
    content is not in the backup (``Unavailable``), else ``None``."""
    if isinstance(access := node.access, Unavailable):
        return f"{visible(node.name)}: {unavailable_text(access)}"
    return None


def preview_plan(node: Node) -> PreviewPlan | None:
    """How ``node``'s detail preview is read, or ``None`` when it has none: decided
    from its metadata alone, so a leaf with nothing to preview reads nothing. ``None``
    for a container, a leaf whose content cannot be read (``access``), and a
    leaf no renderer applies to."""
    if not node.is_leaf or isinstance(node.access, Unavailable):
        return None
    kind = node.kind
    if kind is not None and (render := _PREVIEW_RENDERERS.get(kind)) is not None:
        return PreviewPlan(render, from_end=kind is UnitKind.TEAMS_CHAT_MESSAGE)
    if kind in _HTML_KINDS or (node.file_name or node.name).casefold().endswith(_HTML_NAME_SUFFIXES):
        return PreviewPlan(render_html_preview)
    return None


def find_node_in_model(model: UnitModel, ref: NodeRef) -> Node | None:
    """``ref``'s ``Node`` among the loaded nodes, by ``model.node_index``
    (it runs in subscriptions on every dispatch)."""
    if model.root is not None and model.root.ref == ref:
        return model.root
    return model.node_index.get(ref)


def view_label(view: View) -> str:
    """What a version of disks shows in ``view``, for the breadcrumb and toasts."""
    return UNIT_VIEW_BACKUP_LABEL if isinstance(view, BackupView) else UNIT_VIEW_BROWSE_LABEL
