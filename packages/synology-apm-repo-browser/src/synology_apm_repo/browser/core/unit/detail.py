"""``detail_view``: what ``UnitScreen``'s detail pane shows -- the selected
node's header (``header_text``), a volume's mount, the body under it, and
whether the pane needs the wide layout. ``DetailPane`` turns a ``DetailView``
into widget text."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING

from synology_apm_repo.browser.core.unit.model import DetailBody, DetailError, DetailIdle
from synology_apm_repo.browser.core.unit.select import is_content_only_preview, volume_mount
from synology_apm_repo.sdk import (
    DetailValue,
    Lack,
    Link,
    Node,
    NodeRole,
    Unavailable,
    VolumeFacts,
    node_kind_label,
)
from synology_apm_repo.sdk.presentation import format_bytes, format_timestamp, safe, visible
from synology_apm_repo.sdk.presentation.wording import incomplete_text, mount_text, unavailable_text, volume_lines

if TYPE_CHECKING:
    from synology_apm_repo.browser.core.unit.model import UnitModel


@dataclasses.dataclass(frozen=True, slots=True)
class DetailView:
    """``node`` is ``None`` when there is no selection (or a root-load
    failure is being shown in ``body``). ``mount`` is a volume's ``(label, text)``
    line of where its guest mounts it, or why that is not known."""

    node: Node | None
    body: DetailBody
    verbose: bool
    mount: tuple[str, str] | None = None

    @property
    def wide(self) -> bool:
        """A List overview is a pre-rendered table that must pan
        horizontally instead of wrapping."""
        return self.node is not None and not self.node.is_leaf and self.node.role is NodeRole.LIST_OVERVIEW


def detail_view(model: UnitModel) -> DetailView:
    if model.root_error is not None:
        return DetailView(node=None, body=DetailError(model.root_error), verbose=model.verbose)
    if model.detail is None:
        return DetailView(node=None, body=DetailIdle(), verbose=model.verbose)
    node = model.detail.node
    return DetailView(node=node, body=model.detail.body, verbose=model.verbose, mount=_mount_line(model, node))


def _mount_line(model: UnitModel, node: Node) -> tuple[str, str] | None:
    """Where the guest mounts volume ``node``, or why that is not known; ``None`` for
    any other node, and before the mounts are read."""
    if model.guest is None or not isinstance(node.of, VolumeFacts):
        return None
    mount = volume_mount(model, node)
    if mount is not None:
        return ("mounted at", mount_text(mount))
    return ("mount", model.guest.note) if model.guest.note is not None else None


def header_text(node: Node, *, verbose: bool, mount: tuple[str, str] | None = None) -> str:
    """The detail pane's header for ``node``, with a volume's ``mount`` line
    (``DetailView.mount``). Backup content (name, what is incomplete, ``details``) is made
    ``visible`` and escaped for markup; ``node.ref`` is percent-encoded (never contains
    ``[]``) and left as is."""
    if is_content_only_preview(node):
        # Mail/calendar/contact/Teams-chat previews already state their own
        # identity, so a generic header would repeat it. Verbose mode still
        # gets ref/details, just without the redundant header lines.
        if not verbose:
            return ""
        return "\n".join(_verbose_lines(node))
    lines = [f"[b]{safe(visible(node.name))}[/b]", f"kind: {node_kind_label(node)}"]
    if node.size is not None:
        size_line = f"size: {format_bytes(node.size)}"
        access = node.access
        if isinstance(access, Unavailable) and access.reason is not Lack.MISSING_DATA:
            size_line += f" — {unavailable_text(access)}"
        lines.append(size_line)
    modified = node.mtime
    if modified is not None:
        # Shown outside verbose mode too, for when the file table isn't in
        # view (e.g. a goto landing on a leaf).
        lines.append(f"modified: {format_timestamp(modified)}")
    if node.incomplete is not None:
        lines.append(f"incomplete: {safe(incomplete_text(node.incomplete))}")
    lines.extend(_guest_fs_lines(node, mount))
    if verbose:
        lines.extend(_verbose_lines(node))
    return "\n".join(lines)


def _guest_fs_lines(node: Node, mount: tuple[str, str] | None) -> list[str]:
    """A symlink's target, or a guest volume's lines (``volume_lines``): its file system,
    label, then ``mount``, state, and the disk images and container it is on."""
    match node.of:
        case Link(target=target):
            return [f"target: {safe(visible(target))}"]
        case VolumeFacts() as volume:
            lines = volume_lines(volume)
            if mount is not None:
                at = sum(1 for label, _ in lines if label in ("file system", "label"))
                lines.insert(at, mount)
            return [f"{label}: {safe(visible(value))}" for label, value in lines]
        case _:
            return []


def _verbose_lines(node: Node) -> list[str]:
    """``ref``, every set ``columns`` field and every ``details`` entry, escaped like the
    rest of the header."""
    lines = [f"ref: {node.ref}"]
    columns = node.columns
    lines.extend(
        f"{field.name}: {safe(value)}"
        for field in dataclasses.fields(columns)
        if (value := getattr(columns, field.name)) is not None
    )
    lines.extend(f"{safe(key)}: {safe(_detail_text(value))}" for key, value in node.details.items())
    return lines


def _detail_text(value: DetailValue) -> str:
    """``value`` as one line: a tuple's items comma-separated, anything else its ``str``."""
    if isinstance(value, tuple):
        return ", ".join(_detail_text(item) for item in value)
    return str(value)
