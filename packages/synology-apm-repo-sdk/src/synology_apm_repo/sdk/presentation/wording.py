"""The English every frontend shows for what the SDK states as variants: why a node
cannot be read (``unavailable_text``), what a folder leaves out (``note_text``), what
real content is missing (``incomplete_text``), a guest volume's facts
(``volume_lines``) and where its guest mounts it (``mount_text``, ``guest_unknown_text``),
what a ref names in its version's other view
(``other_view_message``) and what a folder holds (``disk_usage_text``). The SDK itself
states codes, never sentences; its errors take their wording from here too.

Every text is plain: a frontend escapes it for its own output (``markup.safe``) and shows
names in it as it shows any name (``format.visible``). Unlike the rest of
``presentation``, this module reads the Unit layer's types, so it ranks with that layer.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_never

from ..dedup.export_sink import MetadataFacet
from ..units.base import (
    Access,
    ChatNaming,
    DiskProblem,
    DiskUnreadable,
    FolderNote,
    GuestMount,
    Incomplete,
    IndexUnreadable,
    Lack,
    MissingFragments,
    MissingObjects,
    MountBy,
    NoFileSystems,
    RawChatId,
    Readability,
    Unavailable,
    Unreadable,
    VolumeFacts,
    VolumeReadable,
)
from ..units.other_view import BackupItemMatch, DiskImageMatch, OtherViewMatch, VolumePathMatch
from .format import format_bytes, pluralize, quote
from .icons import LACK_ICON

if TYPE_CHECKING:
    from ..units.tree_query import DiskUsage, UnreadableFolder

_UNREADABLE = {
    Unreadable.MEMBERS_MISSING: "a disk it spans is not in this version",
    Unreadable.ENCRYPTED: "it is encrypted (BitLocker, LUKS, FileVault) and is not decrypted",
    Unreadable.UNSUPPORTED: "its format is not read here",
    Unreadable.DAMAGED: "its structures are damaged",
    Unreadable.DATA_MISSING: "data it needs is not in this repository copy",
}

_DISK_PROBLEM = {
    DiskProblem.DAMAGED: "its stored structures are damaged",
    DiskProblem.DATA_MISSING: "data it needs is not in this repository copy",
    DiskProblem.UNSUPPORTED: "it is stored in a form not read here (a changed-block chain)",
    DiskProblem.MEMBERS_MISSING: "a disk its container spans is not in this version",
}

_LACK = {
    Lack.MISSING_DATA: "the backup refers to data it could not find",
    Lack.NO_CONTENT: "it has no content",
    Lack.CLOUD_ONLY: "a cloud file not downloaded when it was backed up; its content is not in this backup",
    Lack.ENCRYPTED: "encrypted by the guest system; its content cannot be read",
}

_CHAT_NAMING = {
    ChatNaming.NO_NAMES: "this backup has no chat names for this version — showing raw chat ids",
    ChatNaming.NO_TOPIC: (
        "this chat has no topic set in the backup and no other real member to name it — showing raw chat id"
    ),
}

#: Why the volumes list nothing, when the disks hold no file system.
_NO_FILE_SYSTEMS = (
    "no file system was found on this version's disks; each disk image is still in the "
    "version's backup items as a whole"
)

_INDEX_UNREADABLE = (
    "this version's index of backed-up objects could not be read, so none of its objects can be "
    "listed — the repository copy may be incomplete or damaged"
)

_DEGRADED = "degraded (a member disk is missing; no redundancy left)"


def unreadable_text(why: Unreadable) -> str:
    """Why a guest volume cannot be read, as a clause to follow its name."""
    return _UNREADABLE[why]


def disk_problem_text(problem: DiskProblem) -> str:
    """Why a disk image's content cannot be read, as a clause to follow its name."""
    return _DISK_PROBLEM[problem]


def unavailable_text(access: Unavailable) -> str:
    """Why a node's content cannot be read (``Node.access``), as a clause to follow its
    name."""
    match access.reason:
        case Lack() as lack:
            return _LACK[lack]
        case Unreadable() as why:
            return f"its file system cannot be read: {_UNREADABLE[why]}"
        case other:
            assert_never(other)


def incomplete_text(incomplete: Incomplete) -> str:
    """What is missing from partly resolved content (``Node.incomplete``)."""
    match incomplete:
        case MissingFragments(missing=missing, total=total):
            return f"{missing} of {total} parts of this disk are missing from the backup; they read as zeros"
        case RawChatId(why=why):
            return _CHAT_NAMING[why]
        case other:
            assert_never(other)


def note_text(note: FolderNote) -> str:
    """What a folder's listing leaves out, and why (``Page.notes``)."""
    match note:
        case DiskUnreadable(disk=disk, problem=problem):
            return f"{disk.name}: its volumes cannot be listed: {_DISK_PROBLEM[problem]}"
        case NoFileSystems():
            return _NO_FILE_SYSTEMS
        case MissingObjects(count=count):
            return (
                f"{count} registered {pluralize(count, 'object')} of this version "
                f"{pluralize(count, 'is', 'are')} not in the current data and not listed"
            )
        case IndexUnreadable():
            return _INDEX_UNREADABLE
        case other:
            assert_never(other)


def volume_state_text(facts: VolumeFacts) -> str | None:
    """How a guest volume reads, when that is worth saying: why it cannot be read, or that
    it reads degraded; ``None`` when it reads in full."""
    match facts.state:
        case VolumeReadable(readability=readability):
            return _DEGRADED if readability is Readability.DEGRADED else None
        case Unreadable() as why:
            return f"cannot be read: {_UNREADABLE[why]}"
        case other:
            assert_never(other)


def volume_lines(facts: VolumeFacts) -> list[tuple[str, str]]:
    """A guest volume's facts as ``(label, value)`` lines, those that apply, in the order
    a frontend shows them: its file system, label, state, disk images and container."""
    lines = [
        (label, value)
        for label, value in (
            ("file system", facts.fs),
            ("label", facts.label),
            ("state", volume_state_text(facts)),
            ("on", ", ".join(disk.name for disk in facts.disks) or None),
        )
        if value is not None
    ]
    if (container := facts.container) is not None:
        lines.append(("in", f"{container.name} ({container.kind})"))
    return lines


def mount_text(mount: GuestMount) -> str:
    """Where a guest mounts a volume (``GuestInfo.mounts``): the place, and that no system
    claims it when none does."""
    match mount.by:
        case MountBy.SYSTEM:
            return mount.at
        case MountBy.UNCLAIMED:
            return f"{mount.at} (no system claims it)"
        case other:
            assert_never(other)


def guest_unknown_text(why: Unreadable) -> str:
    """Why no mount point is shown: the guest system is not known (``GuestInfo.unknown``)."""
    return f"the guest system is not known ({_UNREADABLE[why]}); no mount point is shown"


def access_suffix(access: Access) -> str:
    """What a listing line shows after a name for its ``access``: a leading space and the
    icon of what a leaf's content lacks (``LACK_ICON``), or ``""``. An unreadable volume
    has none: its line says why."""
    if isinstance(access, Unavailable) and isinstance(access.reason, Lack) and (icon := LACK_ICON.get(access.reason)):
        return f" {icon}"
    return ""


def other_view_message(match: OtherViewMatch) -> str:
    """What a ref that names nothing in its own view names in its version's other view
    (``Elsewhere``), its refs quoted."""
    match match:
        case DiskImageMatch(image=image, volumes=volumes):
            if not volumes:
                return f"{quote(str(image))} is a disk image, a backup item: it holds no volume to browse"
            listed = ", ".join(quote(str(v)) for v in volumes)
            return f"{quote(str(image))} is a disk image, a backup item: its volumes are {listed}"
        case BackupItemMatch(item=item):
            return f"{quote(str(item))} is a backup item, not a place in the version's volumes"
        case VolumePathMatch(place=place):
            return f"{quote(str(place))} names a place in the version's volumes, not a backup item"
        case other:
            assert_never(other)


_FACET = {
    MetadataFacet.TIMES: "times",
    MetadataFacet.MODE: "permissions",
    MetadataFacet.OWNER: "owner",
    MetadataFacet.XATTRS: "extended attributes",
    MetadataFacet.ACL: "ACL",
    MetadataFacet.STREAMS: "named streams",
}


def skipped_metadata_text(facet: MetadataFacet | None, stream: str | None, reason: str) -> str:
    """What part of an exported item's metadata was not written, and why
    (``UnitProvider.restore_metadata``): ``facet`` ``None`` for all of it."""
    if stream is not None:
        what = f"its stream {quote(stream)}"
    elif facet is None:
        what = "its metadata"
    else:
        what = f"its {_FACET[facet]}"
    return f"{what} not written: {reason}"


def disk_usage_text(usage: DiskUsage) -> str:
    """What a folder holds (``du``), in one line: its files' sizes, how many files and
    folders, the bytes their data takes, and how many folders could not be read."""
    files = f"{usage.files} {pluralize(usage.files, 'file')}"
    dirs = f"{usage.dirs} {pluralize(usage.dirs, 'folder')}"
    text = f"{format_bytes(usage.bytes)} in {files} and {dirs}, {format_bytes(usage.allocated)} of it data"
    if unread := len(usage.unreadable):
        text += f" ({unread} {pluralize(unread, 'folder')} could not be read)"
    return text


def unreadable_folder_text(folder: UnreadableFolder) -> str:
    """A folder ``find``/``du`` could not list, in one line: where (``.`` for the folder
    searched) and why."""
    return f"{folder.path or '.'}: cannot be read: {folder.error.safe_message}"
