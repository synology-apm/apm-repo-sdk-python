"""Shared restorable-unit vocabulary: the ``Node``/``Page``/``RestorableUnit``/
``ContentSource`` types every workload provider (``unit_provider.UnitProvider``) hands
out, so the CLI/TUI never need to know which workload they're looking at.
"""

from __future__ import annotations

import dataclasses
import enum
from collections.abc import AsyncIterator, Buffer, Mapping
from datetime import datetime
from typing import Any, Protocol, Self, runtime_checkable

from ..dedup.dedup_file import DEFAULT_STREAM_BLOCK
from ..dedup.dedup_file import RandomAccessContent as RandomAccessContent
from ..dedup.export_scheduler import ExportContext
from ..dedup.export_sink import ExportWriter, MetadataFacet
from ..dedup.extent import ExportResult
from ..errors import ApmRepoError
from .node_ref import NodeRef


class UnitKind(enum.Enum):
    """Which restorable-unit kind a ``Node``/``RestorableUnit`` is —
    drives the CLI/TUI's default icon/preview routing."""

    DISK_IMAGE = "disk_image"
    #: A file, either a backup's own (a VM's configuration file) or one inside a guest volume.
    FILE = "file"
    #: A symbolic link (or a Windows junction) inside a guest volume, listed but never read.
    SYMLINK = "symlink"
    #: Any other node inside a guest volume (a device, a FIFO, a socket, another reparse
    #: point), listed but never read.
    SPECIAL = "special"
    MAIL = "mail"
    CONTACT = "contact"
    CALENDAR_EVENT = "calendar_event"
    DRIVE_ITEM = "drive_item"
    SITE_ITEM = "site_item"
    RAW_OBJECT = "raw_object"
    #: A Teams channel or Chat conversation's rendered transcript page —
    #: both a leaf's own kind and every ``TeamsChatProvider`` container's
    #: ``leaf_kind`` (root, each channel category).
    TEAMS_CHAT_MESSAGE = "teams_chat_message"
    #: A container whose children are always further containers, never a
    #: leaf — a SharePoint site's "List" category and a Calendar's
    #: "My"/"Other Calendars" category.
    CATEGORY_GROUP = "category_group"


class Unreadable(enum.StrEnum):
    """Why a guest volume cannot be read, or why the guest of a version's disks is not
    known (``GuestInfo.unknown``)."""

    MEMBERS_MISSING = "members_missing"
    """The container it is on lacks member disks this version does not have."""
    ENCRYPTED = "encrypted"
    """Its file system is encrypted (BitLocker, LUKS, FileVault)."""
    UNSUPPORTED = "unsupported"
    """Its format, or a feature of its file system, is not read here."""
    DAMAGED = "damaged"
    """Its structures are damaged."""
    DATA_MISSING = "data_missing"
    """Bytes it needs are not in this repository copy."""


class DiskProblem(enum.StrEnum):
    """Why a disk image's content cannot be read at all."""

    DAMAGED = "damaged"
    """Its stored structures are damaged."""
    DATA_MISSING = "data_missing"
    """Data it needs is not in this repository copy."""
    UNSUPPORTED = "unsupported"
    """It is stored in a form not read here (a changed-block chain)."""
    MEMBERS_MISSING = "members_missing"
    """It is a logical volume whose container lacks member disks this version does not
    have."""


class Lack(enum.StrEnum):
    """Why a leaf has no content to read, known from its metadata alone."""

    MISSING_DATA = "missing_data"
    """Data the backup refers to but could not find."""
    NO_CONTENT = "no_content"
    """A link, a device, or an item stored without its data, which has no content."""
    CLOUD_ONLY = "cloud_only"
    """A cloud-sync file not fully downloaded on the guest when it was backed up."""
    ENCRYPTED = "encrypted"
    """A file the guest encrypted (EFS, fscrypt); it is not decrypted."""


@dataclasses.dataclass(frozen=True, slots=True)
class Readable:
    """A node whose content (a leaf's) or children (a folder's) can be read."""


@dataclasses.dataclass(frozen=True, slots=True)
class Unavailable:
    """A leaf whose content cannot be read, and why: a ``Lack``, or for a guest volume
    why it cannot be read (``Unreadable``).

    Attributes:
        reason: Why.
    """

    reason: Lack | Unreadable


type Access = Readable | Unavailable
"""Whether a node can be read (``Node.access``)."""

#: The one ``Readable`` every readable node shares.
READABLE = Readable()


@dataclasses.dataclass(frozen=True, slots=True)
class MissingFragments:
    """A disk assembled from fragments, some of which are missing from the backup; they
    read as zeros.

    Attributes:
        missing: How many are missing.
        total: How many the disk has.
    """

    missing: int
    total: int


class ChatNaming(enum.StrEnum):
    """Why a Teams chat is listed by its raw id."""

    NO_NAMES = "no_names"
    """The version holds no chat names at all."""
    NO_TOPIC = "no_topic"
    """The chat has no topic and no other real member to name it by."""


@dataclasses.dataclass(frozen=True, slots=True)
class RawChatId:
    """A Teams chat listed by its raw id: its content is whole, its name is not.

    Attributes:
        why: Why it has no better name.
    """

    why: ChatNaming


type Incomplete = MissingFragments | RawChatId
"""What is missing from real content that could only be partly resolved (``Node.incomplete``)."""


@runtime_checkable
class ContentSource(Protocol):
    """The one content-reading contract every ``RestorableUnit.content``
    satisfies — a ``DedupFile``/``ByteRangeView`` satisfies this shape already,
    as does assembled content (``.eml``, ``.ics``, ...), so CLI/TUI never
    need to tell them apart."""

    @property
    def size(self) -> int | None:
        """Synchronous; ``None`` when the size isn't known up front (e.g.
        ``LazyArtifact`` before its artifact is assembled). A ``@property``
        because Protocol attributes are invariant, so a plain field would
        reject a narrower ``int``."""
        ...

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        """Fill ``buf`` with the content from ``offset`` and return the byte
        count ``n`` written to ``buf[:n]``: all of ``buf`` but what lies past
        the content's end (``n < len(buf)`` means only that). Zero ranges
        (``ZERO``/``HOLE``) are written as zeros, whatever ``buf`` held.
        ``read``, ``views`` and ``stream`` are built on it
        (``dedup.dedup_file.ReadIntoContent``).

        Raises:
            ValueError: ``offset`` is negative.
            TypeError: ``buf`` is read-only.
        """
        ...

    async def read(self, offset: int = 0, length: int | None = None) -> bytes | bytearray:
        """Read ``length`` bytes starting at ``offset`` (default: from
        ``offset`` to the end). A request extending past the content's own
        end — including ``offset`` starting at or past it — returns only
        the bytes that exist (possibly none), never an error. A
        ``bytearray`` result belongs to the caller (content built on
        ``ReadIntoContent`` returns the buffer it filled rather than copying it
        into ``bytes``).

        Raises:
            ValueError: ``offset`` or ``length`` is negative.
            ResourceLimitExceededError: For content built on
                ``ReadIntoContent``, the resolved read size exceeds
                ``MAX_SINGLE_READ_SIZE`` (1 GiB); use ``stream()`` for a
                large read.
        """
        ...

    def views(self, block: int = DEFAULT_STREAM_BLOCK) -> AsyncIterator[tuple[int, memoryview]]:
        """Yield ``(offset, view)`` blocks of at most ``block`` bytes that
        cover the content in order, each ``view`` valid only until the next
        is asked for (its buffer is reused): the way to read content whole
        without allocating per block.

        Raises:
            ValueError: ``size`` is unknown.
        """
        ...

    def stream(self, block: int = DEFAULT_STREAM_BLOCK) -> AsyncIterator[tuple[int, bytes | bytearray]]:
        """Yield ``(offset, data)`` blocks of at most ``block`` bytes that
        cover the content in order, each block the caller's to keep."""
        ...

    async def export_range(self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        """Writes the content's ``[start, end)`` into ``writer``, which the
        caller has already opened and will commit or abort itself
        (``api.run_export`` does all of it), at offsets relative to
        ``start``. What holds data is written; the rest is written as
        ``ctx.options.holes`` says. ``ctx`` is the run state every call of one
        export shares; it counts each byte count handed to ``writer`` as
        progress (the counts add up to ``planned_bytes`` over the range).
        Content implemented on ``ReadIntoContent`` gets one export for all:
        its ``data_ranges`` read a window at a time, each window one
        vectored read.

        Raises:
            ValueError: The range is not inside ``[0, size]``."""
        ...

    async def planned_bytes(self, start: int, end: int, /) -> int:
        """The bytes ``export_range`` over ``[start, end)`` reports as
        progress: the bytes of its ranges holding data (the real ``DATA``
        bytes for dedup-backed content), the whole range for content without
        holes."""
        ...

    def once(self) -> Self:
        """The same content, for a read made once (an export, a ``cat``):
        what it reads is not kept by the pool's chunk cache or a disk cache,
        which still serve what they hold. Content that keeps nothing returns
        itself."""
        ...


class NodeRole(enum.Enum):
    """How a frontend presents a container node beyond listing its children."""

    ORDINARY = "ordinary"
    LIST_OVERVIEW = "list_overview"
    """A plain SharePoint List's own group node, shown as a non-expandable
    tree leaf whose items read as one spreadsheet-style overview
    (``read_site_list_items``)."""
    FLAT_CATEGORY = "flat_category"
    """A site's "List" category node, whose Lists are listed as ordinary
    rows but kept out of a folder tree."""


@dataclasses.dataclass(frozen=True, slots=True)
class ItemColumns:
    """The per-kind fields of a listed item a frontend lays out as list
    columns; each is ``None`` where it doesn't apply or isn't known.

    Attributes:
        sender: A mail's sender, as a display name.
        email: A contact's primary email address.
        event_start: A calendar event's start (timezone-aware).
        event_end: A calendar event's end (timezone-aware).
        recurrence: A calendar event's recurrence, as a short label.
    """

    sender: str | None = None
    email: str | None = None
    event_start: datetime | None = None
    event_end: datetime | None = None
    recurrence: str | None = None


@dataclasses.dataclass(frozen=True, slots=True)
class DiskImage:
    """A disk image of a version, as its backup items show it.

    Attributes:
        name: Its name among the backup items (``Disk 1``, a VM's image file name).
        ref: Its ``BackupView`` ref.
    """

    name: str
    ref: NodeRef


@dataclasses.dataclass(frozen=True, slots=True)
class VolumeContainer:
    """What holds a volume spanning or splitting disks.

    Attributes:
        kind: ``"lvm"``, ``"md"``, ``"ldm"`` or ``"zfs"``.
        name: Its name (a volume group's, a pool's).
    """

    kind: str
    name: str


class Readability(enum.StrEnum):
    """How a readable guest volume reads."""

    FULL = "full"
    """Every structure it needs is there."""
    DEGRADED = "degraded"
    """It reads through redundancy, a member disk missing; no redundancy is left."""


@dataclasses.dataclass(frozen=True, slots=True)
class VolumeReadable:
    """A guest volume that can be read.

    Attributes:
        readability: How it reads.
    """

    readability: Readability = Readability.FULL


type VolumeState = VolumeReadable | Unreadable
"""Whether a guest volume can be read, and how or why not (``VolumeFacts.state``)."""


class MountBy(enum.StrEnum):
    """Who mounts a guest volume (``GuestMount.by``)."""

    SYSTEM = "system"
    """A guest system (its drive letter, its fstab)."""
    UNCLAIMED = "unclaimed"
    """No guest system claims it; the place is the volume's own (a ZFS dataset's)."""


@dataclasses.dataclass(frozen=True, slots=True)
class GuestMount:
    """Where a guest volume is mounted.

    Attributes:
        at: The place (``"C:"``, ``"/boot"``).
        by: Who mounts it there.
    """

    at: str
    by: MountBy = MountBy.SYSTEM


@dataclasses.dataclass(frozen=True, slots=True)
class VolumeFacts:
    """A guest volume's file system as the disks show it.

    Attributes:
        key: Its identity among the version's volumes, from where it is on the disks
            alone, so it stays the same whatever can be read: the last segment of its
            canonical ref.
        state: Whether it can be read: how it reads, or why it cannot.
        fs: The file system's kind (``"ntfs"``, ``"ext4"``, ...), when recognized.
        label: The file system's own label, when it has one.
        disks: The disk images it lives on, in disk order.
        container: What holds it, for a volume that is not a disk's own.
    """

    key: str
    state: VolumeState = VolumeReadable()
    fs: str | None = None
    label: str | None = None
    disks: tuple[DiskImage, ...] = ()
    container: VolumeContainer | None = None


class GuestOs(enum.StrEnum):
    """The operating system a version's disks hold."""

    WINDOWS = "windows"
    LINUX = "linux"
    MACOS = "macos"


class Firmware(enum.StrEnum):
    """The firmware a version's disks boot under."""

    BIOS = "bios"
    """Legacy BIOS; no disk holds an EFI system partition."""
    UEFI = "uefi"
    """UEFI, where a disk holds an EFI system partition."""


class PartitionScheme(enum.StrEnum):
    """How a disk is partitioned."""

    NONE = "none"
    """No partition table; the disk is one volume, or holds none known."""
    MBR = "mbr"
    GPT = "gpt"


@dataclasses.dataclass(frozen=True, slots=True)
class DiskLayout:
    """A disk image of a version, as its partition table shows it.

    Attributes:
        disk: The disk image.
        scheme: How it is partitioned; ``None`` when its partitions cannot be read.
    """

    disk: DiskImage
    scheme: PartitionScheme | None


@dataclasses.dataclass(frozen=True, slots=True)
class GuestInfo:
    """What a version's disks hold as a machine, to bring it up again: its operating
    systems, the firmware it boots under, how each disk holding data is partitioned and
    where the systems mount its volumes. It is the one read of the guest systems'
    configuration (a Windows SYSTEM hive, an fstab); volume names never depend on it.

    Attributes:
        systems: The guest systems' kinds, each once; empty when none is known
            (``unknown`` says why).
        firmware: UEFI when a disk holds an EFI system partition, else BIOS when a disk's
            partition table was read; ``None`` when none was.
        disks: The disk images that hold data (a partition table or a recognized file
            system), in disk order.
        mounts: Where the guest systems mount the version's volumes, keyed by each
            volume's ``VolumeFacts.key``: the one mount a volume is shown at, a ZFS dataset's
            own mount point as ``MountBy.UNCLAIMED``. A volume with no mount place has none.
        unknown: Why no guest system is known, when the disks' configuration could not be
            read.
    """

    systems: tuple[GuestOs, ...]
    firmware: Firmware | None
    disks: tuple[DiskLayout, ...]
    mounts: Mapping[str, GuestMount]
    unknown: Unreadable | None


@dataclasses.dataclass(frozen=True, slots=True)
class Link:
    """A guest symbolic link (or Windows junction).

    Attributes:
        target: What it points at, as the file system stores it.
    """

    target: str


type NodeOf = VolumeFacts | Link
"""What a node is beyond its kind (``Node.of``), a guest volume or a link."""


@dataclasses.dataclass(frozen=True, slots=True)
class DiskUnreadable:
    """A disk image of the version whose content cannot be read, so no volume on it is
    listed.

    Attributes:
        disk: The disk image.
        problem: Why.
    """

    disk: DiskImage
    problem: DiskProblem


@dataclasses.dataclass(frozen=True, slots=True)
class NoFileSystems:
    """The version's disks were read, and no file system was found on them."""


@dataclasses.dataclass(frozen=True, slots=True)
class MissingObjects:
    """Objects the version registers that are not in the backup, so they are not listed.

    Attributes:
        count: How many.
    """

    count: int


@dataclasses.dataclass(frozen=True, slots=True)
class IndexUnreadable:
    """The version's object index cannot be read, so the folder lists nothing."""


type FolderNote = DiskUnreadable | NoFileSystems | MissingObjects | IndexUnreadable
"""Something a folder's listing leaves out, and why (``Page.notes``)."""


#: The columns of an item that has none: shared, as ``ItemColumns`` is immutable, so a
#: listing's nodes do not each hold an empty one for the garbage collector to visit.
_NO_COLUMNS = ItemColumns()


type DetailValue = str | int | float | bool | tuple[DetailValue, ...] | None
"""A ``Node.details`` value, plain and immutable data a frontend prints as it is, never a
library's own object (an fs-inspect enum is its ``str``, a blob its hex)."""


@dataclasses.dataclass(frozen=True, slots=True)
class Node:
    """One entry in a provider's browsable tree; leaves additionally
    carry ``kind``/``size``.

    Attributes:
        ref: This node's canonical reference.
        name: Its one name, unique among its siblings: what is shown (through
            ``presentation.visible``) and what a human ref names it by. A canonical ref
            names it by its ``ref``'s last segment, the same text except for a guest
            volume (its key).
        is_leaf: Whether this node is a restorable unit rather than a
            container.
        kind: The kind of restorable unit, when known.
        size: Byte size, when known.
        allocated: The bytes the file system holds for a file's content, when the
            listing that gave the node says (a guest file's stat); ``du`` sums it.
        mtime: Last-modified time (timezone-aware), when known.
        access: Whether a leaf's content can be read, or why not; a folder is
            ``Readable``. Decided once, by the provider that lists it.
        leaf_kind: For a container, the kind of the restorable units below
            it, when the provider knows it without listing them.
        of: What it is beyond its kind: a guest volume (``VolumeFacts``) or a link
            (``Link``).
        role: How a frontend presents this container.
        incomplete: Set on real content that could only be partly resolved. On a
            listed node it means what is listed is partial (a Teams chat shown by its
            raw id, whose unit leaves it unset); on a ``RestorableUnit`` it means the
            content itself is incomplete (a PC/PS disk with missing fragments, known
            only once ``unit()`` assembles it), which an export reports.
        columns: Per-kind fields a frontend lays out as list columns.
        details: Further metadata (path, ids, ...) a frontend shows as it is,
            key by key, in its verbose view; no frontend reads a particular
            key, which is what ``columns`` and ``of`` are for.
        file_name: The name a leaf's content is written under when that is not
            ``name``: a leaf with no file name of its own in the backup (a mail's subject
            plus ``.eml``); ``None`` otherwise.
    """

    ref: NodeRef
    name: str
    is_leaf: bool
    _: dataclasses.KW_ONLY
    kind: UnitKind | None = None
    size: int | None = None
    allocated: int | None = None
    mtime: datetime | None = None
    access: Access = READABLE
    leaf_kind: UnitKind | None = None
    of: NodeOf | None = None
    role: NodeRole = NodeRole.ORDINARY
    incomplete: Incomplete | None = None
    columns: ItemColumns = _NO_COLUMNS
    details: Mapping[str, DetailValue] = dataclasses.field(default_factory=dict)
    file_name: str | None = None
    handle: object = dataclasses.field(default=None, repr=False, compare=False)
    """What the provider that built this node needs to find its children or
    content again (a tree key, a disk's fragments, ...). Opaque to every
    other caller and never displayed; only that provider reads it."""


@dataclasses.dataclass(frozen=True, slots=True)
class Page:
    """One read of a folder (``UnitProvider.children``): its children from where the read
    started, and what the folder's listing leaves out.

    Attributes:
        nodes: The children, in the folder's order.
        notes: What the folder leaves out, and why; the same on every page.
    """

    nodes: list[Node]
    notes: tuple[FolderNote, ...] = ()


class WalkOrder(enum.Enum):
    """In what order a walk (``UnitProvider.walk``) hands out its folders."""

    #: A folder before its contents, each folder's batch then each of its subfolders'
    #: in turn, depth first.
    PRE_ORDER = "pre_order"
    #: A folder after its contents, for what is done to a folder once its contents are
    #: (a folder's times set after its files are written).
    POST_ORDER = "post_order"


@dataclasses.dataclass(frozen=True, slots=True)
class TreeWalkOptions:
    """How a walk (``UnitProvider.walk``) goes.

    Attributes:
        max_depth: At most this many levels of folders, the walked folder's own the first
            (1: only its entries); ``None``: every level.
        order: Whether a folder comes before or after the folders below it.
    """

    max_depth: int | None = None
    order: WalkOrder = WalkOrder.PRE_ORDER


@dataclasses.dataclass(frozen=True, slots=True)
class SkippedMetadata:
    """A part of an item's metadata that was not written; the rest was.

    Attributes:
        facet: Which part; ``None`` for all of it: the item's metadata could not be read
            or written at all.
        reason: Why, as the host or the reading said it (it has no such thing, refused,
            or the metadata cannot be read).
        stream: For ``MetadataFacet.STREAMS``, the stream's name.
        unsupported: The host or the destination has no such thing (rather than refused
            it or failed): an export rolls these up, one warning per facet.
    """

    facet: MetadataFacet | None
    reason: str
    stream: str | None = None
    unsupported: bool = False


@dataclasses.dataclass(frozen=True, slots=True)
class DirBatch:
    """One folder of a walk, with all its entries.

    Attributes:
        dir: The folder.
        depth: Its level below the walked folder (the walked folder itself: 0).
        entries: Its entries, in the folder's order (as ``UnitProvider.children`` lists
            them).
        notes: What the folder's listing leaves out (``Page.notes``).
        failed: Why the folder could not be listed in full (``entries`` then holds those
            listed before the failure), or ``None``. The walk goes on with the other folders.
    """

    dir: Node
    depth: int
    entries: list[Node]
    notes: tuple[FolderNote, ...] = ()
    failed: ApmRepoError | None = None


class WalkSkips:
    """The folders a walk's consumer asked it not to go into (``TreeWalk.skip``), as the
    provider walking reads them: in the order asked."""

    def __init__(self) -> None:
        self._folders: list[Node] = []
        self._refs: set[NodeRef] = set()

    def add(self, folder: Node) -> None:
        """Asks the walk not to go into ``folder``."""
        if folder.ref not in self._refs:
            self._refs.add(folder.ref)
            self._folders.append(folder)

    def __contains__(self, folder: Node) -> bool:
        return folder.ref in self._refs

    def since(self, seen: int) -> list[Node]:
        """The folders asked for after the first ``seen``."""
        return self._folders[seen:]


def node_kind_label(node: Node) -> str:
    """``node.kind.value``, or a generic ``"folder"``/``"item"`` fallback
    for a ``Node`` whose ``kind`` isn't known."""
    if node.kind is not None:
        return node.kind.value
    return "folder" if not node.is_leaf else "item"


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class RestorableUnit(Node):
    """A leaf ``Node`` plus a way to actually read its content.

    ``content`` is already constructed; building one does no I/O until the
    first read.
    """

    content: ContentSource

    @classmethod
    def from_node(cls, node: Node, content: ContentSource, **changes: Any) -> Self:
        """The unit for leaf ``node``: every ``Node`` field copied (``handle``
        included), then ``changes`` applied, with ``content``."""
        fields = {field.name: getattr(node, field.name) for field in dataclasses.fields(Node)}
        return cls(**{**fields, **changes, "is_leaf": True, "content": content})


@runtime_checkable
class SupportsDirectRefLookup(Protocol):
    """Implemented only by a provider whose tree addresses every node by a
    single, depth-independent key (Drive's ``item_id`` — see
    ``tree_strategy.RecursiveTree``), for which ``find_node``/
    ``find_path_with_pages`` cannot use their usual prefix-guided
    descent.

    ``resolve_extra`` looks a node up directly, without visiting any
    other node in the tree (``None`` when absent). ``parent_of`` walks one
    step toward the root (``None`` at the version root), for rebuilding
    the ancestor chain."""

    async def resolve_extra(self, extra_segments: tuple[str, ...]) -> Node | None: ...

    async def parent_of(self, node: Node) -> Node | None: ...


@runtime_checkable
class SupportsNamedChildren(Protocol):
    """Implemented by a provider that finds a folder's child by one ref segment without
    listing the folder's pages (a guest folder may hold millions of entries).

    ``child_named`` returns ``node``'s child that ``segment`` names, or ``None`` when it has
    none: by its ``name`` in a human ref (``human``), by its ref's last segment in a
    canonical one. The two are one text but for a guest volume (its name, its key)."""

    async def child_named(self, node: Node, segment: str, *, human: bool) -> Node | None: ...
