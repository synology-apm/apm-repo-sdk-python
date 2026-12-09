"""``VolumeTree``: the volumes of a VM or PC/PS version's disks and the files in them,
read with fs-inspect (``units/content/guestfs/``), below ``DiskViews``' root::

    <volume>             "fedora"               a volume's root folder (``VolumeFacts``)
      <entry>/...        folders, files, links  kind None / FILE / SYMLINK / SPECIAL

The volumes come by place on the disks (fs-inspect's ``Catalog.volumes``), whatever disk
or container holds them (``VolumeFacts.disks``/``container``); one that cannot be read is a
leaf with its facts and why (``VolumeFacts.state``). The root's notes say which disks'
volumes cannot be listed, and when no file system was found. A volume's name comes from the
disks alone (its label, logical volume or partition), which may change with what can be
read; its canonical ref segment is its key, which does not. An
entry's name is its listing id (its stored name escaped, lossless), the same in both refs.
Each name is unique among its siblings and the same on any host. A folder lists folders
first, then by name.

A readable volume's node carries only its key (``GuestVolumeRoot``): its file system and root
folder are what opening it to browse gives (``VersionVolumes.volume``). A node below it
carries fs-inspect's node of it (``GuestNode``): only listing a folder reads its listing;
finding an entry by name looks it up in its folder (``child_named``), and a file opens by its
node, so resolving a ref reads no listing on its way.
"""

from __future__ import annotations

import dataclasses
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from pathlib import Path

import fs_inspect as fi
from fs_inspect.aio import AsyncFile

from .._util.turns import Turns
from ..dedup.export_sink import MetadataFacet
from ..errors import ApmRepoError, NotFoundError
from ..findings import Finding
from ..presentation.format import quote
from .base import (
    READABLE,
    Access,
    DetailValue,
    DirBatch,
    DiskImage,
    DiskLayout,
    DiskUnreadable,
    Firmware,
    FolderNote,
    GuestInfo,
    GuestMount,
    GuestOs,
    Lack,
    Link,
    MountBy,
    Node,
    NoFileSystems,
    Page,
    PartitionScheme,
    Readability,
    RestorableUnit,
    SkippedMetadata,
    Unavailable,
    UnitKind,
    VolumeContainer,
    VolumeFacts,
    VolumeReadable,
    VolumeState,
    WalkSkips,
)
from .content.guestfs import (
    LISTED,
    FolderCache,
    GuestFile,
    GuestVolume,
    OpenDisks,
    VersionCatalog,
    VersionVolumes,
    sdk_error,
    unreadable,
    verify_guest,
)
from .device import DiskSlot
from .node_ref import NodeRef
from .provider_kit import not_restorable

_KINDS = {
    fi.NodeKind.FILE: UnitKind.FILE,
    fi.NodeKind.SYMLINK: UnitKind.SYMLINK,
}

#: A guest file's presence fs-inspect reports, as what its content lacks.
_LACKS = {
    fi.Presence.ENCRYPTED: Unavailable(Lack.ENCRYPTED),
    fi.Presence.CLOUD_ONLY: Unavailable(Lack.CLOUD_ONLY),
}

_NO_CONTENT = Unavailable(Lack.NO_CONTENT)

#: The marker before the occurrence number in a listing id naming a repeat of a name
#: (``<name>\#<n>``, ``fs_inspect.Listed.id``), which no lookup finds. An escaped name
#: holds it only where the name holds a literal ``\#``.
_OCCURRENCE = "\\#"

_GUEST_OS = {
    fi.GuestOs.WINDOWS: GuestOs.WINDOWS,
    fi.GuestOs.LINUX: GuestOs.LINUX,
    fi.GuestOs.MACOS: GuestOs.MACOS,
}

_SCHEMES = {
    fi.PartitionScheme.NONE: PartitionScheme.NONE,
    fi.PartitionScheme.MBR: PartitionScheme.MBR,
    fi.PartitionScheme.GPT: PartitionScheme.GPT,
}

_READABILITY: dict[fi.Readability, Readability] = {
    fi.Readability.FULL: Readability.FULL,
    fi.Readability.DEGRADED: Readability.DEGRADED,
}


@dataclasses.dataclass(frozen=True, slots=True)
class GuestVolumeRoot:
    """A readable volume's root folder, by its volume: its node is the opened volume's
    (``GuestVolume.root``).

    Attributes:
        volume: The volume's key (``fs_inspect.CatalogVolume.id``).
    """

    volume: str


@dataclasses.dataclass(frozen=True, slots=True)
class GuestNode:
    """A volume's root folder once the volume is opened, or a folder, file or link below it.

    Attributes:
        volume: The volume's key (``fs_inspect.CatalogVolume.id``).
        node: fs-inspect's ``(root, id)`` of it.
        path: Its guest path from the volume's root (``/`` for the root).
        folder: The ``(root, id)`` of the folder it is in (``None`` for the root), for its
            folder's read-ahead while that folder's listing is held.
    """

    volume: str
    node: tuple[int, int]
    path: str
    folder: tuple[int, int] | None = None


def _volume_facts(catalog: VersionCatalog, info: fi.CatalogVolume, slots: dict[int, DiskSlot]) -> VolumeFacts:
    """``info`` in the SDK's terms, its disks as ``slots`` name them."""
    group = catalog.groups[info.group]
    container = None
    if isinstance(of := group.of, fi.GroupOf.Container):
        container = VolumeContainer(str(of.container_kind), group.name)
    state: VolumeState
    match info.state:
        case fi.CatalogState.Readable(readability=readability):
            state = VolumeReadable(_READABILITY.get(readability, Readability.FULL))
        case fi.CatalogState.Unreadable(why):
            state = unreadable(why)
        case other:
            raise AssertionError(f"a catalog state not read here: {other!r}")
    return VolumeFacts(
        key=info.id,
        state=state,
        fs=str(info.fs_kind) if info.fs_kind is not None else None,
        label=info.label,
        disks=tuple(slots[place].image for place in info.disks if place in slots),
        container=container,
    )


def _at[T](items: Sequence[T | None], place: int) -> T | None:
    """``items[place]``, or ``None`` past their end."""
    return items[place] if place < len(items) else None


def _access(kind: UnitKind | None, stat: fi.EntryStat | None) -> Access:
    """Whether an entry of ``kind`` reads: a folder does, a file unless its content is
    not on the volume, anything else has no content."""
    if kind is None:
        return READABLE
    if kind is not UnitKind.FILE:
        return _NO_CONTENT
    return _LACKS.get(stat.presence, READABLE) if stat is not None else READABLE


def _join(folder: str, name: str) -> str:
    return f"{folder.rstrip('/')}/{name}"


def _node_id(pair: tuple[int, int]) -> fi.NodeId:
    return fi.NodeId(*pair)


_FACETS = {
    fi.MetaFacets.TIMES: MetadataFacet.TIMES,
    fi.MetaFacets.MODE: MetadataFacet.MODE,
    fi.MetaFacets.OWNER: MetadataFacet.OWNER,
    fi.MetaFacets.XATTRS: MetadataFacet.XATTRS,
    fi.MetaFacets.ACL: MetadataFacet.ACL,
    fi.MetaFacets.STREAMS: MetadataFacet.STREAMS,
}


def _meta_facets(facets: frozenset[MetadataFacet]) -> fi.MetaFacets:
    """fs-inspect's flags for ``facets``."""
    flags = fi.MetaFacets.NONE
    for flag, facet in _FACETS.items():
        if facet in facets:
            flags |= flag
    return flags


def _stream_name(name: fi.Name | None) -> str | None:
    return None if name is None else name.escape()


class VolumeTree:
    """One version's volumes: opens every disk of the version together on the first
    listing; ``close`` releases them."""

    def __init__(
        self, root: NodeRef, slots: Callable[[], Awaitable[Sequence[DiskSlot]]], open_disks: OpenDisks
    ) -> None:
        """
        Args:
            root: The version's ref in ``BrowseView``, whose children the volumes are.
            slots: The version's disk images, in order.
            open_disks: Their contents, in the same order; called once, on the first use.
        """
        self._root = root
        self._slots = slots
        self._volumes = VersionVolumes(open_disks, where=str(root))
        self._folders = FolderCache()

    async def close(self) -> None:
        """Release the version's disks, if opened."""
        self._folders.clear()
        await self._volumes.close()

    async def used_ranges(self, place: int) -> list[tuple[int, int]]:
        """``VersionVolumes.used_ranges``: what disk ``place``'s file systems use."""
        return await self._volumes.used_ranges(place)

    async def verify(self, *, where: str, data: bool) -> list[Finding]:
        """fs-inspect's verification of the version's disks and volumes (``verify_guest``),
        each finding's path starting at ``where``."""
        return await verify_guest(self._volumes, where=where, data=data)

    # -- listing ------------------------------------------------------------

    async def volumes(self) -> Page:
        """The version's volumes, by place on the disks, and what the root leaves out: each
        disk whose volumes cannot be listed (``DiskUnreadable``), or that no file system was
        found (``NoFileSystems``). Built from the catalog, which ``VersionVolumes`` keeps; no
        guest system's configuration is read.

        Raises:
            ApmRepoError: The repository could not read the disks; asked again on the next
                call unless definite.
        """
        catalog: VersionCatalog = await self._volumes.catalog()
        slots = {slot.place: slot for slot in await self._slots()}
        nodes = [await self._volume_node(catalog, info, slots) for info in catalog.volumes]
        notes: list[FolderNote] = [
            DiskUnreadable(DiskImage(slot.node.name, slot.node.ref), problem)
            for place, problem in catalog.disks
            if (slot := slots.get(place)) is not None
        ]
        if not nodes and not notes and catalog.read:
            notes.append(NoFileSystems())
        return Page(nodes, tuple(notes))

    async def volume_named(self, segment: str, *, human: bool) -> Node | None:
        """The volume ``segment`` names: by its name (``human``) or its key; built alone, no
        other volume read.

        Raises:
            ApmRepoError: The repository could not read the disks.
        """
        catalog: VersionCatalog = await self._volumes.catalog()
        info = next((v for v in catalog.volumes if (v.name if human else v.id) == segment), None)
        if info is None:
            return None
        return await self._volume_node(catalog, info, {slot.place: slot for slot in await self._slots()})

    async def guest(self) -> GuestInfo | None:
        """What the version's disks hold as a machine: its systems, firmware, the partition
        scheme of each disk holding data and where the systems mount the volumes; ``None`` as
        ``VersionVolumes.guest``.

        Raises:
            ApmRepoError: The repository failed to serve the disks.
        """
        read = await self._volumes.guest()
        if read is None:
            return None
        boots = read.boots
        disks: list[DiskLayout] = []
        for slot in await self._slots():
            boot = _at(boots, slot.place)
            partitioned = boot is not None and boot.scheme is not fi.PartitionScheme.NONE
            if partitioned or slot.place in read.volume_disks:  # it holds data
                disks.append(DiskLayout(slot.image, _SCHEMES[boot.scheme] if boot is not None else None))
        firmware = (
            Firmware.UEFI
            if any(boot is not None and boot.esp for boot in boots)
            else Firmware.BIOS
            if any(boot is not None and boot.scheme is not fi.PartitionScheme.NONE for boot in boots)
            else None
        )
        mounts = {
            m.volume: GuestMount(
                str(m.at), MountBy.SYSTEM if isinstance(m.by, fi.MountBy.System) else MountBy.UNCLAIMED
            )
            for m in read.mounts
        }
        return GuestInfo(tuple(_GUEST_OS[os] for os in read.systems), firmware, tuple(disks), mounts, read.unknown)

    async def _volume_node(self, catalog: VersionCatalog, info: fi.CatalogVolume, slots: dict[int, DiskSlot]) -> Node:
        facts = _volume_facts(catalog, info, slots)
        access = READABLE if isinstance(facts.state, VolumeReadable) else Unavailable(facts.state)
        return Node(
            ref=self._root.child(info.id),
            name=info.name,
            is_leaf=access is not READABLE,
            access=access,
            of=facts,
            handle=GuestVolumeRoot(info.id) if access is READABLE else None,
        )

    async def children(self, node: Node, *, offset: int = 0, limit: int | None = None) -> Page:
        """A folder's entries (none below any other node).

        Raises:
            NotFoundError: The volume is gone.
            DataCorruptError: A folder's structures are damaged.
            ApmRepoError: The volume cannot be opened.
        """
        guest = None if node.is_leaf else await self._guest(node)
        if guest is None:
            return Page([])
        volume, handle = guest
        folder = await self._folders.get(volume, _node_id(handle.node), handle.path)
        nodes: list[Node] = []
        turns = Turns()  # a big folder's nodes over several loop turns
        for i in folder.order[offset : offset + limit if limit is not None else None]:
            nodes.append(_entry_node(node, handle, volume, folder.listing[i]))
            await turns.pause()
        return Page(nodes)

    async def child_named(self, node: Node, name: str) -> Node | None:
        """``node``'s child whose ``name`` is ``name`` (an entry's escaped name), looked up
        in its folder and read alone, no listing read (``None`` below any other node). A
        name only a listing tells apart, a damaged folder's repeat of a name or a name the
        file system matched without case, is found in its folder's listing.

        Raises:
            NotFoundError: The volume is gone.
            DataCorruptError: A folder's structures are damaged.
            ApmRepoError: The volume cannot be opened.
        """
        guest = None if node.is_leaf else await self._guest(node)
        if guest is None:
            return None
        volume, handle = guest
        folder = _node_id(handle.node)
        if _OCCURRENCE not in name:
            try:
                wanted = fi.Name.unescape(name)
            except fi.InvalidArgumentError:
                return None  # no entry's escaped name
            listed = await _lookup(volume, folder, wanted, handle.path)
            if listed is None:
                return None
            if listed.id == name:
                return _entry_node(node, handle, volume, listed)
        listing = (await self._folders.get(volume, folder, handle.path)).listing
        index = listing.find(name)
        return _entry_node(node, handle, volume, listing[index]) if index is not None else None

    async def walk(
        self, node: Node, depth: int, max_depth: int | None, skips: WalkSkips
    ) -> AsyncGenerator[DirBatch, None]:
        """``UnitProvider._walk_tree`` below a volume's folder: fs-inspect's walk of it
        (``fs_inspect.Fs.walker``, each folder's entries with their entry stats),
        each folder's batch before those of its subfolders; a folder in ``skips`` is not
        gone into (``fs_inspect.Walker.skip``). A folder that cannot be listed comes with
        ``DirBatch.failed``.

        Raises:
            ApmRepoError: The walk could not go on.
        """
        try:
            guest = None if node.is_leaf else await self._guest(node)
        except ApmRepoError as exc:
            yield DirBatch(node, depth, [], failed=exc)
            return
        if guest is None:
            yield DirBatch(node, depth, [])
            return
        volume, handle = guest
        levels = None if max_depth is None else max_depth - depth
        options = fi.WalkOptions(
            want=LISTED.want,
            entry_stat=LISTED.entry_stat,
            order=fi.Order.DIRS_AFTER,
            on_error=fi.OnError.SKIP_AND_REPORT,
            max_depth=levels,
        )
        folders = _WalkedFolders(node, handle, volume, depth, levels)
        skipped = 0
        async with volume.fs.walker(_node_id(handle.node), options) as walker:

            def take_skips() -> None:
                # The skips asked since the last look, each checked before the walk goes on:
                # a batch handed out may be followed by entries of the folder skipped.
                nonlocal skipped
                for folder in skips.since(skipped):
                    match folder.handle:
                        case GuestNode(volume=key, node=pair) if key == handle.volume and folders.skip(pair):
                            walker.skip(_node_id(pair))
                        case _:
                            pass
                skipped = len(skips.since(0))

            while True:
                take_skips()
                try:
                    entries = await walker.next_batch()
                except fi.FsInspectError as exc:
                    raise sdk_error(exc, handle.path) from exc
                if not entries:
                    break
                for entry in entries:
                    take_skips()
                    for batch in folders.add(entry):
                        if batch.dir not in skips:  # an empty folder passed with the one before it
                            yield batch
        for batch in folders.finish():
            if batch.dir not in skips:
                yield batch

    async def _volume(self, node: Node, key: str) -> GuestVolume:
        """Volume ``key`` of ``node``, opened; its absence told as ``node``'s."""
        try:
            return await self._volumes.volume(key)
        except NotFoundError as exc:
            raise NotFoundError(
                f"{quote(node.name)}: its volume is no longer there to browse", ref=str(node.ref)
            ) from exc

    async def _guest(self, node: Node) -> tuple[GuestVolume, GuestNode] | None:
        """``node``'s volume, opened, and fs-inspect's node of it (a volume's root folder's
        as the opened volume gives it); ``None`` for a node of no volume.

        Raises:
            NotFoundError: Its volume is gone.
            ApmRepoError: Its volume cannot be opened.
        """
        match node.handle:
            case GuestVolumeRoot(volume=key):
                volume = await self._volume(node, key)
                return volume, GuestNode(key, (volume.root.root, volume.root.id), "/")
            case GuestNode() as handle:
                return await self._volume(node, handle.volume), handle
            case _:
                return None

    # -- content ------------------------------------------------------------

    async def open(self, node: Node) -> RestorableUnit:
        """Open a file as a restorable unit, through its folder's read-ahead while its folder's
        listing is held (``AsyncReadAhead.open``: it serves the bytes a batch already read, and
        its content's first read may read its folder's next batch), else alone.
        ``node.access`` is ``Readable``: the provider's ``unit`` refuses any other.

        Raises:
            NotFoundError: Its volume is gone.
            NotRestorableError: It is not a file (a folder).
        """
        match node.handle:
            case GuestNode() as handle if node.kind is UnitKind.FILE:
                volume = await self._volume(node, handle.volume)
                content = await GuestFile.open(self._opening(volume, handle), handle.path)
                return RestorableUnit.from_node(node, content, size=content.size)
            case _:
                not_restorable("node", node.name)

    async def restore_metadata(self, node: Node, path: Path, facets: frozenset[MetadataFacet]) -> list[SkippedMetadata]:
        """Writes the ``facets`` of a guest file's or folder's metadata onto ``path``
        with fs-inspect (``Fs.restore_metadata``); nothing for a node of no volume.

        Raises:
            NotFoundError: Its volume is gone.
            ApmRepoError: Its metadata cannot be read.
        """
        guest = await self._guest(node)
        if guest is None:
            return []
        volume, handle = guest
        try:
            report = await volume.fs.restore_metadata(_node_id(handle.node), path, _meta_facets(facets))
        except fi.FsInspectError as exc:
            raise sdk_error(exc, handle.path) from exc
        return [
            SkippedMetadata(
                _FACETS[skipped.facet],
                str(skipped.reason),
                _stream_name(skipped.stream),
                unsupported=isinstance(skipped.reason, fi.UnsupportedError),
            )
            for skipped in report.skipped
        ]

    @staticmethod
    def link_key(node: Node) -> tuple[str, tuple[int, int]] | None:
        """A guest file's volume and fs-inspect node: two names of one node are hard links."""
        match node.handle:
            case GuestNode(volume=volume, node=pair) if node.kind is UnitKind.FILE:
                return volume, pair
            case _:
                return None

    def _opening(self, volume: GuestVolume, handle: GuestNode) -> Awaitable[AsyncFile]:
        """How the file opens: through its folder's read-ahead when its folder's listing is
        held and lists it, else alone (a file whose folder is not held reads no listing)."""
        node = _node_id(handle.node)
        folder = self._folders.held(volume, _node_id(handle.folder)) if handle.folder is not None else None
        index = folder.listing.position(node) if folder is not None else None
        if folder is None or index is None:  # not held, or not in it (a stale handle)
            return volume.fs.open(node)
        return volume.ahead.open(folder.listing, index)


async def _lookup(volume: GuestVolume, folder: fi.NodeId, name: fi.Name, path: str) -> fi.Listed | None:
    """Entry ``name`` of folder ``folder`` (at guest ``path``), compared as the file system
    compares names, as its folder's listing gives it.

    Raises:
        NotFoundError: There is no such folder.
        DataCorruptError: Its structures are damaged.
    """
    try:
        return await volume.fs.lookup(folder, name, LISTED)
    except fi.FsInspectError as exc:
        raise sdk_error(exc, path) from exc


def _entry_node(parent: Node, handle: GuestNode, volume: GuestVolume, listed: fi.Listed) -> Node:
    """The node of ``listed``, an entry of folder ``parent`` (``handle``) as its listing gives
    it (``LISTED``), however it was reached: listed, looked up or walked."""
    entry = listed.entry
    stat = listed.entry_stat if isinstance(listed.entry_stat, fi.EntryStat) else None
    info = listed.info
    error = next((e for e in (listed.entry_stat, info) if isinstance(e, fi.FsInspectError)), None)
    name = listed.id
    path = _join(handle.path, str(entry.name))
    entry_kind = listed.kind
    is_dir = entry_kind == fi.NodeKind.DIR
    kind = None if is_dir else _KINDS.get(entry_kind, UnitKind.SPECIAL) if entry_kind is not None else UnitKind.SPECIAL
    details: dict[str, DetailValue] = {"path": path, "node_id": f"{entry.node.root}:{entry.node.id}"}
    if volume.fs_kind is not None:
        details["fs"] = str(volume.fs_kind)
    if stat is not None:
        if (unix := stat.unix) is not None:
            details |= {"mode": unix.mode, "uid": unix.uid, "gid": unix.gid}
        if (windows := stat.windows) is not None:
            details["win_attributes"] = windows.attributes
    if error is not None:
        details["stat_error"] = str(error)
    link = None
    match info.link if isinstance(info, fi.NodeInfo) else None:
        case fi.LinkTarget.Symlink(target=target):
            link = Link(str(target))
        case (
            fi.LinkTarget.WindowsSymlink(target=target, print=shown)
            | fi.LinkTarget.Junction(target=target, print=shown)
        ):
            link = Link(str(shown or target))
        case _:
            pass
    return Node(
        ref=parent.ref.child(name),
        name=name,
        is_leaf=not is_dir,
        kind=kind,
        size=stat.size if stat is not None and kind is UnitKind.FILE else None,
        allocated=stat.allocated if stat is not None and kind is UnitKind.FILE else None,
        mtime=modified.to_datetime() if stat is not None and (modified := stat.times.modified) is not None else None,
        access=_access(kind, stat),
        of=link,
        details=details,
        handle=GuestNode(
            handle.volume,
            (entry.node.root, entry.node.id),
            path,
            folder=handle.node,
        ),
    )


@dataclasses.dataclass(slots=True)
class _Walked:
    """A folder of an fs-inspect walk, as its entries come.

    Attributes:
        node: Its node.
        handle: Its ``node.handle``.
        path: Its path in the walk (``fs_inspect.WalkEntry.path``; ``""`` for the top).
        level: Its entries' ``fs_inspect.WalkEntry.depth``.
    """

    node: Node
    handle: GuestNode
    path: str
    level: int
    entries: list[fi.WalkEntry] = dataclasses.field(default_factory=list)
    failed: ApmRepoError | None = None


class _WalkedFolders:
    """An fs-inspect walk's entries (``fs_inspect.Order.DIRS_AFTER``), grouped into its
    folders' batches.

    That walk lists a folder whole, then enters each of its subfolders in turn, depth
    first, and enters a folder once (``fs_inspect.Walker``). Its entries carry only their
    path, so the folders it will enter are followed here as it does: a folder that comes
    with no entries is empty, and gets its batch when the walk passes it.
    """

    def __init__(self, top: Node, handle: GuestNode, volume: GuestVolume, depth: int, levels: int | None) -> None:
        self._volume = volume
        self._depth = depth
        self._levels = levels
        self._waiting: list[deque[_Walked]] = [deque([_Walked(top, handle, "", 0)])]
        self._ahead = {""}
        self._seen = {_node_id(handle.node)}
        self._current: _Walked | None = None
        self._skipped: set[str] = set()

    def skip(self, node: tuple[int, int]) -> bool:
        """Leaves out the folder of fs-inspect node ``node`` the walk has yet to come to, and
        everything below it; ``False`` when it is none of those."""
        current = self._current
        if current is not None and current.handle.node == node:
            self._current = None
            self._skipped.add(current.path)
            return True
        for level in self._waiting:
            for folder in level:
                if folder.handle.node == node:
                    level.remove(folder)
                    self._ahead.discard(folder.path)
                    self._skipped.add(folder.path)
                    return True
        return False

    def _skipped_below(self, path: str) -> bool:
        """Whether walk path ``path`` is a skipped folder's, or below one."""
        return any(path == skipped or path.startswith(f"{skipped}/") for skipped in self._skipped)

    def add(self, walked: fi.WalkEntry) -> list[DirBatch]:
        """The batches ``walked`` ends: those of the folders the walk has left."""
        done: list[DirBatch] = []
        folder = walked.path if walked.failed is not None else walked.path.rpartition("/")[0]
        if self._skipped_below(folder):
            return done  # in a folder the walk was asked to skip, gone into before it was
        current = self._reach(folder, done)
        if current is None:
            raise AssertionError(f"fs-inspect's walk came to {folder!r}, which it was not to go into")
        if walked.failed is not None:
            error = sdk_error(walked.failed, current.handle.path)
            if not isinstance(error, ApmRepoError):
                raise error from walked.failed
            current.failed = error
        else:
            current.entries.append(walked)
        return done

    def finish(self) -> list[DirBatch]:
        """The batches of the folders left once the walk ends: the last one's, and the
        empty folders after it."""
        done: list[DirBatch] = []
        if self._current is not None:
            done.append(self._batch(self._current))
            self._current = None
        while (folder := self._next()) is not None:
            done.append(self._batch(folder))
        return done

    def _reach(self, path: str, done: list[DirBatch]) -> _Walked | None:
        """The folder at walk path ``path``, the folders passed on the way into ``done``."""
        if self._current is not None and self._current.path == path:
            return self._current
        if self._current is not None:
            done.append(self._batch(self._current))
            self._current = None
        if path not in self._ahead:
            return None
        while (folder := self._next()) is not None:
            if folder.path == path:
                self._current = folder
                return folder
            done.append(self._batch(folder))
        return None

    def _next(self) -> _Walked | None:
        """The next folder the walk enters."""
        while self._waiting:
            level = self._waiting[-1]
            if level:
                folder = level.popleft()
                self._ahead.discard(folder.path)
                return folder
            self._waiting.pop()
        return None

    def _batch(self, folder: _Walked) -> DirBatch:
        """``folder``'s batch, its entries in listing order (folders first, then by id),
        and its subfolders to wait for."""
        nodes: list[tuple[bool, str, Node]] = []
        subfolders: deque[_Walked] = deque()
        enters = self._levels is None or folder.level + 1 < self._levels
        for walked in folder.entries:
            listed = walked.listed
            node = _entry_node(folder.node, folder.handle, self._volume, listed)
            is_dir = listed.kind == fi.NodeKind.DIR
            nodes.append((not is_dir, listed.id, node))
            if is_dir and enters and listed.entry.node not in self._seen:
                self._seen.add(listed.entry.node)
                assert isinstance(node.handle, GuestNode)
                subfolders.append(_Walked(node, node.handle, walked.path, folder.level + 1))
                self._ahead.add(walked.path)
        if subfolders:
            self._waiting.append(subfolders)
        nodes.sort(key=lambda keyed: (keyed[0], keyed[1]))
        return DirBatch(folder.node, self._depth + folder.level, [node for _, _, node in nodes], failed=folder.failed)
