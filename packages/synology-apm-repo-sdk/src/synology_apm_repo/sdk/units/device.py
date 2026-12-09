"""``DeviceProvider``: VM/PC/PS workloads via ``copy_meta_file``.

The smallest backed-up unit for these workload types is a whole
disk/volume image (FORMAT-SPEC.md: Metadata directory); this
provider's disk-image leaves are exactly that: a version's ``BackupView``. Its
``BrowseView``, the files inside those images, is ``units.volumes.DiskViews``,
which lists them through ``disks()`` and opens them through
``DeviceProvider.disk_contents()``.

Two paths, dispatched directly on ``Version.target_type`` (``"VM"`` vs
``{"PC", "PS"}``), never by probing which files exist:

- **VM**: ``target.db`` → ``version_table`` → ``device_table`` (one
  row per disk device) → ``object_table`` (one row per disk image, joined
  on ``config_device_id``). Handled directly in this module.
- **PC/PS**: no ``target.db``, only ``snapshot_info.json``. The disk list
  comes from ``db/copy_target_file`` (``version_id`` → ``fid``) joined
  with ``db/file_meta`` (``fid`` → ``path``), looked up in
  ``db/file_map``. Handled by ``device_pcps.PcpsDiskTree``, since one
  physical PC/PS disk can land as several fragment objects that need
  reassembling.

**Trap:** a PC/PS landing directory exists for every normally-landed
version too, just without ``target.db`` — ``target_type`` is the only
reliable dispatch signal.
"""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Awaitable, Callable
from typing import Self, override

from .._util.closing import close_preserving
from .._util.once import AsyncOnce
from ..catalog.version import Version, open_target_db, resolve_copy_meta_dir, target_version_id
from ..catalog.workload import TargetType
from ..dedup.repository import DedupRepo
from ..errors import ApmRepoError, Nature, StorageBackendError, UnsupportedDataFormatError
from ..storage.sqlite import apply_index_hint
from ..storage.sqlite_source import SqliteSource
from ..units.provider_kit import cell_detail, not_restorable
from ..units.unit_provider import ClosableUnitProvider
from .base import ContentSource, DiskImage, DiskProblem, Node, Page, RandomAccessContent, RestorableUnit, UnitKind
from .content.local_file import LocalFileContentSource
from .content.used_ranges import UsedRangesContent
from .device_handles import Device, DeviceRoot, PcpsDisk, PcpsRoot, VmObject
from .device_pcps import PcpsDiskTree
from .disk_read import DiskReadOptions, OpenedItem, Unused
from .node_ref import NodeRef, canonical_ref_for
from .views import BackupView

_DATA_FORMAT_DEDUP = 1

#: A disk that cannot be opened for a definite reason, as why its volumes cannot be read.
_PROBLEM = {
    Nature.CORRUPT: DiskProblem.DAMAGED,
    Nature.DATA_MISSING: DiskProblem.DATA_MISSING,
    Nature.UNSUPPORTED: DiskProblem.UNSUPPORTED,
}


@dataclasses.dataclass(frozen=True, slots=True)
class DiskSlot:
    """One disk image of a version, at its place among the version's disks.

    Attributes:
        place: Its place among the version's disks, from 0, whether or not it can be read.
        node: Its disk-image leaf in the ``BackupView`` tree.
    """

    place: int
    node: Node

    @property
    def image(self) -> DiskImage:
        """The image as a volume's ``VolumeFacts.disks`` names it."""
        return DiskImage(self.node.name, self.node.ref)


#: The ``(offset, length)`` ranges of disk image ``image`` its guest file systems use,
#: ascending (``DiskViews``).
type UsedRanges = Callable[[Node], Awaitable[list[tuple[int, int]]]]


class DeviceProvider(ClosableUnitProvider):
    """``ClosableUnitProvider`` for one VM/PC/PS workload version's
    ``BackupView``. Build one with ``create``.

    Args:
        used_ranges: What tells a disk image's used blocks, for an export that omits the
            rest (``open_for_export``); without it a disk image is read whole.
    """

    def __init__(self, repo: DedupRepo, version: Version, *, used_ranges: UsedRanges | None = None) -> None:
        self._repo = repo
        self._version = version
        self._used_ranges = used_ranges
        #: Every node's ref is derived from this one with ``.child()``.
        self._root_ref = canonical_ref_for(repo, version, view=BackupView())
        self._target_db: AsyncOnce[SqliteSource] = AsyncOnce(self._open_target_db)
        self._is_pcps = version.target_type != TargetType.VM
        self._pcps = PcpsDiskTree(self)

    @classmethod
    async def create(cls, repo: DedupRepo, version: Version) -> Self:
        """Build a provider for ``version``. No I/O happens here."""
        return cls(repo, version)

    # -- shared accessors for PcpsDiskTree --------------------------------

    @property
    def repo(self) -> DedupRepo:
        """For the ``PcpsDiskTree`` collaborator."""
        return self._repo

    @property
    def version(self) -> Version:
        """For the ``PcpsDiskTree`` collaborator."""
        return self._version

    def extra_ref(self, *extra: str) -> NodeRef:
        """This provider's version ref with ``extra`` segments appended
        (never a nested ``repo_path``, whose literal ``#`` would not
        survive ``NodeRef.parse()``)."""
        return self._version_ref().child(*extra)

    # -- copy_meta_file location (VM only) -----------------------------

    def _resolve_meta_dir(self) -> str:
        """The ``copy_meta_file/<dir>`` this VM version's ``target.db``
        lives under.

        Raises:
            NotFoundError: No ``copy_target_version_meta`` row for this
                version.
        """
        return resolve_copy_meta_dir(self._version, self._repo.layout.repo_root)

    async def _open_target_db(self) -> SqliteSource:
        source = await open_target_db(self._repo, self._version, self._resolve_meta_dir())
        try:
            # object_table has no index covering (version_id, config_device_id);
            # a no-op when already covered or the connection is read-only.
            await apply_index_hint(source.connection, "object_table", ["version_id", "config_device_id"])
        except BaseException as exc:
            await close_preserving(exc, [source.close])
            raise
        return source

    async def _target_db_source(self) -> SqliteSource:
        return await self._target_db.get()

    @override
    async def close(self) -> None:
        """Close the ``target.db`` connection, if opened."""
        await self._target_db.close(SqliteSource.close)

    # -- UnitProvider -------------------------------------------------

    @override
    def root(self) -> Node:
        """The top node: "Disks" for PC/PS, "Devices" for VM. No I/O."""
        if self._is_pcps:
            return Node(ref=self._version_ref(), name="Disks", is_leaf=False, handle=PcpsRoot())
        return Node(ref=self._version_ref(), name="Devices", is_leaf=False, handle=DeviceRoot())

    @override
    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        match node.handle:
            case DeviceRoot():
                return Page(await self._device_nodes(offset=offset, limit=limit))
            case PcpsRoot():
                return await self._pcps.object_nodes(offset=offset, limit=limit)
            case Device(config_device_id=config_device_id):
                return Page(await self._object_nodes(config_device_id, offset=offset, limit=limit))
            case _:
                return Page([])

    @override
    async def open_for_export(self, node: Node, disk: DiskReadOptions | None = None) -> OpenedItem:
        """``UnitProvider.open_for_export``: a disk image read as ``disk`` says. With
        ``Unused.OMIT`` (the default) it reads only the blocks its guest file systems use
        (``UsedRangesContent``); when what they use cannot be told (a disk set
        fs-inspect cannot interpret: a definite error), it is read whole and
        ``OpenedItem.fallback`` says why.

        Raises:
            NotRestorableError: As for ``unit``.
            StorageBackendError: The repository failed to serve the disks.
            ApmRepoError: Opening it failed (as for ``unit``), or telling its used blocks
                failed for a reason that is not definite.
        """
        unit = await self.unit(node)
        unit = dataclasses.replace(unit, content=unit.content.once())
        if node.kind is not UnitKind.DISK_IMAGE:
            return OpenedItem(unit)
        options = disk if disk is not None else DiskReadOptions()
        if options.unused is Unused.KEEP:
            return OpenedItem(unit, Unused.KEEP)
        content = unit.content
        if not isinstance(content, RandomAccessContent) or content.size is None:
            why = UnsupportedDataFormatError("its content does not say where its data is", ref=str(node.ref))
            return OpenedItem(unit, Unused.KEEP, why)
        if self._used_ranges is None:
            why = UnsupportedDataFormatError("its file systems are not read here", ref=str(node.ref))
            return OpenedItem(unit, Unused.KEEP, why)
        try:
            used = await self._used_ranges(node)
        except StorageBackendError:
            raise
        except ApmRepoError as exc:
            if not exc.nature.definite:
                raise
            return OpenedItem(unit, Unused.KEEP, exc)
        return OpenedItem(dataclasses.replace(unit, content=UsedRangesContent(content, used)), Unused.OMIT)

    @override
    async def _open(self, node: Node) -> RestorableUnit:
        """Open ``node`` as a restorable unit.

        Raises:
            DataMissingError: Its data is missing from this repository.
            DataCorruptError: Its ``file_map`` entry is marked
                Corrupted/Tainted.
            UnsupportedDataFormatError: A VM disk object is not plain dedup
                content (a CBT chain).
            NotRestorableError: ``node`` is not a restorable unit.
        """
        match node.handle:
            case VmObject() as handle:
                return await self._open_object(node, handle)
            case PcpsDisk() as handle:
                return await self._pcps.open_disk(node, handle)
            case _:
                not_restorable("node", node.name)

    # -- VM path ----------------------------------------------------------

    def _version_ref(self) -> NodeRef:
        return self._root_ref

    async def _device_nodes(self, *, offset: int = 0, limit: int | None = None) -> list[Node]:
        # A missing target.db raises NotFoundError, which callers handle.
        conn = (await self._target_db_source()).connection
        # device_id (the rowid PK) is the pagination tiebreaker.
        cursor = await conn.execute(
            "SELECT config_device_id, device_uuid, host_name, os_name FROM device_table "
            "ORDER BY host_name, device_id LIMIT ? OFFSET ?",
            (limit if limit is not None else -1, offset),
        )
        rows = await cursor.fetchall()
        nodes = []
        for config_device_id, device_uuid, host_name, os_name in rows:
            ref = self.extra_ref(f"device:{config_device_id}")
            nodes.append(
                Node(
                    ref=ref,
                    name=host_name,
                    is_leaf=False,
                    details={"device_uuid": cell_detail(device_uuid), "os_name": cell_detail(os_name)},
                    handle=Device(config_device_id),
                )
            )
        return nodes

    async def _object_nodes(self, config_device_id: int, *, offset: int = 0, limit: int | None = None) -> list[Node]:
        source = await self._target_db_source()
        conn = source.connection
        version_id = await target_version_id(source, self._resolve_meta_dir())
        cursor = await conn.execute(
            "SELECT object_id, data_format, file_path, src_file_path, temp_postfix, dedup_object, file_size "
            "FROM object_table WHERE version_id = ? AND config_device_id = ? "
            "AND (temp_postfix IS NULL OR temp_postfix = '') "
            "ORDER BY file_path, object_id LIMIT ? OFFSET ?",
            (version_id, config_device_id, limit if limit is not None else -1, offset),
        )
        rows = await cursor.fetchall()
        nodes = []
        for object_id, data_format, file_path, src_file_path, _temp_postfix, dedup_object, file_size in rows:
            leaf_name = file_path.rsplit("/", 1)[-1] if file_path else f"object-{object_id}"
            ref = self.extra_ref(f"device:{config_device_id}", f"object:{object_id}")
            unsupported = bool(dedup_object) and data_format != _DATA_FORMAT_DEDUP
            object_node = Node(
                ref=ref,
                name=leaf_name,
                is_leaf=True,
                kind=UnitKind.DISK_IMAGE if dedup_object else UnitKind.FILE,
                size=file_size,
                details={"object_id": cell_detail(object_id), "file_path": cell_detail(file_path)},
                handle=VmObject(
                    object_id=object_id,
                    data_format=data_format,
                    file_path=file_path,
                    src_file_path=src_file_path,
                    dedup_object=bool(dedup_object),
                    unsupported=unsupported,
                ),
            )
            nodes.append(object_node)
        return nodes

    async def disks(self) -> list[DiskSlot]:
        """Every disk image of the version, in listing order: the VM's devices' dedup
        objects, or the PC/PS disks."""
        nodes: list[Node] = []
        if self._is_pcps:
            nodes = (await self._pcps.object_nodes()).nodes
        else:
            for device in await self._device_nodes():
                assert isinstance(device.handle, Device)
                objects = await self._object_nodes(device.handle.config_device_id)
                nodes.extend(n for n in objects if isinstance(n.handle, VmObject) and n.handle.dedup_object)
        return [DiskSlot(place, node) for place, node in enumerate(nodes)]

    async def disk_contents(self, slots: list[DiskSlot]) -> list[ContentSource | DiskProblem]:
        """Each of ``slots``' content, opened concurrently, or why it cannot be read, when
        that is definite (``Nature.definite``): a CBT chain is ``UNSUPPORTED``, a disk whose
        data is not in the repository copy ``DATA_MISSING``, one whose records do not decode
        ``DAMAGED``.

        Raises:
            ApmRepoError: Opening a disk failed otherwise (the store failing), which says
                nothing of the disk; every open runs to its end first.
        """
        opened = await asyncio.gather(*(self._disk_content(slot.node) for slot in slots), return_exceptions=True)
        for result in opened:
            if isinstance(result, BaseException):
                raise result
        return [result for result in opened if not isinstance(result, BaseException)]

    async def _disk_content(self, node: Node) -> ContentSource | DiskProblem:
        try:
            return (await self.unit(node)).content
        except ApmRepoError as exc:
            if not exc.nature.definite:
                raise
            return _PROBLEM[exc.nature]

    async def _open_object(self, node: Node, handle: VmObject) -> RestorableUnit:
        content: ContentSource
        if handle.dedup_object:
            if handle.data_format != _DATA_FORMAT_DEDUP:
                raise UnsupportedDataFormatError(
                    f"object {handle.object_id} has unsupported data_format {handle.data_format} "
                    "(a CBT chain, which this SDK does not read)",
                    ref=handle.src_file_path,
                )
            location = await self._repo.locate_file(handle.src_file_path)
            content = self._repo.open_composition(
                location.stream_id, location.session_id, location.comp_offset, size=node.size
            )
        else:
            meta_dir = self._resolve_meta_dir()
            content = await LocalFileContentSource.create(
                self._repo.store, f"{meta_dir}/{handle.file_path}", node.size, vault_key=self._repo.vault_key
            )
        return RestorableUnit.from_node(node, content)
