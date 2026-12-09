"""``VersionVolumes``: the volumes of one backed-up version's disks, opened together."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import assert_never

import fs_inspect as fi
from fs_inspect.aio import AsyncDiskSet, AsyncFs, AsyncReadAhead, default_runner

from ...._util.once import AsyncOnce
from ....asynccache import AsyncKeyedCache
from ....errors import ApmRepoError, NotFoundError
from ...base import ContentSource, DiskProblem, Unreadable
from ._errors import sdk_error
from ._source import disk_source

#: What fs-inspect's caches hold together, in bytes: every open volume's decoded metadata
#: and every folder's small files read ahead, of every version open in this process.
CACHE_BUDGET = 64 << 20

#: Opens a version's disk images, in order: each one's content, or why it cannot be read
#: (its data missing, a format this SDK refuses), which keeps its number among the disks.
type OpenDisks = Callable[[], Awaitable[Sequence[ContentSource | DiskProblem]]]


def unreadable(why: fi.DiskProblem) -> Unreadable:
    """fs-inspect's reason a volume cannot be read as the SDK's. Every reason is named: a
    reason fs-inspect adds fails the type check here instead of being taken for another."""
    match why:
        case fi.DiskProblem.MEMBERS_MISSING:
            return Unreadable.MEMBERS_MISSING
        case fi.DiskProblem.ENCRYPTED:
            return Unreadable.ENCRYPTED
        case fi.DiskProblem.UNSUPPORTED:
            return Unreadable.UNSUPPORTED
        case fi.DiskProblem.DAMAGED:
            return Unreadable.DAMAGED
        case fi.DiskProblem.DATA_MISSING:
            return Unreadable.DATA_MISSING
        case unknown:
            assert_never(unknown)


def disk_problem(problem: fi.DiskProblem) -> DiskProblem:
    """fs-inspect's reason a disk's partitions cannot be read as the SDK's. Encrypted is a
    volume's only (``unreadable``): a disk's would be a form not read here."""
    match problem:
        case fi.DiskProblem.DAMAGED:
            return DiskProblem.DAMAGED
        case fi.DiskProblem.DATA_MISSING:
            return DiskProblem.DATA_MISSING
        case fi.DiskProblem.MEMBERS_MISSING:
            return DiskProblem.MEMBERS_MISSING
        case fi.DiskProblem.UNSUPPORTED | fi.DiskProblem.ENCRYPTED:
            return DiskProblem.UNSUPPORTED
        case unknown:
            assert_never(unknown)


def _absent(problem: DiskProblem) -> fi.DiskProblem:
    """The SDK's reason a disk cannot be read as fs-inspect's, for its place in the set."""
    match problem:
        case DiskProblem.DAMAGED:
            return fi.DiskProblem.DAMAGED
        case DiskProblem.DATA_MISSING:
            return fi.DiskProblem.DATA_MISSING
        case DiskProblem.UNSUPPORTED:
            return fi.DiskProblem.UNSUPPORTED
        case DiskProblem.MEMBERS_MISSING:
            return fi.DiskProblem.MEMBERS_MISSING
        case unknown:
            assert_never(unknown)


@dataclasses.dataclass(frozen=True, slots=True)
class VersionCatalog:
    """A version's volumes as fs-inspect's catalog lays them out, from the disks alone.

    Attributes:
        volumes: Every volume, by place on the disks (``fs_inspect.Catalog``).
        groups: The groups ``volumes`` point at (``fs_inspect.CatalogVolume.group``).
        disks: The disks whose volumes cannot be listed, in order: each one's place among
            the version's disks and why.
        read: Whether any disk was read.
    """

    volumes: tuple[fi.CatalogVolume, ...]
    groups: tuple[fi.CatalogGroup, ...]
    disks: tuple[tuple[int, DiskProblem], ...]
    read: bool


@dataclasses.dataclass(frozen=True, slots=True)
class DiskBoot:
    """What a disk's partition table says of how it boots.

    Attributes:
        scheme: How it is partitioned.
        esp: Whether it holds an EFI system partition.
    """

    scheme: fi.PartitionScheme
    esp: bool


def _disk_boots(disk_set: fi.DiskSet) -> tuple[DiskBoot | None, ...]:
    """Each of the set's disks' ``DiskBoot``; ``None`` for one whose partitions cannot be
    read."""
    boots: list[DiskBoot | None] = []
    for place in range(len(disk_set.disks)):
        table = disk_set.partitions(place)
        if not isinstance(table, fi.PartitionTable.Read):
            boots.append(None)
            continue
        with disk_set.device(place) as device:
            scheme = device.info().scheme
        esp = any(
            p.partition is not None and p.partition.partition_type is fi.PartitionType.EFI_SYSTEM
            for p in table.partitions
        )
        boots.append(DiskBoot(scheme, esp))
    return tuple(boots)


@dataclasses.dataclass(frozen=True, slots=True)
class GuestVolume:
    """A volume opened to browse: its file system, its root folder and the read-ahead of its
    folders' small files.

    Attributes:
        id: Its catalog id (``fs_inspect.CatalogVolume.id``).
        fs_kind: Its file system's kind.
        fs: Its file system.
        root: Its root folder: the root the catalog shows of the file system.
        ahead: Reads its folders' small files ahead of their opening.
        where: The version's path, for error messages.
    """

    id: str
    fs_kind: fi.FsKind
    fs: AsyncFs
    root: fi.NodeId
    ahead: AsyncReadAhead
    where: str

    async def aclose(self) -> None:
        """Release its file system and its read-ahead."""
        await self.ahead.aclose()
        await self.fs.aclose()


@dataclasses.dataclass(frozen=True, slots=True)
class GuestRead:
    """What a version's disks tell of their machine: the only read of the guest systems'
    configuration (a Windows SYSTEM hive, an fstab).

    Attributes:
        boots: Each disk's ``DiskBoot``, in order; ``None`` for one whose partitions cannot
            be read.
        systems: The guest systems' kinds fs-inspect's guest search finds, each once; none
            when what it reads cannot be interpreted.
        volume_disks: The places of the disks holding a file system fs-inspect recognizes.
        mounts: Where the guest systems mount the catalog's volumes, each volume once
            (``fs_inspect.DiskSet.mounts``).
        unknown: Why no guest system is known, when the search failed so.
    """

    boots: tuple[DiskBoot | None, ...]
    systems: tuple[fi.GuestOs, ...]
    volume_disks: frozenset[int]
    mounts: tuple[fi.CatalogMount, ...]
    unknown: Unreadable | None


class _Opening:
    """One opening of a version's disks: the set (``None`` when no disk holds any data), the
    disks absent from it, each one's place and why, its catalog and its guest, each read on
    first use, and the volumes opened from it to browse, each once."""

    def __init__(self, disk_set: AsyncDiskSet | None, absent: tuple[tuple[int, DiskProblem], ...], where: str) -> None:
        self.disk_set = disk_set
        self.absent = absent
        self._where = where
        self.catalog: AsyncOnce[VersionCatalog | _Failure] = AsyncOnce(self._list)
        self.guest: AsyncOnce[GuestRead | None] = AsyncOnce(self._guest)
        self.volumes: AsyncKeyedCache[str, GuestVolume | _Failure] = AsyncKeyedCache(self._open_volume, maxsize=None)

    async def _list(self) -> VersionCatalog | _Failure:
        disk_set = self.disk_set
        if disk_set is None:
            return VersionCatalog((), (), self.absent, read=False)
        try:
            catalog = await disk_set.catalog()
        except fi.FsInspectError as exc:
            return _definite(exc, self._where)
        problems = tuple(
            (place, disk_problem(d.problem)) for place, d in enumerate(catalog.disks) if d.problem is not None
        )
        return VersionCatalog(tuple(catalog.volumes), tuple(catalog.groups), problems, read=True)

    async def _open_volume(self, key: str) -> GuestVolume | _Failure:
        if self.disk_set is None:
            return _Failure(NotFoundError, f"no volume {key} on the version's disks", self._where, None)
        try:
            opened = await self.disk_set.browse(key)
        except fi.FsInspectError as exc:
            return _definite(exc, self._where)
        return GuestVolume(key, opened.fs_kind, opened.fs, opened.node, opened.fs.read_ahead(), self._where)

    async def _guest(self) -> GuestRead | None:
        disk_set = self.disk_set
        if disk_set is None:
            return None
        try:
            boots = await default_runner().run(_disk_boots, disk_set.sync)
            volumes = await disk_set.volumes()
            mounts = await disk_set.mounts()
        except fi.FsInspectError as exc:
            raise sdk_error(exc, self._where) from exc
        unknown = next(
            (unreadable(p.why) for p in mounts.problems if isinstance(p, fi.MountsProblem.GuestUnknown)), None
        )
        systems: tuple[fi.GuestOs, ...] = ()
        if unknown is None:
            try:
                found = await disk_set.guest()
            except fi.FsInspectError as exc:
                raise sdk_error(exc, self._where) from exc
            systems = tuple(dict.fromkeys(s.os for s in found.systems))
        volume_disks = frozenset(x.disk for v in volumes if v.fs_kind is not None for x in v.disk_extents)
        return GuestRead(boots, systems, volume_disks, tuple(mounts.mounts), unknown)

    async def aclose(self) -> None:
        """Close the volumes opened, those still opening included, then the disk set once
        its listing in flight, if any, ends."""
        volumes = await self.volumes.settle_all()
        self.volumes.invalidate()
        for volume in volumes.values():
            if isinstance(volume, GuestVolume):
                await volume.aclose()
        await self.catalog.close(_nothing)
        await self.guest.close(_nothing)
        if self.disk_set is not None:
            await self.disk_set.aclose()


async def _nothing(_: object) -> None:
    """Releases a value that holds nothing to release."""


@dataclasses.dataclass(frozen=True, slots=True)
class _Failure:
    """A definite failure to read the disks, kept: each ``error()`` is a new exception of
    its type, message and ``ref``, raised ``from`` the same cause."""

    kind: type[ApmRepoError]
    message: str
    ref: str | None
    cause: BaseException | None

    def error(self) -> ApmRepoError:
        error = self.kind(self.message, ref=self.ref)
        error.__cause__ = self.cause
        return error


def _definite(exc: fi.FsInspectError, where: str) -> _Failure:
    """``exc``, failing to read the disks, as the failure to keep: raised as the SDK's error
    from ``exc`` unless definite."""
    error = sdk_error(exc, where)
    if not isinstance(error, ApmRepoError) or not error.nature.definite:
        raise error from exc
    return _Failure(type(error), error.safe_message, error.ref, exc)


_cache_budget_set = False


def _share_cache_budget() -> None:
    """Caps fs-inspect's caches at ``CACHE_BUDGET``, once per process; without a cap, each
    of its caches only has its own limit, whatever the number of volumes open."""
    global _cache_budget_set
    if not _cache_budget_set:
        fi.set_cache_budget(CACHE_BUDGET)
        _cache_budget_set = True


class VersionVolumes:
    """Every disk of one version opened as one fs-inspect disk set, so volumes spanning disks
    (LVM, md, LDM, ZFS) are found, and their catalog. The set and its catalog are each opened
    on first need and kept, what cannot be read in them included, as is a definite failure
    to read them (``Nature.definite``); any other error is raised, and the next call tries
    again. ``close`` waits for the calls under way, then releases them; it is
    the last call."""

    def __init__(self, open_disks: OpenDisks, *, where: str, scratch_dir: str | os.PathLike[str] | None = None) -> None:
        """
        Args:
            open_disks: The version's disks, in order; called on the first use.
            where: The version's path, for error messages.
            scratch_dir: Where fs-inspect keeps the temporary files of replaying a
                crash-consistent volume's log, in proportion to the log
                (``fs_inspect.OpenOptions.scratch_dir``); ``None``: the system's temporary
                directory. A full one fails as a full disk (``fs_inspect.NoSpaceError``).
        """
        self._open_disks = open_disks
        self._where = where
        self._scratch_dir = scratch_dir
        self._opening: AsyncOnce[_Opening | _Failure] = AsyncOnce(self._open)
        self._closed = False
        self._leases = 0
        self._idle = asyncio.Event()
        self._idle.set()

    async def _open(self) -> _Opening | _Failure:
        disks = await self._open_disks()
        loop = asyncio.get_running_loop()
        specs = [
            fi.DiskSpec.absent(_absent(content))
            if isinstance(content, DiskProblem)
            else fi.DiskSpec.source(disk_source(content, loop)).raw()
            for content in disks
        ]
        absent = tuple((place, d) for place, d in enumerate(disks) if isinstance(d, DiskProblem))
        if not any(not isinstance(content, DiskProblem) and content.size for content in disks):
            return _Opening(None, absent, self._where)
        _share_cache_budget()
        try:
            disk_set = await AsyncDiskSet.open(specs, fi.OpenOptions(scratch_dir=self._scratch_dir))
        except fi.FsInspectError as exc:
            return _definite(exc, self._where)
        return _Opening(disk_set, absent, self._where)

    @contextlib.asynccontextmanager
    async def _lease(self) -> AsyncIterator[_Opening | _Failure]:
        """The opening of the disks, or the definite failure opening them, kept open until
        the lease ends: ``close`` waits for every lease.

        Raises:
            RuntimeError: It is closed.
        """
        if self._closed:
            raise RuntimeError("VersionVolumes is closed")
        self._leases += 1
        self._idle.clear()
        try:
            yield await self._opening.get()
        finally:
            self._leases -= 1
            if not self._leases:
                self._idle.set()

    @contextlib.asynccontextmanager
    async def _disks(self) -> AsyncIterator[_Opening]:
        """``_lease``, a definite failure raised."""
        async with self._lease() as opened:
            if isinstance(opened, _Failure):
                raise opened.error()
            yield opened

    async def use_disks[T](
        self, use: Callable[[AsyncDiskSet | None, VersionCatalog], Awaitable[T]]
    ) -> T | ApmRepoError:
        """What ``use`` makes of the disk set (``None`` when no disk holds any data) and its
        catalog, the set kept open until it returns; or the definite error reading them
        (their data damaged or missing).

        Raises:
            ApmRepoError: The repository failed to serve the disks; a later call tries
                again.
            RuntimeError: It is closed.
        """
        async with self._lease() as opened:
            if isinstance(opened, _Failure):
                return opened.error()
            catalog = await opened.catalog.get()
            if isinstance(catalog, _Failure):
                return catalog.error()
            return await use(opened.disk_set, catalog)

    async def catalog(self) -> VersionCatalog:
        """The version's volumes, readable or not.

        Raises:
            ApmRepoError: The disks could not be read: an error of the same type and
                message on every call when definite (their data damaged or missing), else
                (the repository failing to serve them) a later call tries again.
            RuntimeError: It is closed.
        """
        async with self._disks() as opened:
            catalog = await opened.catalog.get()
        if isinstance(catalog, _Failure):
            raise catalog.error()
        return catalog

    async def volume(self, key: str) -> GuestVolume:
        """Volume ``key`` of the catalog (``fs_inspect.CatalogVolume.id``), opened to browse
        (``fs_inspect.DiskSet.browse``) once, by the first of concurrent calls, and closed by
        ``close``.

        Raises:
            NotFoundError: No volume of the version's disks has that key.
            ApmRepoError: It cannot be read (the reason its catalog state gives), or the
                disks could not be read (as for ``catalog``); the same on every call, unless
                the repository failed to serve the disks.
            RuntimeError: It is closed.
        """
        async with self._disks() as opened:
            found = await opened.volumes.resolve(key)
        if isinstance(found, _Failure):
            raise found.error()
        return found

    async def used_ranges(self, place: int) -> list[tuple[int, int]]:
        """The ``(offset, length)`` ranges of disk ``place`` its guest file systems use,
        ascending: fs-inspect's map of the disk (``BlockClass.USED``), in which whatever
        it cannot read counts as used.

        Raises:
            ApmRepoError: The disks could not be read (as for ``catalog``), or the map
                failed.
            RuntimeError: It is closed.
        """
        async with self._disks() as opened:
            if opened.disk_set is None:
                return []  # no disk holds any data: nothing is used
            try:
                mapped = await opened.disk_set.map(place)
            except fi.FsInspectError as exc:
                raise sdk_error(exc, self._where) from exc
        return [(r.offset, r.length) for r in mapped.ranges(fi.BlockClass.USED)]

    async def guest(self) -> GuestRead | None:
        """What the disks tell of their machine (``GuestRead``), read once. ``None`` when no
        disk holds any data or reading them fails definitely
        (their data damaged or missing); no systems and no mounts when only the guest search
        fails so (``GuestRead.unknown``).

        Raises:
            ApmRepoError: The repository failed to serve the disks; a later call tries again.
            RuntimeError: It is closed.
        """
        try:
            async with self._disks() as opened:
                return await opened.guest.get()
        except ApmRepoError as exc:
            if exc.nature.definite:
                return None
            raise

    async def close(self) -> None:
        """Once the calls under way end, close the volumes opened to browse, then the disk
        set, if opened; a call after it raises ``RuntimeError``."""
        self._closed = True
        await self._idle.wait()

        async def close(opened: _Opening | _Failure) -> None:
            if isinstance(opened, _Opening):
                await opened.aclose()

        await self._opening.close(close)
