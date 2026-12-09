"""``DiskViews`` (``units/volumes.py``): a VM version's two views over a synthetic
repository whose one disk image holds no file system, and
its volumes faked in its root, walked through fs-inspect below each volume; and its disk
image opened for an export (``DeviceProvider.open_for_export``)."""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator
from pathlib import Path

import pytest

from synology_apm_repo.sdk.dedup.repository import DedupRepo
from synology_apm_repo.sdk.errors import (
    ApmRepoError,
    DataCorruptError,
    NotRestorableError,
    StorageBackendError,
)
from synology_apm_repo.sdk.storage.layout import RepoKind, RepoLayout
from synology_apm_repo.sdk.storage.local import LocalFsStore
from synology_apm_repo.sdk.units.base import (
    DirBatch,
    DiskImage,
    GuestInfo,
    Node,
    NoFileSystems,
    Page,
    TreeWalkOptions,
    VolumeContainer,
    VolumeFacts,
    WalkSkips,
)
from synology_apm_repo.sdk.units.content.used_ranges import UsedRangesContent
from synology_apm_repo.sdk.units.device import DeviceProvider
from synology_apm_repo.sdk.units.disk_read import DiskReadOptions, Unused
from synology_apm_repo.sdk.units.node_ref import canonical_ref_for
from synology_apm_repo.sdk.units.views import BackupView, BrowseView
from synology_apm_repo.sdk.units.volumes import DiskViews
from unit.sdk.device_fakes import build_vm_repo, vm_version


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncIterator[DedupRepo]:
    build_vm_repo(tmp_path)
    async with await DedupRepo.open(LocalFsStore(tmp_path), RepoLayout(kind=RepoKind.VAULT, repo_root="")) as r:
        yield r


async def test_the_root_is_the_versions_canonical_ref_in_browse_view(repo: DedupRepo) -> None:
    async with await DiskViews.create(repo, vm_version()) as provider:
        root = provider.root()
        assert root.ref == canonical_ref_for(repo, vm_version(), view=BrowseView())
        assert root.ref.view == BrowseView()
        assert not root.is_leaf


async def test_a_disk_without_a_file_system_lists_nothing_and_says_so(repo: DedupRepo) -> None:
    async with await DiskViews.create(repo, vm_version()) as provider:
        assert await provider.children(provider.root()) == Page([], (NoFileSystems(),))
        assert await provider.child_named(provider.root(), "Disk 1", human=True) is None
        (slot,) = await provider.disks()
        assert await provider.volumes_on(slot.node.ref) == []


async def test_a_disk_without_a_partition_table_or_a_volume_holds_no_data_and_tells_no_firmware(
    repo: DedupRepo,
) -> None:
    async with await DiskViews.create(repo, vm_version()) as provider:
        assert await provider.guest() == GuestInfo((), None, (), {}, None)


async def test_the_versions_disks_are_listed_once(repo: DedupRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[None] = []
    real = DeviceProvider.disks

    async def counting(self: DeviceProvider) -> object:
        calls.append(None)
        return await real(self)

    monkeypatch.setattr(DeviceProvider, "disks", counting)
    async with await DiskViews.create(repo, vm_version()) as provider:
        first = await provider.disks()
        assert await provider.disks() is first
        assert [slot.place for slot in first] == [0]
    assert len(calls) == 1


async def test_its_backup_view_is_its_device_provider(repo: DedupRepo) -> None:
    async with await DiskViews.create(repo, vm_version()) as provider:
        backup = provider.backup
        assert isinstance(backup, DeviceProvider)
        assert backup.root().ref == provider.root().ref.in_view(BackupView())


async def test_closing_closes_its_device_provider(repo: DedupRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    closed: list[None] = []
    real = DeviceProvider.close

    async def counting(self: DeviceProvider) -> None:
        closed.append(None)
        await real(self)

    monkeypatch.setattr(DeviceProvider, "close", counting)
    provider = await DiskViews.create(repo, vm_version())
    await provider.children(provider.root())
    await provider.close()
    assert len(closed) == 1


def _volume(
    provider: DiskViews, key: str, *disks: DiskImage, container: VolumeContainer | None = None, name: str = ""
) -> Node:
    facts = VolumeFacts(key=key, fs="ext4", disks=disks, container=container)
    return Node(ref=provider.root().ref.child(key), name=name or key, is_leaf=False, of=facts)


@pytest.fixture
async def provider(repo: DedupRepo, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[DiskViews]:
    """The version's ``DiskViews``, its root holding ``boot`` (on the version's one disk),
    ``data`` (a volume group spanning it and a second disk) and ``home`` (on the second
    disk alone, its key ``p3``), in that order."""
    async with await DiskViews.create(repo, vm_version()) as provider:
        (slot,) = await provider.disks()
        other = DiskImage("Disk 2", slot.node.ref.in_view(BackupView()).child("other"))
        volumes = [
            _volume(provider, "boot", slot.image),
            _volume(provider, "data", slot.image, other, container=VolumeContainer("lvm", "vg0")),
            _volume(provider, "p3", other, name="home"),
        ]

        async def listed() -> Page:
            return Page(volumes)

        monkeypatch.setattr(provider, "volumes", listed)
        yield provider


async def test_the_volumes_on_an_image_are_those_naming_it_in_order(provider: DiskViews) -> None:
    (slot,) = await provider.disks()
    assert [v.name for v in await provider.volumes_on(slot.node.ref)] == ["boot", "data"]


async def test_a_volume_is_the_one_its_tree_names_alone_no_other_volume_listed(
    provider: DiskViews, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _volume(provider, "p3", name="home")
    asked: list[tuple[str, bool]] = []

    async def volume_named(segment: str, *, human: bool) -> Node | None:
        asked.append((segment, human))
        return home

    async def unlisted() -> Page:
        raise AssertionError("naming a volume lists none")

    monkeypatch.setattr(provider._tree, "volume_named", volume_named)
    monkeypatch.setattr(provider, "volumes", unlisted)
    assert await provider.child_named(provider.root(), "home", human=True) is home
    assert await provider.child_named(provider.root(), "p3", human=False) is home
    assert asked == [("home", True), ("p3", False)]


async def test_a_disk_image_opened_for_an_export_reads_only_its_used_blocks(repo: DedupRepo) -> None:
    async with await DiskViews.create(repo, vm_version()) as provider:
        (slot,) = await provider.disks()
        size = slot.node.size
        assert size is not None

        read = await provider.backup.open_for_export(slot.node)
        whole = await provider.backup.open_for_export(slot.node, DiskReadOptions(unused=Unused.KEEP))

        assert (read.unused, read.fallback) == (Unused.OMIT, None)
        assert isinstance(read.unit.content, UsedRangesContent)
        assert (whole.unused, whole.fallback) == (Unused.KEEP, None)
        assert not isinstance(whole.unit.content, UsedRangesContent)
        assert read.unit.ref == whole.unit.ref == slot.node.ref
        # No file system on it: what fs-inspect cannot read counts as used, so all of it reads.
        assert await read.unit.content.read(0, size) == await whole.unit.content.read(0, size)


async def test_a_disk_whose_map_fails_definitely_is_read_whole_and_says_why(
    repo: DedupRepo, monkeypatch: pytest.MonkeyPatch
) -> None:
    from synology_apm_repo.sdk.units.content.guestfs import _volumes as guestfs_volumes

    failure = DataCorruptError("the partition table is damaged")

    async def failing(self: object, place: int) -> list[tuple[int, int]]:
        raise failure

    monkeypatch.setattr(guestfs_volumes.VersionVolumes, "used_ranges", failing)
    async with await DiskViews.create(repo, vm_version()) as provider:
        (slot,) = await provider.disks()

        read = await provider.backup.open_for_export(slot.node)

        assert (read.unused, read.fallback) == (Unused.KEEP, failure)
        assert not isinstance(read.unit.content, UsedRangesContent)


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(StorageBackendError("the store went away"), id="storage"),
        pytest.param(NotRestorableError("not definite"), id="not_definite"),
    ],
)
async def test_a_disk_whose_map_fails_for_a_reason_that_is_not_definite_fails_the_open(
    repo: DedupRepo, monkeypatch: pytest.MonkeyPatch, failure: ApmRepoError
) -> None:
    from synology_apm_repo.sdk.units.content.guestfs import _volumes as guestfs_volumes

    async def failing(self: object, place: int) -> list[tuple[int, int]]:
        raise failure

    monkeypatch.setattr(guestfs_volumes.VersionVolumes, "used_ranges", failing)
    async with await DiskViews.create(repo, vm_version()) as provider:
        (slot,) = await provider.disks()

        with pytest.raises(type(failure)) as raised:
            await provider.backup.open_for_export(slot.node)

        assert raised.value is failure


async def test_a_node_that_is_not_a_disk_image_opens_as_its_unit(repo: DedupRepo) -> None:
    async with await DiskViews.create(repo, vm_version()) as provider:
        with pytest.raises(NotRestorableError, match="is not a restorable unit"):
            await provider.backup.open_for_export(provider.backup.root())


async def test_a_walk_lists_the_volumes_and_walks_each_one_through_fs_inspect(
    provider: DiskViews, monkeypatch: pytest.MonkeyPatch
) -> None:
    walked: list[tuple[str, int, int | None]] = []

    async def walk(node: Node, depth: int, max_depth: int | None, skips: WalkSkips) -> AsyncGenerator[DirBatch, None]:
        walked.append((node.name, depth, max_depth))
        yield DirBatch(node, depth, [])

    monkeypatch.setattr(provider._tree, "walk", walk)

    batches = [batch async for batch in provider.walk(provider.root(), TreeWalkOptions(max_depth=3))]

    assert [(batch.dir.name, batch.depth) for batch in batches] == [
        ("Volumes", 0),
        ("boot", 1),
        ("data", 1),
        ("home", 1),
    ]
    assert walked == [("boot", 1, 3), ("data", 1, 3), ("home", 1, 3)]
