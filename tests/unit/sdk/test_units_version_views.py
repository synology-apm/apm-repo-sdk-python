"""``VersionViews`` (``units/version_views.py``): the views of a VM version over a
synthetic repository whose one disk image holds no file system, its volumes faked in the
``DiskViews`` root, and an FS version's single view; where ``locate`` lands a ref, and
how ``ViewSwitch`` switches."""

from __future__ import annotations

import dataclasses
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

import synology_apm_repo.sdk.units.dispatch as dispatch_module
import synology_apm_repo.sdk.units.version_views as version_views_module
from support.model_factories import make_version
from support.refs import browse_ref, human_ref
from synology_apm_repo.sdk.catalog.version import Version
from synology_apm_repo.sdk.dedup.repository import DedupRepo
from synology_apm_repo.sdk.errors import InvalidArgumentError, NotFoundError
from synology_apm_repo.sdk.storage.layout import RepoKind, RepoLayout
from synology_apm_repo.sdk.storage.local import LocalFsStore
from synology_apm_repo.sdk.units.base import DiskImage, Node, Page, VolumeContainer, VolumeFacts
from synology_apm_repo.sdk.units.device import DeviceProvider
from synology_apm_repo.sdk.units.fs import FsProvider
from synology_apm_repo.sdk.units.node_ref import NodeRef, RefKind
from synology_apm_repo.sdk.units.other_view import BackupItemMatch, DiskImageMatch, VolumePathMatch
from synology_apm_repo.sdk.units.resolve import find_path_with_pages
from synology_apm_repo.sdk.units.saas.stream import SaasStreamCache
from synology_apm_repo.sdk.units.unit_provider import ClosableUnitProvider
from synology_apm_repo.sdk.units.version_views import (
    DiskVersionViews,
    Elsewhere,
    ItemVersionViews,
    Located,
    Location,
    Missing,
    VersionViews,
    ViewSwitch,
)
from synology_apm_repo.sdk.units.views import BackupView, BrowseView, ObjectIndexView
from synology_apm_repo.sdk.units.volumes import DiskViews
from unit.sdk.device_fakes import build_vm_repo, vm_version


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncIterator[DedupRepo]:
    build_vm_repo(tmp_path)
    async with await DedupRepo.open(LocalFsStore(tmp_path), RepoLayout(kind=RepoKind.VAULT, repo_root="")) as r:
        yield r


def _views(repo: DedupRepo, version: Version) -> VersionViews:
    return VersionViews.of(repo, version, SaasStreamCache(repo))


async def _disks(views: VersionViews) -> DiskViews:
    opened = await views.provider(BrowseView())
    assert isinstance(opened, DiskViews)
    return opened


def _volume(disks: DiskViews, name: str, *images: DiskImage, container: VolumeContainer | None = None) -> Node:
    facts = VolumeFacts(key=name, fs="ext4", disks=images, container=container)
    return Node(ref=disks.root().ref.child(name), name=name, is_leaf=False, of=facts)


@pytest.fixture
async def views(repo: DedupRepo, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[VersionViews]:
    """The VM version's views, its volumes ``boot`` (on the version's one disk) and ``data``
    (a volume group spanning it and a second disk), in that order."""
    async with _views(repo, vm_version()) as views:
        disks = await _disks(views)
        (slot,) = await disks.disks()
        other = DiskImage("Disk 2", slot.node.ref.in_view(BackupView()).child("other"))
        volumes = [
            _volume(disks, "boot", slot.image),
            _volume(disks, "data", slot.image, other, container=VolumeContainer("lvm", "vg0")),
        ]

        async def listed() -> Page:
            return Page(volumes)

        async def named(segment: str, *, human: bool) -> Node | None:
            return next((v for v in volumes if (v.name if human else v.ref.segments[-1]) == segment), None)

        monkeypatch.setattr(disks, "volumes", listed)
        monkeypatch.setattr(disks._tree, "volume_named", named)
        yield views


# -- the views and their providers ----------------------------------------------


async def test_a_version_of_disks_reads_its_volumes_and_its_backup_items(repo: DedupRepo) -> None:
    async with _views(repo, vm_version()) as views:
        assert isinstance(views, DiskVersionViews)
        assert views.views == (BrowseView(), BackupView())
        assert isinstance(views.other, ViewSwitch)
        disks = await _disks(views)
        backup = await views.provider(BackupView())
        assert isinstance(backup, DeviceProvider)
        assert backup is disks.backup
        assert await views.provider(BrowseView()) is disks
        assert views.provider_for(disks.root().ref) is disks
        assert views.provider_for(backup.root().ref) is backup


async def test_an_fs_version_reads_the_same_in_both_views(repo: DedupRepo) -> None:
    async with _views(repo, make_version(target_type="FS")) as views:
        assert isinstance(views, ItemVersionViews)
        assert views.views == (BrowseView(),)
        assert views.other is None
        browse = await views.provider(BrowseView())
        assert isinstance(browse, FsProvider)
        assert await views.provider(BackupView()) is browse
        assert views.provider_for(browse.root().ref.in_view(BackupView())) is browse


async def test_a_saas_version_also_reads_as_its_object_index(repo: DedupRepo) -> None:
    async with _views(repo, make_version(target_type="M365")) as views:
        assert views.views == (BrowseView(), ObjectIndexView())
        assert views.other is None


async def test_provider_for_a_view_never_opened_is_refused(repo: DedupRepo) -> None:
    async with _views(repo, make_version(target_type="FS")) as views:
        with pytest.raises(RuntimeError, match="never opened"):
            views.provider_for(browse_ref("", "c", "w", "v"))


@pytest.mark.parametrize("target_type", ["VM", "PC", "PS", "FS"])
async def test_an_object_index_view_of_a_non_saas_version_is_refused(repo: DedupRepo, target_type: str) -> None:
    async with _views(repo, make_version(target_type=target_type)) as views:
        with pytest.raises(InvalidArgumentError, match=f"a {target_type} version has no object index"):
            await views.provider(ObjectIndexView())


async def test_closing_closes_what_it_opened_and_opens_nothing_after(
    repo: DedupRepo, monkeypatch: pytest.MonkeyPatch
) -> None:
    closed: list[None] = []
    real = DeviceProvider.close

    async def counting(self: DeviceProvider) -> None:
        closed.append(None)
        await real(self)

    monkeypatch.setattr(DeviceProvider, "close", counting)
    views = _views(repo, vm_version())
    await views.provider(BackupView())
    await views.close()
    await views.close()
    assert len(closed) == 1
    with pytest.raises(RuntimeError, match="closed"):
        await views.provider(BrowseView())
    with pytest.raises(RuntimeError, match="closed"):
        views.provider_for(browse_ref("", "c", "w", "v"))


# -- counterpart -------------------------------------------------------------------


async def _counterpart(views: VersionViews, ref: NodeRef) -> NodeRef:
    """Where the node ``ref`` names (or, when none, a node faked with that ref) is in the
    other view."""
    switch = views.other
    assert switch is not None
    location = await views.locate(ref.view, ref)
    node = location.node if isinstance(location, Located) else Node(ref=ref, name="x", is_leaf=False)
    return await switch.counterpart(Located(views, node))


class TestCounterpart:
    async def test_a_disk_image_stands_for_the_first_volume_on_it(self, views: VersionViews) -> None:
        disks = await _disks(views)
        (slot,) = await disks.disks()
        assert await _counterpart(views, slot.node.ref) == disks.root().ref.child("boot")

    @pytest.mark.parametrize("below", [("boot",), ("boot", "grub", "grub.cfg")], ids=["volume", "inside"])
    async def test_a_volume_on_one_disk_or_anything_in_it_stands_for_its_image(
        self, views: VersionViews, below: tuple[str, ...]
    ) -> None:
        disks = await _disks(views)
        (slot,) = await disks.disks()
        assert await _counterpart(views, disks.root().ref.child(*below)) == slot.node.ref

    @pytest.mark.parametrize("below", [("data", "srv"), ("missing",), ()], ids=["spanning", "nothing", "version"])
    async def test_anything_else_in_the_volumes_stands_for_the_backup_items(
        self, views: VersionViews, below: tuple[str, ...]
    ) -> None:
        disks = await _disks(views)
        assert await _counterpart(views, disks.root().ref.child(*below)) == disks.backup.root().ref

    @pytest.mark.parametrize("below", [("host", "vm.vmx"), ()], ids=["another-item", "version"])
    async def test_anything_else_in_the_backup_items_stands_for_the_volumes(
        self, views: VersionViews, below: tuple[str, ...]
    ) -> None:
        disks = await _disks(views)
        assert await _counterpart(views, disks.backup.root().ref.child(*below)) == disks.root().ref

    async def test_a_place_of_other_views_is_refused(self, views: VersionViews, repo: DedupRepo) -> None:
        switch = views.other
        assert switch is not None
        async with _views(repo, vm_version()) as others:
            root = (await _disks(others)).root()
            with pytest.raises(InvalidArgumentError):
                await switch.counterpart(Located(others, root))

    def test_a_switch_goes_to_the_other_view(self, views: VersionViews) -> None:
        switch = views.other
        assert switch is not None
        assert switch.views == (BrowseView(), BackupView())
        assert switch.other(BrowseView()) == BackupView()
        assert switch.other(BackupView()) == BrowseView()
        with pytest.raises(InvalidArgumentError):
            switch.other(ObjectIndexView())


async def test_with_no_volume_on_the_disks_everything_stands_for_the_other_views_root(repo: DedupRepo) -> None:
    async with _views(repo, vm_version()) as views:
        disks = await _disks(views)
        (slot,) = await disks.disks()
        assert await _counterpart(views, disks.root().ref.child("C", "Users")) == disks.backup.root().ref
        assert await _counterpart(views, slot.node.ref) == disks.root().ref


# -- locate ------------------------------------------------------------------------


async def test_locate_lands_on_the_node_a_ref_names(views: VersionViews) -> None:
    disks = await _disks(views)
    version = disks.root().ref
    location = await views.locate(BrowseView(), version.child("boot"))
    assert isinstance(location, Located)
    assert location.node.name == "boot"
    assert location.provider is disks
    human = human_ref("", "c", "w", "v", "boot")
    assert await views.locate(BrowseView(), human) == location
    assert await views.locate(BrowseView(), version) == Located(views, disks.root())


async def test_locate_reads_the_ref_in_the_view_given(views: VersionViews) -> None:
    disks = await _disks(views)
    (slot,) = await disks.disks()
    location = await views.locate(BackupView(), slot.node.ref.in_view(BrowseView()))
    assert location == Located(views, slot.node)
    assert location.provider is disks.backup


async def test_locate_names_a_disk_image_and_its_volumes(views: VersionViews) -> None:
    disks = await _disks(views)
    (slot,) = await disks.disks()
    version = disks.root().ref
    given = version.child(*slot.node.ref.extra_segments)
    match = DiskImageMatch(slot.node.ref, version, (version.child("boot"), version.child("data")))
    assert await views.locate(BrowseView(), given) == Elsewhere(match)


async def test_locate_names_a_disk_images_volumes_by_name_in_a_human_ref(views: VersionViews) -> None:
    disks = await _disks(views)
    (slot,) = await disks.disks()
    path = await find_path_with_pages(disks.backup, slot.node.ref)
    assert path is not None
    human = human_ref("", "c", "w", "v")
    location = await views.locate(BrowseView(), human.child(*(n.name for n in path.chain[1:])))
    assert isinstance(location, Elsewhere)
    assert isinstance(location.match, DiskImageMatch)
    assert location.match.volumes == (human.child("boot"), human.child("data"))


async def test_locate_names_a_place_in_the_volumes(views: VersionViews) -> None:
    version = (await _disks(views)).root().ref
    assert isinstance(await views.locate(BackupView(), version.child("boot", "grub")), Missing)
    location = await views.locate(BackupView(), version.child("data"))
    assert location == Elsewhere(VolumePathMatch(version.child("data"), version.in_view(BackupView())))


async def test_locate_says_where_a_ref_naming_nothing_stops(views: VersionViews) -> None:
    version = (await _disks(views)).root().ref
    location = await views.locate(BrowseView(), version.child("missing", "deeper"))
    assert isinstance(location, Missing)
    assert isinstance(location.error, NotFoundError)
    assert '"missing"' in str(location.error)


async def test_locate_refuses_a_raw_ref_or_a_canonical_ref_of_another_version(views: VersionViews) -> None:
    version = (await _disks(views)).root().ref
    other = dataclasses.replace(version, segments=(*version.segments[:2], "ver:another", "boot"))
    raw = dataclasses.replace(version, kind=RefKind.RAW)
    for ref in (other, raw):
        with pytest.raises(InvalidArgumentError):
            await views.locate(BrowseView(), ref)


async def test_locate_reads_through_the_providers_already_open(
    views: VersionViews, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[ClosableUnitProvider] = []
    real = dispatch_module.provider_for

    async def counting(repo: DedupRepo, version: Version) -> ClosableUnitProvider:
        provider = await real(repo, version)
        opened.append(provider)
        return provider

    monkeypatch.setattr(version_views_module, "provider_for", counting)
    monkeypatch.setattr(DiskViews, "create", _refuse)
    disks = await _disks(views)
    (slot,) = await disks.disks()
    version = disks.root().ref
    results: list[Location] = [
        await views.locate(BrowseView(), version.child(*slot.node.ref.extra_segments)),
        await views.locate(BackupView(), version.child("boot")),
    ]
    assert all(isinstance(r, Elsewhere) for r in results)
    assert opened == []


async def _refuse(*_args: object) -> DiskViews:
    raise AssertionError("opened again")


# -- the matches ---------------------------------------------------------------------


_VERSION = human_ref("repo", "Source", "Workload", "Version")


def test_each_match_says_where_to_go() -> None:
    image = _VERSION.child("host", "disk.img").in_view(BackupView())
    assert DiskImageMatch(image, _VERSION).found == image
    item = _VERSION.child("host", "vm.vmx").in_view(BackupView())
    assert BackupItemMatch(item, _VERSION).found == item
    place = _VERSION.child("C", "Users")
    assert VolumePathMatch(place, _VERSION.in_view(BackupView())).found == place
