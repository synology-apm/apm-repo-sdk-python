"""``DiskViews`` (``units/volumes.py``) when its one disk's content fails: the disk is
``support.disk_images.two_volumes()`` (volumes ``alpha`` and ``beta``), and a fault covers
``beta``'s bytes, or the whole disk. A fault the data states (missing, damaged, in a form
not read here) leaves only what it covers unreadable, every volume keeping its key; a
failing store fails the listing, and the same views read again once it recovers. A folder
export of the version says what it could not write."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from support.disk_images import TWO_VOLUMES_KEYS, TWO_VOLUMES_RANGES, MemoryContent, two_volumes
from synology_apm_repo.sdk.api.export_tree import (
    Overwrite,
    ReadyTree,
    TreeExport,
    plan_tree_export,
    preflight_tree,
    run_tree_export,
)
from synology_apm_repo.sdk.dedup.repository import DedupRepo
from synology_apm_repo.sdk.errors import (
    ApmRepoError,
    DataCorruptError,
    DataMissingError,
    Nature,
    StorageBackendError,
    UnsupportedDataFormatError,
)
from synology_apm_repo.sdk.storage.layout import RepoKind, RepoLayout
from synology_apm_repo.sdk.storage.local import LocalFsStore
from synology_apm_repo.sdk.units.base import (
    READABLE,
    ContentSource,
    DiskImage,
    DiskProblem,
    DiskUnreadable,
    Node,
    Unavailable,
    Unreadable,
    VolumeFacts,
    VolumeReadable,
)
from synology_apm_repo.sdk.units.device import DiskSlot
from synology_apm_repo.sdk.units.volumes import DiskViews
from unit.sdk.device_fakes import build_vm_repo, vm_version

_ALPHA, _BETA = TWO_VOLUMES_KEYS
_BETA_BYTES = TWO_VOLUMES_RANGES[1]

#: What a volume of the ext4 image holds at its top.
_TOP = {"acl", "dangling", "dev", "dir", "empty", "empty dir", "fast-link", "flags", "large.bin"}


@pytest.fixture
def disk() -> MemoryContent:
    """The version's one disk, faultless until a test sets a fault."""
    return MemoryContent(two_volumes())


@pytest.fixture
async def views(tmp_path: Path, disk: MemoryContent, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[DiskViews]:
    """A VM version's views whose one disk image reads ``disk``."""
    build_vm_repo(tmp_path / "repo")
    layout = RepoLayout(kind=RepoKind.VAULT, repo_root="")
    async with (
        await DedupRepo.open(LocalFsStore(tmp_path / "repo"), layout) as repo,
        await DiskViews.create(repo, vm_version()) as views,
    ):

        async def contents(slots: list[DiskSlot]) -> list[ContentSource | DiskProblem]:
            assert len(slots) == 1
            return [disk]

        monkeypatch.setattr(views.backup, "disk_contents", contents)
        yield views


async def _volumes(views: DiskViews) -> dict[str, Node]:
    """The version's volumes by key, in order; the root says nothing is left out."""
    page = await views.children(views.root())
    assert page.notes == ()
    return {v.ref.segments[-1]: v for v in page.nodes}


async def _top(views: DiskViews, volume: Node) -> set[str]:
    return {n.name for n in (await views.children(volume)).nodes}


async def test_without_a_fault_both_volumes_read_under_their_keys(views: DiskViews) -> None:
    volumes = await _volumes(views)
    assert list(volumes) == [_ALPHA, _BETA]
    for key, volume in volumes.items():
        assert volume.ref == views.root().ref.child(key)
        assert volume.access == READABLE
        assert isinstance(volume.of, VolumeFacts) and volume.of.state == VolumeReadable()
        assert await _top(views, volume) >= _TOP
    assert [v.name for v in volumes.values()] == ["alpha", "beta"]


@pytest.mark.parametrize(
    ("error", "why"),
    [
        (DataMissingError, Unreadable.DATA_MISSING),
        (DataCorruptError, Unreadable.DAMAGED),
        (UnsupportedDataFormatError, Unreadable.UNSUPPORTED),
    ],
    ids=["data-missing", "corrupt", "unsupported"],
)
async def test_a_fault_in_one_volume_leaves_only_it_unreadable_under_its_key(
    views: DiskViews, disk: MemoryContent, error: type[ApmRepoError], why: Unreadable
) -> None:
    disk.fault = (_BETA_BYTES, error)
    volumes = await _volumes(views)
    assert list(volumes) == [_ALPHA, _BETA]
    alpha, beta = volumes.values()
    assert beta.ref == views.root().ref.child(_BETA)
    assert (beta.is_leaf, beta.access) == (True, Unavailable(why))
    assert isinstance(beta.of, VolumeFacts) and beta.of.state == why
    assert await _top(views, beta) == set()
    # The other volume reads as if nothing happened.
    assert alpha.access == READABLE
    assert await _top(views, alpha) >= _TOP
    # The answer is the data's: kept, not read again.
    reads = disk.reads
    assert await _volumes(views) == volumes
    assert disk.reads == reads


async def test_an_image_ending_short_of_its_size_is_missing_the_rest(views: DiskViews, disk: MemoryContent) -> None:
    disk.ends_at = _BETA_BYTES.start
    volumes = await _volumes(views)
    assert list(volumes) == [_ALPHA, _BETA]
    assert volumes[_ALPHA].access == READABLE
    assert volumes[_BETA].access == Unavailable(Unreadable.DATA_MISSING)


async def test_a_failing_store_fails_the_listing_and_the_same_views_read_again_once_it_recovers(
    views: DiskViews, disk: MemoryContent
) -> None:
    disk.fault = (_BETA_BYTES, StorageBackendError)
    for _ in range(2):  # not kept: each listing reads again, and fails again
        with pytest.raises(ApmRepoError, match="fail as told") as raised:
            await views.children(views.root())
        assert raised.value.nature is Nature.IO

    disk.fault = None
    volumes = await _volumes(views)
    assert list(volumes) == [_ALPHA, _BETA]
    assert all(v.access == READABLE for v in volumes.values())
    assert await _top(views, volumes[_BETA]) >= _TOP


async def _export(views: DiskViews, output: Path) -> TreeExport:
    """The version's folder exported to ``output``."""
    plan = await plan_tree_export(views, views.root(), output)
    ready = preflight_tree(plan, overwrite=Overwrite.REFUSE)
    assert isinstance(ready, ReadyTree)
    return await run_tree_export(views, ready)


async def test_a_folder_export_skips_the_unreadable_volume_saying_why(
    views: DiskViews, disk: MemoryContent, tmp_path: Path
) -> None:
    disk.fault = (_BETA_BYTES, DataMissingError)
    done = await _export(views, tmp_path / "out")
    skipped = {s.relative: s.access for s in done.skipped}
    assert skipped["beta"] == Unavailable(Unreadable.DATA_MISSING)
    assert not any(s.startswith("beta/") for s in skipped)
    assert (tmp_path / "out" / "alpha" / "small.txt").read_bytes() == b"small\n"
    assert not (tmp_path / "out" / "beta").exists()


async def test_a_folder_export_of_a_disk_that_cannot_be_read_is_incomplete(
    views: DiskViews, disk: MemoryContent, tmp_path: Path
) -> None:
    disk.fault = (range(len(two_volumes())), DataMissingError)
    done = await _export(views, tmp_path / "out")
    (slot,) = await views.disks()
    assert (done.exported, done.skipped) == ([], [])
    assert [(i.relative, i.reason, i.left_out) for i in done.incomplete] == [
        ("", DiskUnreadable(DiskImage(slot.node.name, slot.node.ref), DiskProblem.DATA_MISSING), True)
    ]
