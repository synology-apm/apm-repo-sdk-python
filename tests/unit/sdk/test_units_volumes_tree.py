"""``VolumeTree`` (``units/volumes_tree.py``) over the committed ``tiny_*`` disk images
(``support.disk_images``): a version's volumes and their folders, ref resolution by
name, a file's content and the states fs-inspect reports."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import traceback
import uuid
from collections.abc import AsyncIterator, Awaitable, Buffer, Callable, Sequence
from pathlib import Path
from typing import Any, Self, cast, override

import fs_inspect
import fs_inspect.aio
import pytest

from support.disk_images import (
    EFI_SYSTEM,
    HELLO,
    NESTED,
    MemoryContent,
    RandomAccessMemoryContent,
    gpt_disk,
    image,
    pattern,
    two_volumes,
)
from support.fakes import faithful_to
from synology_apm_repo.sdk.dedup import range_export
from synology_apm_repo.sdk.dedup.export_sink import ExportWriter, SinkCaps, WorkerTarget
from synology_apm_repo.sdk.errors import (
    DataCorruptError,
    DataMissingError,
    InvalidArgumentError,
    NotFoundError,
    NotRestorableError,
    StorageBackendError,
)
from synology_apm_repo.sdk.export import ExportContext, ExportOptions, ExportTuning, Holes, MetadataFacet
from synology_apm_repo.sdk.presentation.wording import unavailable_text
from synology_apm_repo.sdk.units import volumes_tree
from synology_apm_repo.sdk.units.base import (
    READABLE,
    ContentSource,
    DiskImage,
    DiskLayout,
    DiskProblem,
    DiskUnreadable,
    Firmware,
    GuestInfo,
    GuestOs,
    Lack,
    Link,
    Node,
    NoFileSystems,
    Page,
    PartitionScheme,
    RandomAccessContent,
    RestorableUnit,
    SkippedMetadata,
    SupportsNamedChildren,
    Unavailable,
    UnitKind,
    Unreadable,
    VolumeFacts,
    WalkSkips,
)
from synology_apm_repo.sdk.units.content.guestfs import FolderCache
from synology_apm_repo.sdk.units.content.guestfs import _source as guestfs_source
from synology_apm_repo.sdk.units.content.guestfs import _volumes as guestfs_volumes
from synology_apm_repo.sdk.units.device import DiskSlot
from synology_apm_repo.sdk.units.node_ref import NodeRef, RefKind
from synology_apm_repo.sdk.units.resolve import find_node
from synology_apm_repo.sdk.units.unit_provider import UnitProvider
from synology_apm_repo.sdk.units.views import BackupView, BrowseView
from synology_apm_repo.sdk.units.volumes_tree import GuestNode, VolumeTree

_VERSION = NodeRef("repo", ("cat:1", "wl:2", "ver:v1"), RefKind.CANONICAL, view=BrowseView())


_ROOT = Node(ref=_VERSION, name="root", is_leaf=False)


@faithful_to(ContentSource)
class _ReadOnce(MemoryContent):
    """A disk whose ``once()`` is another ``_ReadOnce`` over the same bytes, so the reads
    made through it are counted apart (``reads``)."""

    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self._bytes = data
        self._once: _ReadOnce | None = None

    @override
    def once(self) -> Self:
        if self._once is None:
            self._once = _ReadOnce(self._bytes)
        return cast("Self", self._once)


@faithful_to(UnitProvider, SupportsNamedChildren)
class _Provider(UnitProvider):
    """A provider whose root lists the tree's volumes."""

    def __init__(self, tree: VolumeTree) -> None:
        self.tree = tree

    def root(self) -> Node:
        return _ROOT

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        if node is _ROOT:
            page = await self.tree.volumes()
            return Page(page.nodes[offset : offset + limit if limit is not None else None], page.notes)
        return await self.tree.children(node, offset=offset, limit=limit)

    async def _open(self, node: Node) -> RestorableUnit:
        return await self.tree.open(node)

    async def child_named(self, node: Node, segment: str, *, human: bool) -> Node | None:
        if node is _ROOT:
            volumes = (await self.children(node)).nodes
            return next((n for n in volumes if (n.name if human else n.ref.segments[-1]) == segment), None)
        return await self.tree.child_named(node, segment)


@faithful_to(ExportWriter)
class _Writer:
    """Records ``write_at`` and ``write_zero`` calls."""

    preallocated = False

    def __init__(self) -> None:
        self.writes: list[tuple[int, bytes]] = []
        self.zeroed: list[tuple[int, int]] = []

    @property
    def caps(self) -> SinkCaps:
        return SinkCaps()

    async def write_at(self, offset: int, data: bytes | memoryview) -> None:
        self.writes.append((offset, bytes(data)))

    async def write_zero(self, offset: int, length: int) -> None:
        self.zeroed.append((offset, length))

    def worker_target(self) -> WorkerTarget | None:
        return None

    def note_worker_write(self) -> None:
        raise AssertionError("not used")


def _image_of(place: int) -> DiskImage:
    """Disk image ``place`` as a volume's facts name it."""
    return DiskSlot(place, _image(place)).image


def _image(place: int) -> Node:
    """Disk image ``place``'s backup item."""
    name = f"Disk {place + 1}"
    return Node(ref=_VERSION.in_view(BackupView()).child(name), name=name, is_leaf=True, kind=UnitKind.DISK_IMAGE)


async def _open(*contents: ContentSource | DiskProblem) -> AsyncIterator[_Provider]:
    """A tree over disks ``contents`` (a ``DiskProblem`` for one that cannot be read)."""

    async def slots() -> Sequence[DiskSlot]:
        return [DiskSlot(place, _image(place)) for place in range(len(contents))]

    async def disks() -> Sequence[ContentSource | DiskProblem]:
        return contents

    tree = VolumeTree(_VERSION, slots, disks)
    try:
        yield _Provider(tree)
    finally:
        await tree.close()


@pytest.fixture
async def ext4() -> AsyncIterator[_Provider]:
    async for provider in _open(MemoryContent(image("tiny_ext4.raw.tar.gz"))):
        yield provider


@pytest.fixture
def listings(monkeypatch: pytest.MonkeyPatch) -> list[fs_inspect.NodeId]:
    """Every folder a guest file system is asked to list, in order."""
    listed: list[fs_inspect.NodeId] = []
    real = fs_inspect.aio.AsyncFs.dir

    def counting_dir(self: fs_inspect.aio.AsyncFs, folder: fs_inspect.NodeId, *args: Any, **kwargs: Any) -> Any:
        listed.append(folder)
        return real(self, folder, *args, **kwargs)

    monkeypatch.setattr(fs_inspect.aio.AsyncFs, "dir", counting_dir)
    return listed


async def _path(provider: _Provider, *names: str) -> Node:
    """The node at names ``names`` below the root."""
    node = provider.root()
    for name in names:
        node = next(c for c in (await provider.children(node)).nodes if c.name == name)
    return node


async def _listed_key(disks: Callable[[], Awaitable[Sequence[ContentSource | DiskProblem]]]) -> str:
    """The key of the one volume of ``disks``, read by a catalog of their own."""
    volumes = guestfs_volumes.VersionVolumes(disks, where="/v")
    try:
        (info,) = (await volumes.catalog()).volumes
    finally:
        await volumes.close()
    return info.id


async def _volume(provider: _Provider) -> Node:
    (volume,) = (await provider.children(provider.root())).nodes
    return volume


def _causes(exc: BaseException) -> list[BaseException]:
    """``exc``'s causes, outermost first."""
    found = []
    while exc.__cause__ is not None:
        exc = exc.__cause__
        found.append(exc)
    return found


async def _ahead(provider: _Provider, volume: Node) -> fs_inspect.aio.AsyncReadAhead:
    """The read-ahead of volume ``volume``'s folders."""
    assert isinstance(volume.of, VolumeFacts)
    return (await provider.tree._volumes.volume(volume.of.key)).ahead


async def _read(provider: _Provider, node: Node) -> bytes:
    content = (await provider.unit(node)).content
    return bytes(await content.read())


class TestWalk:
    async def test_a_volumes_walk_hands_every_folder_once_as_its_listing(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)

        batches = [batch async for batch in ext4.tree.walk(volume, 0, None, WalkSkips())]

        assert (batches[0].dir, batches[0].depth) == (volume, 0)
        for batch in batches:
            assert batch.failed is None
            assert batch.entries == (await ext4.children(batch.dir)).nodes
        below = {entry.ref for batch in batches for entry in batch.entries if not entry.is_leaf}
        assert {batch.dir.ref for batch in batches} == below | {volume.ref}
        assert len(batches) == len(below) + 1

    async def test_a_skipped_folder_and_what_is_below_it_never_come(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)
        whole = [batch async for batch in ext4.tree.walk(volume, 0, None, WalkSkips())]
        first = next(entry for entry in whole[0].entries if not entry.is_leaf)
        below = {
            batch.dir.ref
            for batch in whole
            if batch.dir.ref == first.ref or str(batch.dir.ref).startswith(f"{first.ref}/")
        }

        skips = WalkSkips()
        batches = []
        async for batch in ext4.tree.walk(volume, 0, None, skips):
            if batch.dir == volume:
                skips.add(first)
            batches.append(batch)

        assert below and not below & {batch.dir.ref for batch in batches}
        assert len(batches) == len(whole) - len(below)

    async def test_a_walk_starts_at_the_depth_it_is_given_and_stops_at_max_depth(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)

        batches = [batch async for batch in ext4.tree.walk(volume, 2, 3, WalkSkips())]

        assert [(batch.dir, batch.depth) for batch in batches] == [(volume, 2)]
        assert batches[0].entries == (await ext4.children(volume)).nodes

    async def test_a_walked_file_is_read_as_a_listed_one(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)
        entries = [entry async for batch in ext4.tree.walk(volume, 0, None, WalkSkips()) for entry in batch.entries]

        hello = next(entry for entry in entries if entry.name == "hello.txt")

        assert await _read(ext4, hello) == HELLO["tiny_ext4.raw.tar.gz"]


class TestMetadata:
    async def test_a_guest_files_metadata_is_written_onto_its_export(self, ext4: _Provider, tmp_path: Path) -> None:
        hello = await _path(ext4, "TinyExt4Test", "hello.txt")
        out = tmp_path / "hello.txt"
        out.write_bytes(b"")
        os.utime(out, (0, 0))

        skipped = await ext4.tree.restore_metadata(hello, out, frozenset(MetadataFacet))

        # What this host does not take (an owner, without root) is skipped; times always are.
        assert all(isinstance(each, SkippedMetadata) for each in skipped)
        assert MetadataFacet.TIMES not in {each.facet for each in skipped}
        assert out.stat().st_mtime != 0

    async def test_a_node_of_no_volume_has_no_metadata_to_write(self, ext4: _Provider, tmp_path: Path) -> None:
        assert await ext4.tree.restore_metadata(ext4.root(), tmp_path, frozenset(MetadataFacet)) == []

    async def test_only_the_facets_asked_for_are_written(self, ext4: _Provider, tmp_path: Path) -> None:
        hello = await _path(ext4, "TinyExt4Test", "hello.txt")
        out = tmp_path / "hello.txt"
        out.write_bytes(b"")
        os.utime(out, (0, 0))

        skipped = await ext4.tree.restore_metadata(hello, out, frozenset({MetadataFacet.MODE}))

        # A Unix mode is skipped on a Windows host; the times are not written either way.
        assert {each.facet for each in skipped} <= {MetadataFacet.MODE}
        assert out.stat().st_mtime == 0

    def test_each_facet_maps_to_its_fs_inspect_flag(self) -> None:
        assert volumes_tree._meta_facets(frozenset()) == fs_inspect.MetaFacets.NONE
        assert volumes_tree._meta_facets(frozenset(MetadataFacet)) == fs_inspect.MetaFacets.ALL
        assert (
            volumes_tree._meta_facets(ExportOptions().metadata)
            == fs_inspect.MetaFacets.ALL & ~fs_inspect.MetaFacets.ACL & ~fs_inspect.MetaFacets.OWNER
        )

    async def test_names_of_one_guest_file_share_a_link_key_and_folders_have_none(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)
        hello = await _path(ext4, "TinyExt4Test", "hello.txt")

        assert ext4.tree.link_key(hello) == ext4.tree.link_key(dataclasses.replace(hello, name="other"))
        assert ext4.tree.link_key(volume) is None


class TestListing:
    async def test_the_root_lists_the_volumes_and_a_volume_its_folders_first(self, ext4: _Provider) -> None:
        page = await ext4.children(ext4.root())
        (volume,) = page.nodes
        assert page.notes == ()
        assert isinstance(volume.of, VolumeFacts)
        key = volume.of.key
        assert (volume.name, volume.kind, volume.ref, volume.access) == (
            "TinyExt4Test",
            None,
            _VERSION.child(key),
            READABLE,
        )
        assert volume.file_name is None
        assert volume.of == VolumeFacts(key=key, fs="ext4", label="TinyExt4Test", disks=(_image_of(0),))
        entries = (await ext4.children(volume)).nodes
        assert [(e.name, e.kind, e.is_leaf) for e in entries] == [
            ("lost+found", None, False),
            ("subdir", None, False),
            ("hello.txt", UnitKind.FILE, True),
        ]

    def test_every_fs_inspect_reason_has_the_sdks_own(self) -> None:
        assert {guestfs_volumes.unreadable(why) for why in fs_inspect.DiskProblem} == set(Unreadable)
        assert {why.value for why in fs_inspect.DiskProblem} == {why.value for why in Unreadable}
        problems = {why: guestfs_volumes.disk_problem(why) for why in fs_inspect.DiskProblem}
        assert set(problems.values()) == set(DiskProblem)
        # A volume's reasons only: a disk's would be a form not read here.
        assert problems[fs_inspect.DiskProblem.ENCRYPTED] is DiskProblem.UNSUPPORTED
        assert problems[fs_inspect.DiskProblem.MEMBERS_MISSING] is DiskProblem.MEMBERS_MISSING

    async def test_details_hold_only_plain_values(self, ext4: _Provider) -> None:
        volume = await _path(ext4, "TinyExt4Test")
        entries = (await ext4.children(volume)).nodes
        for node in (volume, *entries):
            assert all(type(v) in (str, int) for v in node.details.values()), node.details

    async def test_an_entry_carries_its_stat_path_and_ref_by_its_volumes_key_and_its_name(
        self, ext4: _Provider
    ) -> None:
        hello = await _path(ext4, "TinyExt4Test", "hello.txt")
        assert hello.is_leaf
        assert hello.size == len(HELLO["tiny_ext4.raw.tar.gz"])
        assert hello.mtime is not None and hello.mtime.tzinfo is not None
        assert hello.access == READABLE
        assert hello.details["path"] == "/hello.txt"
        volume = await _volume(ext4)
        assert isinstance(volume.of, VolumeFacts)
        assert hello.ref.extra_segments == (volume.of.key, "hello.txt")
        subdir = await _path(ext4, "TinyExt4Test", "subdir")
        assert subdir.size is None and not subdir.is_leaf
        (nested,) = (await ext4.children(subdir)).nodes
        assert nested.details["path"] == "/subdir/nested.txt"

    async def test_a_page_is_a_slice_of_the_folder_in_listing_order(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)
        whole = [n.name for n in (await ext4.children(volume)).nodes]
        assert [n.name for n in (await ext4.children(volume, offset=1, limit=1)).nodes] == whole[1:2]
        assert (await ext4.children(volume, offset=3)).nodes == []

    @pytest.mark.parametrize("problem", list(DiskProblem))
    async def test_a_disk_that_cannot_be_read_is_a_note_after_the_volumes_saying_why(
        self, problem: DiskProblem
    ) -> None:
        async for provider in _open(problem, MemoryContent(image("tiny_ext4.raw.tar.gz"))):
            page = await provider.children(provider.root())
            (volume,) = page.nodes
            assert volume.name == "TinyExt4Test"
            assert isinstance(volume.of, VolumeFacts) and volume.of.disks == (_image_of(1),)
            assert page.notes == (DiskUnreadable(_image_of(0), problem),)

    async def test_where_replays_keep_their_files_is_given_to_fs_inspect(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        opened: list[fs_inspect.OpenOptions | None] = []
        real = fs_inspect.aio.AsyncDiskSet.open

        async def open_set(specs: list[fs_inspect.DiskSpec], options: fs_inspect.OpenOptions | None = None) -> Any:
            opened.append(options)
            return await real(specs, options)

        monkeypatch.setattr(fs_inspect.aio.AsyncDiskSet, "open", open_set)
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))

        async def disks() -> Sequence[ContentSource | DiskProblem]:
            return [disk]

        volumes = guestfs_volumes.VersionVolumes(disks, where="/v", scratch_dir=tmp_path)
        try:
            assert [v.name for v in (await volumes.catalog()).volumes] == ["TinyExt4Test"]
        finally:
            await volumes.close()
        assert [o.scratch_dir if o is not None else None for o in opened] == [tmp_path]

    async def test_without_any_disk_read_only_the_disks_notes_are_listed(self) -> None:
        async for provider in _open(DiskProblem.DATA_MISSING):
            page = await provider.children(provider.root())
            assert page == Page([], (DiskUnreadable(_image_of(0), DiskProblem.DATA_MISSING),))

    async def test_a_disk_read_with_no_file_system_lists_nothing_and_says_so(self) -> None:
        async for provider in _open(MemoryContent(bytes(1 << 20))):
            assert await provider.children(provider.root()) == Page([], (NoFileSystems(),))

    async def test_an_error_reading_the_disks_is_raised_and_they_are_read_again_next_time(self) -> None:
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))
        async for provider in _open(disk):
            failure = StorageBackendError("the store is offline")
            disk.failure = failure
            with pytest.raises(StorageBackendError, match="offline") as raised:
                await provider.children(provider.root())
            assert _causes(raised.value)[-1] is failure
            disk.failure = None
            (volume,) = (await provider.children(provider.root())).nodes
            assert volume.name == "TinyExt4Test"

    async def test_a_volume_that_cannot_be_read_is_a_leaf_with_its_facts_refused_with_why(self) -> None:
        # Its superblock's data is not in the copy: still listed, by what the disk says.
        async for provider in _open(
            MemoryContent(image("tiny_ext4.raw.tar.gz"), fault=(range(1024, 2048), DataMissingError))
        ):
            (volume,) = (await provider.children(provider.root())).nodes
            assert volume.name == "Volume"
            assert volume.is_leaf
            assert isinstance(volume.of, VolumeFacts)
            assert volume.of == VolumeFacts(key=volume.of.key, state=Unreadable.DATA_MISSING, disks=(_image_of(0),))
            assert volume.access == Unavailable(Unreadable.DATA_MISSING)
            assert (await provider.children(volume)).nodes == []
            with pytest.raises(NotRestorableError, match="not in this repository copy") as raised:
                await provider.unit(volume)
            assert raised.value.safe_message == f'"Volume": {unavailable_text(Unavailable(Unreadable.DATA_MISSING))}'
            assert raised.value.ref == str(volume.ref)
            # Opened to browse, it fails with the reason the catalog gives.
            with pytest.raises(DataMissingError):
                await provider.tree._volumes.volume(volume.of.key)

    async def test_a_kept_error_is_raised_afresh_on_each_call(self) -> None:
        async for provider in _open(
            MemoryContent(image("tiny_ext4.raw.tar.gz"), fault=(range(1024, 2048), DataMissingError))
        ):
            (volume,) = (await provider.children(provider.root())).nodes
            assert isinstance(volume.of, VolumeFacts)
            raised = []
            for _ in range(3):
                with pytest.raises(DataMissingError) as caught:
                    await provider.tree._volumes.volume(volume.of.key)
                raised.append(caught.value)
            first, *others = raised
            for other in others:
                assert other is not first
                assert (type(other), str(other), other.__cause__) == (type(first), str(first), first.__cause__)
            assert len({len(traceback.extract_tb(e.__traceback__)) for e in raised}) == 1, "no raise adds to another's"

    async def test_a_volume_asked_for_once_closing_started_is_refused_and_one_opening_is_closed(self) -> None:
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))

        async def disks() -> Sequence[ContentSource | DiskProblem]:
            return [disk]

        volumes = guestfs_volumes.VersionVolumes(disks, where="/v")
        (info,) = (await volumes.catalog()).volumes
        opening = asyncio.create_task(volumes.volume(info.id))
        await asyncio.sleep(0)
        closing = asyncio.create_task(volumes.close())
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="closed"):
            await volumes.volume(info.id)
        await closing
        opened = await opening
        with pytest.raises(ValueError, match="closed"):
            await opened.fs.stat(opened.root)
        with pytest.raises(RuntimeError, match="closed"):
            await volumes.catalog()

    async def test_a_volume_opens_by_its_key_alone_and_nothing_reads_the_guest_systems(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))

        async def disks() -> Sequence[ContentSource | DiskProblem]:
            return [disk]

        key = await _listed_key(disks)

        async def refused(*_: object) -> None:
            raise AssertionError("not read to open or browse a volume")

        for name in ("catalog", "guest", "mounts"):
            monkeypatch.setattr(fs_inspect.aio.AsyncDiskSet, name, refused)
        volumes = guestfs_volumes.VersionVolumes(disks, where="/v")
        try:
            opened = await volumes.volume(key)
            assert opened.fs_kind is fs_inspect.FsKind.EXT4
            assert (await opened.fs.stat(opened.root)).kind is fs_inspect.NodeKind.DIR
            with pytest.raises(NotFoundError, match="part-0"):
                await volumes.volume("part-0")
        finally:
            await volumes.close()

    async def test_closing_waits_for_a_call_using_the_disks(self) -> None:
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))

        async def disks() -> Sequence[ContentSource | DiskProblem]:
            return [disk]

        volumes = guestfs_volumes.VersionVolumes(disks, where="/v")
        closing: list[asyncio.Task[None]] = []

        async def use(disk_set: fs_inspect.aio.AsyncDiskSet | None, catalog: guestfs_volumes.VersionCatalog) -> int:
            assert disk_set is not None
            closing.append(asyncio.create_task(volumes.close()))
            await asyncio.sleep(0)
            assert not closing[0].done()
            # Still open: the call that leased it has not returned.
            mapped = await disk_set.map(0)
            return len(mapped.ranges(fs_inspect.BlockClass.USED)) + len(catalog.volumes)

        used = await volumes.use_disks(use)
        assert isinstance(used, int) and used > 1
        await closing[0]
        with pytest.raises(RuntimeError, match="closed"):
            await volumes.use_disks(use)

    async def test_a_node_of_a_volume_that_is_not_there_is_not_found(self) -> None:
        async for provider in _open(MemoryContent(image("tiny_ext4.raw.tar.gz"))):
            gone = Node(
                ref=_VERSION.child("nothing"),
                name="x",
                is_leaf=False,
                handle=GuestNode("nothing", (0, 0), "/"),
            )
            with pytest.raises(NotFoundError, match="its volume is no longer there"):
                await provider.children(gone)

    @pytest.mark.parametrize(
        "name",
        ["tiny_ntfs.raw.tar.gz", "tiny_btrfs.raw.tar.gz", "tiny_xfs.raw.tar.gz"],
    )
    async def test_each_format_lists_and_reads_the_same_payload(self, name: str) -> None:
        async for provider in _open(MemoryContent(image(name))):
            volume = await _volume(provider)
            entries = {e.name: e for e in (await provider.children(volume)).nodes}
            assert await _read(provider, entries["hello.txt"]) == HELLO[name]
            (nested,) = (await provider.children(entries["subdir"])).nodes
            assert await _read(provider, nested) == NESTED

    async def test_btrfs_subvolumes_are_folders_of_their_volume(self) -> None:
        async for provider in _open(MemoryContent(image("tiny_btrfs_subvols.raw.tar.gz"))):
            volume = await _volume(provider)
            home = next(e for e in (await provider.children(volume)).nodes if e.name == "home")
            (hello,) = (await provider.children(home)).nodes
            assert await _read(provider, hello) == b"hello from the real home subvolume\n"


class TestResolving:
    async def test_a_ref_below_a_volume_resolves_by_name(self, ext4: _Provider) -> None:
        nested = await _path(ext4, "TinyExt4Test", "subdir", "nested.txt")
        found = await find_node(ext4, nested.ref)
        assert found is not None and found.ref == nested.ref and found.name == "nested.txt"
        assert await _read(ext4, found) == NESTED

    async def test_a_ref_naming_nothing_resolves_to_none(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)
        assert await find_node(ext4, volume.ref.child("subdir", "missing.txt")) is None
        assert await find_node(ext4, volume.ref.child("hello.txt", "below-a-file")) is None
        assert await find_node(ext4, volume.ref.child("bad%escape\\x")) is None

    async def test_child_named_finds_an_entry_and_nothing_below_a_file(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)
        hello = await ext4.tree.child_named(volume, "hello.txt")
        assert hello is not None and hello.kind is UnitKind.FILE
        assert hello.name == "hello.txt"
        assert await ext4.tree.child_named(volume, "missing.txt") is None
        assert await ext4.tree.child_named(hello, "x") is None

    async def test_a_deep_ref_resolves_and_reads_without_listing_any_folder(
        self, ext4: _Provider, listings: list[fs_inspect.NodeId]
    ) -> None:
        volume = await _volume(ext4)
        found = await find_node(ext4, volume.ref.child("subdir", "nested.txt"))
        assert found is not None and found.name == "nested.txt"
        assert await _read(ext4, found) == NESTED
        assert listings == []

    @pytest.mark.parametrize("disk", ["tiny_ext4.raw.tar.gz", "tiny_ntfs.raw.tar.gz"])
    async def test_a_node_found_by_name_is_the_node_listed_and_walked(self, disk: str) -> None:
        # NTFS rows come from the folders' index copies, whichever way a node is reached.
        async for provider in _open(MemoryContent(image(disk))):
            volume = await _volume(provider)
            batches = [batch async for batch in provider.tree.walk(volume, 0, None, WalkSkips())]
            assert len(batches) > 1
            for batch in batches:
                listed = (await provider.children(batch.dir)).nodes
                found = [await provider.tree.child_named(batch.dir, node.name) for node in listed]
                # Every field but the handle compares: ref, name, kind, size, mtime, access, details.
                assert found == listed == batch.entries
                assert [n.handle for n in found if n is not None] == [n.handle for n in listed]
                assert [n.handle for n in batch.entries] == [n.handle for n in listed]

    async def test_a_name_the_file_system_matches_without_case_is_not_the_entry(
        self, listings: list[fs_inspect.NodeId]
    ) -> None:
        async for provider in _open(MemoryContent(image("tiny_ntfs.raw.tar.gz"))):
            volume = await _volume(provider)
            assert await provider.tree.child_named(volume, "HELLO.TXT") is None
            assert len(listings) == 1  # only its folder's listing tells the names apart
            hello = await provider.tree.child_named(volume, "hello.txt")
            assert hello is not None and hello.name == "hello.txt"

    async def test_a_repeat_of_a_name_is_found_in_its_folders_listing(
        self, ext4: _Provider, listings: list[fs_inspect.NodeId]
    ) -> None:
        volume = await _volume(ext4)
        assert await ext4.tree.child_named(volume, "hello.txt\\#2") is None
        assert len(listings) == 1

    async def test_a_volume_is_named_by_its_name_or_its_key_as_listed(self) -> None:
        async for provider in _open(MemoryContent(two_volumes())):
            alpha, beta = (await provider.children(provider.root())).nodes
            for volume in (alpha, beta):
                assert isinstance(volume.of, VolumeFacts)
                assert await provider.tree.volume_named(volume.name, human=True) == volume
                assert await provider.tree.volume_named(volume.of.key, human=False) == volume
            assert await provider.tree.volume_named(beta.ref.segments[-1], human=True) is None
            assert await provider.tree.volume_named("nothing", human=False) is None


class TestGuest:
    async def test_a_disk_without_a_partition_table_tells_no_firmware(self, ext4: _Provider) -> None:
        assert await ext4.tree.guest() == GuestInfo(
            (), None, (DiskLayout(_image_of(0), PartitionScheme.NONE),), {}, None
        )

    async def test_a_partitioned_disk_without_an_efi_system_partition_boots_under_bios(self) -> None:
        async for provider in _open(MemoryContent(two_volumes())):
            assert await provider.tree.guest() == GuestInfo(
                (), Firmware.BIOS, (DiskLayout(_image_of(0), PartitionScheme.GPT),), {}, None
            )

    async def test_a_disk_holding_no_data_is_left_out(self) -> None:
        async for provider in _open(MemoryContent(image("tiny_ext4.raw.tar.gz")), MemoryContent(bytes(1 << 20))):
            guest = await provider.tree.guest()
            assert guest is not None
            assert guest.disks == (DiskLayout(_image_of(0), PartitionScheme.NONE),)

    async def test_the_machine_is_read_without_listing_the_volumes(
        self, ext4: _Provider, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def listed(_: object) -> None:
            raise AssertionError("the volumes were listed")

        monkeypatch.setattr(fs_inspect.aio.AsyncDiskSet, "catalog", listed)
        assert await ext4.tree.guest() == GuestInfo(
            (), None, (DiskLayout(_image_of(0), PartitionScheme.NONE),), {}, None
        )

    async def test_disks_that_cannot_be_interpreted_tell_nothing(self) -> None:
        async def slots() -> Sequence[DiskSlot]:
            return [DiskSlot(0, _image(0))]

        async def damaged() -> Sequence[ContentSource | DiskProblem]:
            raise DataCorruptError("the disks' structures are damaged")

        tree = VolumeTree(_VERSION, slots, damaged)
        try:
            assert await tree.guest() is None
        finally:
            await tree.close()

    async def test_a_guest_search_that_cannot_be_interpreted_finds_no_system(self) -> None:
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))
        disk.failure = DataCorruptError("the disks' structures are damaged")
        async for provider in _open(disk):
            assert await provider.tree.guest() == GuestInfo((), None, (), {}, None)

    async def test_a_store_error_reading_the_disks_is_raised(self) -> None:
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))
        async for provider in _open(disk):
            disk.failure = StorageBackendError("the store is offline")
            with pytest.raises(StorageBackendError, match="offline"):
                await provider.tree.guest()

    async def test_an_efi_system_partition_on_any_disk_boots_under_uefi(self) -> None:
        ext4 = image("tiny_ext4_kinds.raw.gz")
        esp = gpt_disk(
            uuid.UUID("6b6f5f01-0000-4000-8000-000000000000"),
            [("EFI", uuid.UUID("6b6f5f01-0000-4000-8000-000000000001"), bytes(1 << 20))],
            types=[EFI_SYSTEM],
        )
        async for provider in _open(MemoryContent(ext4), MemoryContent(esp), DiskProblem.DATA_MISSING):
            # The third disk cannot be read: it holds no data that can be told.
            assert await provider.tree.guest() == GuestInfo(
                (),
                Firmware.UEFI,
                (DiskLayout(_image_of(0), PartitionScheme.NONE), DiskLayout(_image_of(1), PartitionScheme.GPT)),
                {},
                None,
            )

    async def test_without_any_disk_read_nothing_is_told(self) -> None:
        async for provider in _open(DiskProblem.DATA_MISSING):
            assert await provider.tree.guest() is None

    def test_every_fs_inspect_guest_system_and_scheme_has_the_sdks_own(self) -> None:
        assert {volumes_tree._GUEST_OS[os] for os in fs_inspect.GuestOs} == set(GuestOs)
        assert {volumes_tree._SCHEMES[scheme] for scheme in fs_inspect.PartitionScheme} == set(PartitionScheme)


class TestContent:
    async def test_a_folder_or_placeholder_is_not_restorable(self, ext4: _Provider) -> None:
        volume = await _volume(ext4)
        with pytest.raises(NotRestorableError, match="not a restorable unit"):
            await ext4.unit(volume)

    async def test_small_files_of_a_folder_are_read_ahead_after_the_first(self) -> None:
        disk = MemoryContent(image("tiny_apfs_cloud_gpt.raw.gz"))
        async for provider in _open(disk):
            volume = await _volume(provider)
            files = {e.name: e for e in (await provider.children(volume)).nodes if e.is_leaf}
            assert await _read(provider, files["spacer.bin"]) == pattern(b"spacer", 4096)
            assert await _read(provider, files["downloaded.txt"]) == pattern(b"downloaded", 10000)
            assert (await _ahead(provider, volume)).stats.files_read > 0  # the second's read batched its folder
            reads = disk.reads
            assert await _read(provider, files["fragmented.bin"]) == pattern(b"frag", 16384)
            assert disk.reads == reads  # held by the read-ahead's batch

    async def test_a_cloud_only_file_is_listed_so_and_refused_without_a_read(self) -> None:
        disk = MemoryContent(image("tiny_apfs_cloud_gpt.raw.gz"))
        async for provider in _open(disk):
            volume = await _volume(provider)
            files = {e.name: e for e in (await provider.children(volume)).nodes}
            reads = disk.reads
            assert files["cloud_only.txt"].access == Unavailable(Lack.CLOUD_ONLY)
            assert files["downloaded.txt"].access == READABLE
            with pytest.raises(NotRestorableError, match=r'"cloud_only\.txt": a cloud file not downloaded') as raised:
                await provider.unit(files["cloud_only.txt"])
            assert raised.value.ref == str(files["cloud_only.txt"].ref)
            assert disk.reads == reads

    async def test_links_carry_their_targets_and_other_nodes_are_listed_unread(self) -> None:
        async for provider in _open(MemoryContent(image("tiny_ext4_kinds.raw.gz"))):
            volume = await _volume(provider)
            top = {e.name: e for e in (await provider.children(volume)).nodes}
            links = {name: top[name] for name in ("fast-link", "slow-link", "dangling")}
            assert {n: (e.kind, e.is_leaf, e.size) for n, e in links.items()} == dict.fromkeys(
                links, (UnitKind.SYMLINK, True, None)
            )
            assert links["fast-link"].of == Link("small.txt")
            assert links["dangling"].of == Link("does/not/exist")
            slow = links["slow-link"].of
            assert isinstance(slow, Link) and slow.target.endswith("/long-target/end")
            assert top["small.txt"].of is None
            dev = {e.name: e for e in (await provider.children(top["dev"])).nodes}
            assert sorted(dev) == ["fifo", "null", "sda1", "socket"]
            assert {(e.kind, e.is_leaf, e.size) for e in dev.values()} == {(UnitKind.SPECIAL, True, None)}
            assert {e.access for e in (*dev.values(), *links.values())} == {Unavailable(Lack.NO_CONTENT)}
            with pytest.raises(NotRestorableError, match="it has no content"):
                await provider.unit(dev["null"])
            with pytest.raises(NotRestorableError, match="it has no content"):
                await provider.unit(links["fast-link"])

    async def test_a_sparse_file_says_where_its_data_is(self) -> None:
        async for provider in _open(RandomAccessMemoryContent(image("tiny_apfs_cloud_gpt.raw.gz"))):
            volume = await _volume(provider)
            sparse = next(e for e in (await provider.children(volume)).nodes if e.name == "sparse.bin")
            content = (await provider.unit(sparse)).content
            data_ranges = getattr(content, "data_ranges")  # noqa: B009 -- RandomAccessContent
            assert getattr(content, "queue_depth")() == guestfs_source.QUEUE_DEPTH  # noqa: B009 -- its disk source's
            ranges = await data_ranges(0, 32768)
            assert ranges[0] == (0, 8192) and ranges[-1][0] + ranges[-1][1] == 32768
            assert sum(length for _, length in ranges) < 32768
            assert await content.planned_bytes(0, 32768) == sum(length for _, length in ranges)

    @pytest.mark.parametrize("holes", list(Holes))
    async def test_a_sparse_file_exports_its_data_and_skips_or_zeroes_the_rest(
        self, holes: Holes, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(range_export, "_MIN_BLOCK", 4096)  # several blocks of a small file
        vectored: list[int] = []
        real_read_ranges = fs_inspect.aio.AsyncFile.read_ranges

        async def counted(self: fs_inspect.aio.AsyncFile, reads: Sequence[tuple[int, Buffer]], /) -> None:
            vectored.append(sum(len(memoryview(buf)) for _, buf in reads))
            await real_read_ranges(self, reads)

        monkeypatch.setattr(fs_inspect.aio.AsyncFile, "read_ranges", counted)
        writer = _Writer()
        progress: list[tuple[int, int]] = []

        async def count(done: int, total: int) -> None:
            progress.append((done, total))

        async for provider in _open(RandomAccessMemoryContent(image("tiny_apfs_cloud_gpt.raw.gz"))):
            volume = await _volume(provider)
            node = next(e for e in (await provider.children(volume)).nodes if e.name == "sparse.bin")
            content = (await provider.unit(node)).content
            whole = bytes(await content.read())
            async with ExportContext(
                ExportOptions(holes=holes, progress=count, tuning=ExportTuning(read_block=8192)), total=32768
            ) as ctx:
                result = await content.export_range(writer, 0, 32768, ctx)

            planned = await content.planned_bytes(0, 32768)
            assert (result.bytes_written, result.logical_size) == (planned, 32768)
            assert progress[-1] == (planned, 32768) and result.holes == 32768 - planned > 0
            offsets = [offset for offset, _ in writer.writes]
            assert offsets == sorted(offsets)
            written = bytearray(32768)
            for offset, data in writer.writes:
                written[offset : offset + len(data)] = data
            assert written == whole
            assert bool(writer.zeroed) is (holes is Holes.ZERO)
            assert vectored == [8192] * (planned // 8192)  # one vectored read per 8 KiB window

    async def test_read_ranges_fills_each_read_and_refuses_one_past_the_end_or_overlapping(self) -> None:
        async for provider in _open(RandomAccessMemoryContent(image("tiny_apfs_cloud_gpt.raw.gz"))):
            volume = await _volume(provider)
            node = next(e for e in (await provider.children(volume)).nodes if e.name == "sparse.bin")
            content = (await provider.unit(node)).content
            assert isinstance(content, RandomAccessContent)
            whole = bytes(await content.read())
            buf = bytearray(bytes([0xAA]) * 64)
            view = memoryview(buf)
            await content.read_ranges([(132, view[32:48]), (100, view[:8])])
            assert buf[:8] == whole[100:108] and buf[32:48] == whole[132:148]
            assert buf[8:32] == bytes([0xAA]) * 24
            with pytest.raises(ValueError, match="not inside"):
                await content.read_ranges([(len(whole) - 8, view[:16])])
            with pytest.raises(ValueError, match="not inside"):
                await content.read_ranges([(-1, view[:1])])
            with pytest.raises(InvalidArgumentError, match="overlap"):
                await content.read_ranges([(100, view[:8]), (104, view[8:16])])

    async def test_a_read_ahead_file_reads_its_held_bytes(self) -> None:
        disk = MemoryContent(image("tiny_apfs_cloud_gpt.raw.gz"))
        async for provider in _open(disk):
            volume = await _volume(provider)
            files = {e.name: e for e in (await provider.children(volume)).nodes if e.is_leaf}
            await _read(provider, files["spacer.bin"])
            await _read(provider, files["downloaded.txt"])
            content = (await provider.unit(files["fragmented.bin"])).content
            data_ranges = getattr(content, "data_ranges")  # noqa: B009 -- RandomAccessContent
            assert await data_ranges(0, 1 << 20) == [(0, 16384)]
            buf = bytearray(8)
            assert await content.read_into(16380, buf) == 4
            assert await content.read_into(16384, buf) == 0
            with pytest.raises(ValueError, match="not a range"):
                await data_ranges(5, 4)

    async def test_a_store_error_reading_the_disk_is_a_store_error_caused_by_it(self) -> None:
        disk = MemoryContent(image("tiny_ext4.raw.tar.gz"))
        async for provider in _open(disk):
            hello = await _path(provider, "TinyExt4Test", "hello.txt")
            content = (await provider.unit(hello)).content
            failure = StorageBackendError("the store is offline")
            disk.failure = failure
            with pytest.raises(StorageBackendError, match="offline") as raised:
                await content.read()
            assert _causes(raised.value)[-1] is failure

    async def test_a_file_opened_once_reads_its_bytes_through_the_disks_once_and_nothing_else_does(self) -> None:
        disk = _ReadOnce(image("tiny_ext4.raw.tar.gz"))
        async for provider in _open(disk):
            hello = await _path(provider, "TinyExt4Test", "hello.txt")
            once = disk.once()
            assert once.reads == 0, "opening the volume and lookups read the disk as it is"

            content = (await provider.unit(hello)).content.once()
            assert bytes(await content.read()) == HELLO["tiny_ext4.raw.tar.gz"]
            assert once.reads > 0

            swept = once.reads
            assert await _read(provider, hello) == HELLO["tiny_ext4.raw.tar.gz"]
            assert once.reads == swept, "a file opened as it is reads the disk as it is"

    async def test_a_files_once_is_another_view_of_the_same_opened_file_reading_only_through_the_disks_once(
        self,
    ) -> None:
        disk = _ReadOnce(image("tiny_ext4.raw.tar.gz"))
        async for provider in _open(disk):
            hello = await _path(provider, "TinyExt4Test", "hello.txt")
            content = (await provider.unit(hello)).content
            reads, once = disk.reads, disk.once()

            passing = content.once()
            assert passing is not content
            assert bytes(await passing.read()) == HELLO["tiny_ext4.raw.tar.gz"]
            assert disk.reads == reads, "neither opening it again nor reading it reads the disk as it is"
            assert once.reads > 0

    async def test_a_file_opened_once_takes_what_its_folder_holds_but_starts_no_batch(self) -> None:
        disk = _ReadOnce(image("tiny_apfs_cloud_gpt.raw.gz"))
        async for provider in _open(disk):
            volume = await _volume(provider)
            files = {e.name: e for e in (await provider.children(volume)).nodes if e.is_leaf}
            assert await _read(provider, files["spacer.bin"]) == pattern(b"spacer", 4096)
            once = disk.once()

            # Its folder's second opening, read once: alone, the batch left to the next.
            ahead = await _ahead(provider, volume)
            content = (await provider.unit(files["downloaded.txt"])).content.once()
            assert bytes(await content.read()) == pattern(b"downloaded", 10000)
            assert once.reads > 0
            assert (ahead.stats.batches, ahead.stats.files_read) == (0, 0)
            assert await _read(provider, files["downloaded.txt"]) == pattern(b"downloaded", 10000)

            # What that batch read ahead is held: read once, it reads nothing.
            reads, swept = disk.reads, once.reads
            content = (await provider.unit(files["fragmented.bin"])).content.once()
            assert bytes(await content.read()) == pattern(b"frag", 16384)
            assert (disk.reads, once.reads) == (reads, swept)

    async def test_a_file_whose_folder_is_unknown_still_opens(self, ext4: _Provider) -> None:
        hello = await _path(ext4, "TinyExt4Test", "hello.txt")
        assert isinstance(hello.handle, GuestNode)
        bare = Node(
            ref=hello.ref,
            name=hello.name,
            is_leaf=True,
            kind=UnitKind.FILE,
            handle=GuestNode(hello.handle.volume, hello.handle.node, hello.handle.path),
        )
        assert await _read(ext4, bare) == HELLO["tiny_ext4.raw.tar.gz"]

    async def test_a_file_its_folder_does_not_list_is_read_alone(self, ext4: _Provider) -> None:
        nested = await _path(ext4, "TinyExt4Test", "subdir", "nested.txt")
        subdir = await _path(ext4, "TinyExt4Test", "subdir")
        assert isinstance(nested.handle, GuestNode) and isinstance(subdir.handle, GuestNode)
        h = nested.handle
        stale = Node(  # in the root folder, which does not list it
            ref=nested.ref,
            name=nested.name,
            is_leaf=True,
            kind=UnitKind.FILE,
            handle=GuestNode(h.volume, h.node, "/nested.txt", folder=subdir.handle.folder),
        )
        assert await _read(ext4, stale) == NESTED

    async def test_opening_a_folder_as_a_file_is_an_invalid_argument(self, ext4: _Provider) -> None:
        subdir = await _path(ext4, "TinyExt4Test", "subdir")
        assert isinstance(subdir.handle, GuestNode)
        as_file = Node(ref=subdir.ref, name="subdir", is_leaf=True, kind=UnitKind.FILE, handle=subdir.handle)
        with pytest.raises(InvalidArgumentError, match="is a directory") as raised:
            await ext4.unit(as_file)
        assert raised.value.ref == "/subdir"


class TestFolderCache:
    async def test_folders_past_the_budget_are_dropped_and_listed_again(self) -> None:
        async for provider in _open(MemoryContent(image("tiny_ext4.raw.tar.gz"))):
            provider.tree._folders = FolderCache(budget=1)
            volume = await _volume(provider)
            subdir = next(e for e in (await provider.children(volume)).nodes if e.name == "subdir")
            assert [n.name for n in (await provider.children(subdir)).nodes] == ["nested.txt"]
            held = provider.tree._folders.held_bytes
            assert [n.name for n in (await provider.children(volume)).nodes][-1] == "hello.txt"
            assert provider.tree._folders.held_bytes != held or held > 1


class TestCacheBudget:
    async def test_fs_inspects_caches_are_capped_once_per_process(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import fs_inspect

        budgets: list[int] = []
        monkeypatch.setattr(guestfs_volumes, "_cache_budget_set", False)
        monkeypatch.setattr(fs_inspect, "set_cache_budget", budgets.append)
        for _ in range(2):
            async for provider in _open(MemoryContent(image("tiny_ext4.raw.tar.gz"))):
                await _volume(provider)
        assert budgets == [guestfs_volumes.CACHE_BUDGET]
