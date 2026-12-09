"""A VM version's volumes (``units/volumes.py``, its ``BrowseView``) over real disks
read with fs-inspect. Each fixture's one test is its recording recipe:

- ``guestfs_ntfs_fat32_vault_plain.json.gz`` — ``vault-plain/@ActiveProtectVault``'s
  Windows VM: its disk's volumes, the C: volume's top folder and ``Windows/win.ini``'s
  content, and the EFI system partition's top folder.
- ``guestfs_ntfs_system32_vault_plain.json.gz`` — the same disk's
  ``/Windows/System32``, reached by its ref (each folder on the way found by name) and
  listed whole; one flat folder keeps the fixture bounded.
- ``guestfs_ext4_btrfs_vault_encrypted.json.gz`` — ``vault-encrypted/@ActiveProtectVault``'s
  Fedora VM: the ext4 ``/boot`` volume's top folder and the Btrfs root volume's
  subvolumes.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from support.recording.sample_constants import VAULT_ENCRYPTED_KEY_STRING
from support.store_fakes import CountingStore
from synology_apm_repo.sdk.catalog.connection import connections
from synology_apm_repo.sdk.catalog.version import versions
from synology_apm_repo.sdk.catalog.workload import workloads
from synology_apm_repo.sdk.dedup.keys import KeyMaterial
from synology_apm_repo.sdk.dedup.repository import DedupRepo
from synology_apm_repo.sdk.storage.base import ObjectStore
from synology_apm_repo.sdk.storage.layout import catalog_repo_layouts, detect_repository_layout
from synology_apm_repo.sdk.units.base import (
    DiskLayout,
    Firmware,
    GuestInfo,
    GuestMount,
    GuestOs,
    Node,
    PartitionScheme,
    UnitKind,
    VolumeFacts,
)
from synology_apm_repo.sdk.units.resolve import find_node
from synology_apm_repo.sdk.units.volumes import DiskViews

#: Each sample assigns its own workload ids.
_VAULT_PLAIN_WINDOWS_VM_WORKLOAD_ID = 2
_VAULT_ENCRYPTED_FEDORA_40_VM_WORKLOAD_ID = 1


@asynccontextmanager
async def _vm_provider(
    store: ObjectStore, workload_id: int, keys: KeyMaterial | None = None
) -> AsyncIterator[DiskViews]:
    (layout,) = catalog_repo_layouts(await detect_repository_layout(store))
    async with await DedupRepo.open(store, layout, keys) as repo:
        all_workloads = [w for c in await connections(repo) for w in await workloads(repo, c)]
        vm = next(w for w in all_workloads if w.workload_id == workload_id)
        version = next(v for v in await versions(repo, vm) if v.meta is not None)
        async with await DiskViews.create(repo, version) as provider:
            yield provider


async def _volumes(provider: DiskViews) -> dict[str, Node]:
    """The version's volumes, by name, in order."""
    page = await provider.children(provider.root())
    assert page.notes == ()
    return {v.name: v for v in page.nodes}


async def test_replayed_windows_vm_lists_its_ntfs_and_fat32_volumes(
    record_target: Callable[..., Awaitable[ObjectStore]],
) -> None:
    # allow_content=True: listing a volume parses the disk image's bytes, and win.ini
    # is an OS-shipped default file, not user content.
    store = await record_target("guestfs_ntfs_fat32_vault_plain.json.gz", allow_content=True)
    async with _vm_provider(store, _VAULT_PLAIN_WINDOWS_VM_WORKLOAD_ID) as provider:
        volumes = await _volumes(provider)
        # Named from the disk alone, by place: C:'s partition has no label and the default
        # GPT name, so it is named by its number.
        assert list(volumes) == ["EFI system partition", "Partition 3", "Recovery"]
        c = volumes["Partition 3"]
        # Its canonical segment is fs-inspect's key for it, from its GPT partition GUID.
        key = "part-b7106769-07c3-42f6-828b-c64bad4f2c63"
        assert c.kind is None and c.ref.extra_segments == (key,)
        assert c.file_name is None
        assert await provider.child_named(provider.root(), "Partition 3", human=True) == c
        assert await provider.child_named(provider.root(), key, human=False) == c
        (slot,) = await provider.disks()
        assert c.of == VolumeFacts(key=key, fs="ntfs", disks=(slot.image,))
        # Windows mounts it as C: (its SYSTEM hive's MountedDevices), and boots from the EFI
        # system partition on its GPT disk.
        assert await provider.guest() == GuestInfo(
            (GuestOs.WINDOWS,),
            Firmware.UEFI,
            (DiskLayout(slot.image, PartitionScheme.GPT),),
            {key: GuestMount("C:")},
            None,
        )

        entries = {e.name: e for e in (await provider.children(c)).nodes}
        assert {"Windows", "Users", "Program Files", "ProgramData", "pagefile.sys", "$MFT"} <= set(entries)
        windows = entries["Windows"]
        assert (windows.kind, windows.is_leaf) == (None, False)
        assert windows.mtime is not None

        win_ini = next(e for e in (await provider.children(windows)).nodes if e.name == "win.ini")
        assert win_ini.kind is UnitKind.FILE and win_ini.mtime is not None
        content = (await provider.unit(win_ini)).content
        assert await content.read() == (
            b"; for 16-bit app support\r\n[fonts]\r\n[extensions]\r\n"
            b"[mci extensions]\r\n[files]\r\n[Mail]\r\nMAPI=1\r\n"
        )

        efi = volumes["EFI system partition"]
        assert isinstance(efi.of, VolumeFacts) and efi.of.fs == "fat32"
        assert {e.name: e.is_leaf for e in (await provider.children(efi)).nodes} == {
            "EFI": False,
            "System Volume Information": False,
        }


async def test_replayed_system32_is_reached_by_its_ref_and_listed_in_few_reads(
    record_target: Callable[..., Awaitable[ObjectStore]],
) -> None:
    """System32's 4445 entries come from its ``$I30`` index and their MFT records read
    together, not one store read per entry."""
    # allow_content=True: listing reads the volume's real index and MFT bytes; the
    # assertions are structural (counts, kinds, sizes).
    backing = await record_target("guestfs_ntfs_system32_vault_plain.json.gz", allow_content=True)
    store = CountingStore(backing)
    async with _vm_provider(store, _VAULT_PLAIN_WINDOWS_VM_WORKLOAD_ID) as provider:
        c = (await _volumes(provider))["Partition 3"]
        system32 = await find_node(provider, c.ref.child("Windows", "System32"))
        assert system32 is not None and (system32.kind, system32.is_leaf) == (None, False)
        assert system32.details["path"] == "/Windows/System32"

        reads_before = store.read_count
        entries = (await provider.children(system32)).nodes
        reads = store.read_count - reads_before
        assert reads < 250, f"listing System32 took {reads} store reads"  # 150 when recorded

        assert len(entries) == 4445
        by_name = {e.name: e for e in entries}
        assert (by_name["drivers"].is_leaf, by_name["drivers"].size) == (False, None)
        assert (by_name["notepad.exe"].kind, by_name["notepad.exe"].size) == (UnitKind.FILE, 211968)
        assert by_name["kernel32.dll"].size == 770144
        assert by_name["kernel32.dll"].mtime is not None and by_name["drivers"].mtime is not None
        assert [e.is_leaf for e in entries] == sorted(e.is_leaf for e in entries)  # folders first


async def test_replayed_fedora_vm_lists_its_ext4_boot_and_btrfs_subvolumes(
    record_target: Callable[..., Awaitable[ObjectStore]],
) -> None:
    # allow_content=True: listing a volume parses the disk image's real bytes.
    store = await record_target("guestfs_ext4_btrfs_vault_encrypted.json.gz", allow_content=True)
    keys = KeyMaterial.from_key_string(VAULT_ENCRYPTED_KEY_STRING)
    async with _vm_provider(store, _VAULT_ENCRYPTED_FEDORA_40_VM_WORKLOAD_ID, keys) as provider:
        listed = list((await _volumes(provider)).values())
        guest = await provider.guest()
        assert guest is not None and (guest.systems, guest.firmware) == ((GuestOs.LINUX,), Firmware.UEFI)
        # Where its fstab mounts each volume, by the volume's key; listed by place.
        at = {key: mount.at for key, mount in guest.mounts.items()}
        volumes = {at[v.of.key]: v for v in listed if isinstance(v.of, VolumeFacts)}
        assert [at[v.of.key] for v in listed if isinstance(v.of, VolumeFacts)] == ["/boot/efi", "/boot", "/"]

        boot = volumes["/boot"]
        assert isinstance(boot.of, VolumeFacts)
        assert (boot.name, boot.ref.extra_segments, boot.of.fs) == (
            "Partition 2",
            ("part-8f98549e-f2bb-4fe7-baf8-1d19944468d9",),
            "ext4",
        )
        entries = {e.name: e for e in (await provider.children(boot)).nodes}
        assert any(name.startswith("vmlinuz-") for name in entries)
        assert any(name.startswith("initramfs-") for name in entries)
        vmlinuz = next(e for n, e in entries.items() if n.startswith("vmlinuz-"))
        assert vmlinuz.kind is UnitKind.FILE and vmlinuz.mtime is not None
        assert not entries["grub2"].is_leaf and entries["grub2"].mtime is not None

        root = volumes["/"]
        assert isinstance(root.of, VolumeFacts)
        assert (root.name, root.ref.extra_segments, root.of.fs) == (
            "fedora",
            ("part-ba77f56d-b48d-4b32-ab43-966a456df720",),
            "btrfs",
        )
        assert {e.name for e in (await provider.children(root)).nodes} == {"home", "root"}
