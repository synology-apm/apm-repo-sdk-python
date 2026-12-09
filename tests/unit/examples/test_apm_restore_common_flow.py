"""Tests for the repository side and the step plumbing of examples/hypervisor-restore/apm_restore_common.py:
Rollback, collect_disks, resolve_start, parse_ref, firmware_of, open_repository, plan_restore,
describe_plan, wait_until and export_disk."""

from __future__ import annotations

import asyncio
import dataclasses
from types import ModuleType
from typing import Any

import pytest

from support.fakes import faithful_to
from support.refs import browse_ref, human_ref, parse_ref
from synology_apm_repo.sdk import (
    BackupView,
    DataCorruptError,
    DiskReadOptions,
    Firmware,
    GuestInfo,
    GuestOs,
    StorageBackendError,
    UnitKind,
    Unused,
)
from synology_apm_repo.sdk.export import BufferedExportSink, Holes
from unit.examples.hypervisor_restore_fakes import (
    GIB,
    MIB,
    ExtentContent,
    FakeProvider,
    FakeRepo,
    FakeSession,
    located,
    make_plan,
    node,
    source_disk,
    vm_tree,
)


@faithful_to(BufferedExportSink)
class _CollectingSink(BufferedExportSink):
    """Takes a disk and keeps nothing."""

    def __init__(self) -> None:
        super().__init__(MIB)

    async def create_destination(self, logical_size: int, *, holes: Holes) -> None:
        pass

    async def flush_segment(self, segment: Any) -> None:
        await segment.read_all()

    async def finalize_destination(self) -> None:
        pass

    async def discard_destination(self) -> bool:
        return False


async def test_rollback_runs_steps_newest_first_when_the_body_raises(ex: ModuleType) -> None:
    order: list[str] = []

    async def step(name: str) -> None:
        order.append(name)

    with pytest.raises(KeyError, match="boom"):
        async with ex.Rollback() as rollback:
            rollback.add(step, "first")
            rollback.add(step, "second")
            raise KeyError("boom")

    assert order == ["second", "first"]


async def test_rollback_runs_nothing_after_clear_or_on_success(ex: ModuleType) -> None:
    order: list[str] = []

    async def step(name: str) -> None:
        order.append(name)

    async with ex.Rollback() as rollback:
        rollback.add(step, "ok")
    with pytest.raises(KeyError, match="boom"):
        async with ex.Rollback() as cleared:
            cleared.add(step, "cleared")
            cleared.clear()
            raise KeyError("boom")

    assert order == []


async def test_rollback_attaches_a_failing_step_to_the_original_error_and_keeps_going(ex: ModuleType) -> None:
    order: list[str] = []

    async def bad(name: str) -> None:
        order.append(name)
        raise RuntimeError(f"{name} failed")

    async def good(name: str) -> None:
        order.append(name)

    with pytest.raises(KeyError, match="original") as caught:
        async with ex.Rollback() as rollback:
            rollback.add(good, "a")
            rollback.add(bad, "b")
            raise KeyError("original")

    assert order == ["b", "a"]
    assert caught.value.__notes__ == ["rollback step failed: b failed"]


async def test_rollback_also_runs_when_the_task_is_cancelled(ex: ModuleType) -> None:
    ran: list[str] = []

    async def step() -> None:
        ran.append("cleanup")

    with pytest.raises(asyncio.CancelledError):
        async with ex.Rollback() as rollback:
            rollback.add(step)
            raise asyncio.CancelledError

    assert ran == ["cleanup"]


async def test_collect_disks_walks_a_vm_and_skips_its_files(ex: ModuleType) -> None:
    provider, root = vm_tree()

    disks = await ex.collect_disks(located(provider, root))

    assert [(d.label, d.size) for d in disks] == [("host-1/disk.img", 30 * GIB)]
    assert disks[0].node.kind is UnitKind.DISK_IMAGE and disks[0].provider is provider
    assert provider.reads == []  # opened only when exported


async def test_collect_disks_lists_every_device_disk_in_order(ex: ModuleType) -> None:
    root = node("Devices", leaf=False)
    provider = FakeProvider(
        {
            "Devices": [node("host-a", leaf=False), node("host-b", leaf=False)],
            "host-a": [node("a0.img", leaf=True, kind=UnitKind.DISK_IMAGE, size=1)],
            "host-b": [
                node("b0.img", leaf=True, kind=UnitKind.DISK_IMAGE, size=2),
                node("b1.img", leaf=True, kind=UnitKind.DISK_IMAGE, size=3),
            ],
        }
    )

    disks = await ex.collect_disks(located(provider, root))

    assert [d.label for d in disks] == ["host-a/a0.img", "host-b/b0.img", "host-b/b1.img"]


async def test_collect_disks_handles_a_pc_or_ps_version_whose_disks_hang_off_the_root(ex: ModuleType) -> None:
    root = node("Disks", leaf=False)
    provider = FakeProvider(
        {
            "Disks": [
                node("Disk 0", leaf=True, kind=UnitKind.DISK_IMAGE, size=100),
                node("Disk 1", leaf=True, kind=UnitKind.DISK_IMAGE, size=200),
            ]
        }
    )

    disks = await ex.collect_disks(located(provider, root))

    assert [(d.label, d.size) for d in disks] == [("Disk 0", 100), ("Disk 1", 200)]


async def test_collect_disks_accepts_a_ref_to_a_single_disk(ex: ModuleType) -> None:
    disk = node("only.img", leaf=True, kind=UnitKind.DISK_IMAGE, size=7)

    disks = await ex.collect_disks(located(FakeProvider({}), disk))

    assert [(d.label, d.size) for d in disks] == [("only.img", 7)]


async def test_collect_disks_rejects_a_disk_of_unknown_size(ex: ModuleType) -> None:
    root = node("Disks", leaf=False)
    provider = FakeProvider({"Disks": [node("Disk 0", leaf=True, kind=UnitKind.DISK_IMAGE, size=None)]})

    with pytest.raises(SystemExit, match="'Disk 0' has no known size"):
        await ex.collect_disks(located(provider, root))


async def test_collect_disks_rejects_a_ref_without_disks(ex: ModuleType) -> None:
    root = node("Devices", leaf=False)
    provider = FakeProvider({"Devices": [node("mail", leaf=True, kind=UnitKind.MAIL, size=1)]})

    with pytest.raises(SystemExit, match="no restorable disk images"):
        await ex.collect_disks(located(provider, root))


@pytest.mark.parametrize("holes", list(Holes))
@pytest.mark.parametrize("unused", list(Unused))
async def test_collect_disks_gives_each_disk_the_holes_and_unused_asked_for(
    ex: ModuleType, holes: Holes, unused: Unused
) -> None:
    provider, root = vm_tree()

    (disk,) = await ex.collect_disks(located(provider, root), holes=holes, unused=unused)

    assert (disk.holes, disk.unused) == (holes, unused)


async def test_collect_disks_lists_the_tree_with_one_walk(ex: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    provider, root = vm_tree()
    walked: list[str] = []
    real = provider.walk

    def walk(node: Any, *args: Any) -> Any:
        walked.append(node.name)
        return real(node, *args)

    monkeypatch.setattr(provider, "walk", walk)

    await ex.collect_disks(located(provider, root))

    assert walked == ["Devices"]


@pytest.mark.parametrize("unused", list(Unused))
async def test_export_disk_opens_the_disk_as_unused_says(ex: ModuleType, unused: Unused) -> None:
    content = ExtentContent(MIB, {0: b"x" * 4096})
    disk = source_disk(ex, "d", content, unused=unused)

    await ex.export_disk(disk, _CollectingSink(), "disk 1/1")

    assert disk.provider.reads == [("d", DiskReadOptions(unused=unused))]


async def test_export_disk_of_a_disk_that_cannot_be_interpreted_restores_it_whole_and_warns(
    ex: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    content = ExtentContent(MIB, {0: b"x" * 4096})
    disk = source_disk(ex, "host-1/disk.img", content)
    disk.provider.fallback = DataCorruptError("the partition table is damaged")

    await ex.export_disk(disk, _CollectingSink(), "disk 1/1")

    err = capsys.readouterr().err
    assert "every block of 'host-1/disk.img' is restored" in err and "the partition table is damaged" in err


async def test_resolve_start_follows_a_human_ref_to_itsnode(ex: ModuleType) -> None:
    provider, root = vm_tree()

    repo = FakeRepo(provider, root)

    got = await ex.resolve_start(repo, browse_ref("repo", "src", "wl", "ver"))

    assert (got.provider, got.node) == (provider, root)
    assert [r.view for r in repo.located] == [BackupView()]  # where the disk images are


@pytest.mark.parametrize("level", ["root", "catalog", "workload"])
async def test_resolve_start_needs_the_ref_to_reach_a_version(ex: ModuleType, level: str) -> None:
    with pytest.raises(SystemExit, match="must reach a backup version"):
        await ex.resolve_start(FakeRepo(level=level), browse_ref("repo", "src"))


async def test_resolve_start_resolves_a_canonical_ref_through_its_version(ex: ModuleType) -> None:
    provider, root = vm_tree()
    ref = parse_ref("repo#@cat:1/wl:2/ver:abc")

    got = await ex.resolve_start(FakeRepo(provider, root), ref)

    assert (got.provider, got.node) == (provider, root)


async def test_resolve_start_rejects_a_raw_ref(ex: ModuleType) -> None:
    with pytest.raises(SystemExit, match="raw refs are not supported"):
        await ex.resolve_start(FakeRepo(), parse_ref("repo#@raw/x"))


def test_parse_ref_treats_a_bare_path_as_a_human_ref_with_no_segments(ex: ModuleType) -> None:
    assert ex.parse_ref("/backups/repo") == human_ref("/backups/repo")
    assert ex.parse_ref("/backups/repo#src/wl/ver") == browse_ref("/backups/repo", "src", "wl", "ver")


@pytest.mark.parametrize(("firmware", "expected"), [(Firmware.UEFI, "uefi"), (Firmware.BIOS, "bios")])
def test_firmware_of_takes_the_one_the_disks_boot_under(ex: ModuleType, firmware: Firmware, expected: str) -> None:
    assert ex.firmware_of(GuestInfo((), firmware, (), {}, None)) == expected


@pytest.mark.parametrize("guest", [None, GuestInfo((GuestOs.LINUX,), None, (), {}, None)])
def test_firmware_of_assumes_bios_with_a_warning_when_it_is_not_known(
    ex: ModuleType, capsys: pytest.CaptureFixture[str], guest: GuestInfo | None
) -> None:
    assert ex.firmware_of(guest) == "bios"
    assert "assuming legacy BIOS" in capsys.readouterr().err


async def test_open_repository_opens_a_local_path(ex: ModuleType) -> None:
    repo = FakeRepo()
    session = FakeSession([repo])

    got = await ex.open_repository(session, browse_ref("/backups/repo"), profile=None, key=None)

    assert got is repo
    assert session.calls == [("open", "/backups/repo")]


async def test_open_repository_goes_through_a_saved_profile_with_a_store_relative_root(
    ex: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_store_from_profile(name: str) -> tuple[str, str]:
        return ("store", name)

    monkeypatch.setattr(ex, "store_from_profile", fake_store_from_profile)
    session = FakeSession([FakeRepo()])

    await ex.open_repository(session, browse_ref("sub/path"), profile="my-profile", key=None)

    assert session.calls == [("open_store", ("store", "my-profile"), "sub/path")]


@pytest.mark.parametrize("count", [0, 2])
async def test_open_repository_needs_exactly_one_repository(ex: ModuleType, count: int) -> None:
    session = FakeSession([FakeRepo() for _ in range(count)])

    with pytest.raises(SystemExit, match=rf"expected one repository .* found {count}"):
        await ex.open_repository(session, browse_ref("/x"), profile=None, key=None)


async def test_open_repository_needs_a_key_for_an_encrypted_repository(ex: ModuleType) -> None:
    repo = FakeRepo()
    repo.is_encrypted = True

    with pytest.raises(SystemExit, match="encrypted; pass --key"):
        await ex.open_repository(FakeSession([repo]), browse_ref("/x"), profile=None, key=None)


async def test_open_repository_rejects_a_wrong_key(ex: ModuleType) -> None:
    repo = FakeRepo()
    repo.is_encrypted = True
    repo.key_ok = False

    with pytest.raises(SystemExit, match="key was rejected"):
        await ex.open_repository(FakeSession([repo]), browse_ref("/x"), profile=None, key="id@secret")


async def test_open_repository_unlocks_with_the_key(ex: ModuleType) -> None:
    repo = FakeRepo()
    repo.is_encrypted = True

    assert await ex.open_repository(FakeSession([repo]), browse_ref("/x"), profile=None, key="id@secret") is repo
    assert repo.keys == ["id@secret"]


_WINDOWS_UEFI = GuestInfo((GuestOs.WINDOWS,), Firmware.UEFI, (), {}, None)


async def test_plan_restore_takes_the_firmware_and_the_os_the_disks_hold(ex: ModuleType) -> None:
    provider, root = vm_tree()

    plan = await ex.plan_restore(
        FakeRepo(provider, root, guest=_WINDOWS_UEFI), browse_ref("repo", "s", "w", "v"), firmware="auto"
    )

    assert (plan.firmware, plan.os) == ("uefi", GuestOs.WINDOWS)
    assert [d.label for d in plan.disks] == ["host-1/disk.img"]
    assert provider.reads == []  # told by the SDK, nothing opened here


async def test_plan_restore_keeps_a_given_firmware_and_reads_no_guest_when_no_os_is_needed(
    ex: ModuleType,
) -> None:
    provider, root = vm_tree()
    repo = FakeRepo(provider, root, guest=_WINDOWS_UEFI)

    plan = await ex.plan_restore(repo, browse_ref("repo", "s", "w", "v"), firmware="bios")

    assert (plan.firmware, plan.os, plan.guest_read) == ("bios", None, False)
    assert repo.views_made[0].guest_calls == 0


async def test_plan_restore_with_a_given_firmware_and_no_os_needed_never_fails_on_the_guest(
    ex: ModuleType,
) -> None:
    provider, root = vm_tree()
    repo = FakeRepo(provider, root, guest=StorageBackendError("the store is offline"))

    plan = await ex.plan_restore(repo, browse_ref("repo", "s", "w", "v"), firmware="uefi")

    assert (plan.firmware, plan.os, plan.guest_read) == ("uefi", None, False)


async def test_plan_restore_raises_a_store_error_reading_the_guest_it_needs(ex: ModuleType) -> None:
    provider, root = vm_tree()
    repo = FakeRepo(provider, root, guest=StorageBackendError("the store is offline"))

    with pytest.raises(StorageBackendError, match="offline"):
        await ex.plan_restore(repo, browse_ref("repo", "s", "w", "v"), firmware="auto")


async def test_plan_restore_picks_no_os_of_disks_holding_several(
    ex: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    provider, root = vm_tree()
    guest = GuestInfo((GuestOs.WINDOWS, GuestOs.LINUX), Firmware.UEFI, (), {}, None)

    plan = await ex.plan_restore(
        FakeRepo(provider, root, guest=guest), browse_ref("repo", "s", "w", "v"), firmware="auto"
    )

    assert (plan.firmware, plan.os) == ("uefi", None)
    assert "several guest systems (windows, linux)" in capsys.readouterr().err


async def test_plan_restore_keeps_a_given_firmware_and_reads_the_os_when_it_is_needed(ex: ModuleType) -> None:
    provider, root = vm_tree()

    plan = await ex.plan_restore(
        FakeRepo(provider, root, guest=_WINDOWS_UEFI), browse_ref("repo", "s", "w", "v"), firmware="bios", need_os=True
    )

    assert (plan.firmware, plan.os) == ("bios", GuestOs.WINDOWS)


async def test_plan_restore_of_disks_nothing_is_known_of_assumes_bios(
    ex: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    provider, root = vm_tree()

    plan = await ex.plan_restore(FakeRepo(provider, root), browse_ref("repo", "s", "w", "v"), firmware="auto")

    assert (plan.firmware, plan.os) == ("bios", None)
    assert "assuming legacy BIOS" in capsys.readouterr().err


async def test_plan_restore_gives_the_disks_the_holes_and_unused_asked_for(ex: ModuleType) -> None:
    provider, root = vm_tree()
    plan = await ex.plan_restore(
        FakeRepo(provider, root),
        browse_ref("repo", "s", "w", "v"),
        firmware="bios",
        holes=Holes.ZERO,
        unused=Unused.KEEP,
    )

    assert plan.firmware == "bios"
    assert (plan.disks[0].holes, plan.disks[0].unused) == (Holes.ZERO, Unused.KEEP)
    assert provider.reads == []


def test_describe_plan_lists_the_disks_the_os_and_the_firmware(
    ex: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    ex.describe_plan(make_plan(ex, 30 * GIB, 512 * MIB, firmware="uefi", os=GuestOs.WINDOWS), requested_firmware="auto")
    ex.describe_plan(make_plan(ex, GIB, firmware="bios"), requested_firmware="bios")
    unread = dataclasses.replace(make_plan(ex, GIB, firmware="bios"), guest_read=False)
    ex.describe_plan(unread, requested_firmware="bios")

    assert capsys.readouterr().out.splitlines() == [
        "disk 1/2: disk-0  30.0 GiB",
        "disk 2/2: disk-1  512.0 MiB",
        "guest OS: windows",
        "firmware: UEFI (detected from the disks)",
        "disk 1/1: disk-0  1.0 GiB",
        "guest OS: unknown",
        "firmware: BIOS",
        "disk 1/1: disk-0  1.0 GiB",
        "firmware: BIOS",
    ]


# -- wait_until ------------------------------------------------------------------


async def test_wait_until_returns_the_first_answer_that_is_not_none(ex: ModuleType) -> None:
    answers = iter([None, None, "ready"])

    async def probe() -> str | None:
        return next(answers)

    assert await ex.wait_until(probe, what="the lease", limit=10, interval=0) == "ready"


async def test_wait_until_gives_up_after_the_limit(ex: ModuleType) -> None:
    async def probe() -> None:
        return None

    with pytest.raises(ex.RestoreError, match="the lease: still not done after 0s"):
        await ex.wait_until(probe, what="the lease", limit=0.01, interval=0)


async def test_wait_until_lets_the_probes_error_through(ex: ModuleType) -> None:
    async def probe() -> None:
        raise ex.RestoreError("the import failed")

    with pytest.raises(ex.RestoreError, match="the import failed"):
        await ex.wait_until(probe, what="the lease", limit=None)


# -- export_disk -----------------------------------------------------------------


async def test_export_disk_exports_the_disk_sparse_and_prints_a_summary(
    ex: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    content = ExtentContent(4 * MIB, {MIB: b"x" * MIB})
    disk = source_disk(ex, "d", content)
    seen: list[Holes] = []

    @faithful_to(BufferedExportSink)
    class Sink(BufferedExportSink):
        def __init__(self) -> None:
            super().__init__(MIB)
            self.data = bytearray()

        async def create_destination(self, logical_size: int, *, holes: Holes) -> None:
            seen.append(holes)

        async def flush_segment(self, segment: Any) -> None:
            self.data += await segment.read_all()

        async def finalize_destination(self) -> None:
            pass

        async def discard_destination(self) -> bool:
            return False

    sink = Sink()

    result = await ex.export_disk(disk, sink, "disk 1/1")

    assert seen == [Holes.LEAVE] and bytes(sink.data) == bytes(MIB) + b"x" * MIB + bytes(2 * MIB)
    assert result.logical_size == 4 * MIB
    assert capsys.readouterr().err.splitlines()[-1].startswith("disk 1/1: wrote 4.0 MiB of 4.0 MiB in ")
