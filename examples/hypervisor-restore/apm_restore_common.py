"""Shared plumbing of the hypervisor restore scripts: the repository side (resolve a ref, list its disks, read
the guest OS and firmware they hold), the options every script takes, and how a run reports and undoes its steps.

Every script reads the backup through this SDK and writes each disk into the hypervisor's own storage (a full
restore); the backup is never written. By default (``--unused omit``) a disk's blocks that no guest file system uses
are not restored: the guest's deleted files and the page file, hibernation file and shadow-copy area read as zeros
in the new VM, left unwritten where the target reads them as zeros (``--holes leave``) or written as zeros
(``--holes zero``). ``--unused keep`` restores every block.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import functools
import getpass
import signal
import ssl
import sys
import time
import uuid
import warnings
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass
from typing import Any, TextIO

from synology_apm_repo.sdk import (
    ApmRepoError,
    BackupView,
    BrowseView,
    DiskReadOptions,
    Elsewhere,
    Firmware,
    GuestInfo,
    GuestOs,
    Located,
    Missing,
    Node,
    NodeRef,
    RefKind,
    Repository,
    Session,
    UnitKind,
    UnitProvider,
    Unused,
    VersionFrame,
)
from synology_apm_repo.sdk.export import ExportOptions, ExportResult, ExportSink, ExportTuning, Holes, export_item
from synology_apm_repo.sdk.presentation import Progress, ProgressMeter, format_bytes
from synology_apm_repo.sdk.presentation.wording import other_view_message
from synology_apm_repo.sdk.profiles import store_from_profile

GIB = 1 << 30
BLOCK_SIZES = (512, 4096)


class RestoreError(Exception):
    """A step of the restore failed; the message says which and why."""


# --------------------------------------------------------------------------- #
# Command line
# --------------------------------------------------------------------------- #


def add_common_args(parser: argparse.ArgumentParser, *, disk_bus: bool = True) -> None:
    """The options every script shares; ``disk_bus`` adds ``--disk-bus`` for a hypervisor that offers a choice."""
    parser.add_argument(
        "ref",
        help="<path>#<source>/<workload>/<version> (display names) or a canonical <path>#@cat:N/wl:N/ver:UID ref, "
        "exactly as synology-apm-repo-cli takes it (with --profile, <path> is store-relative); every disk at or "
        "below it is restored. VM, PC and PS versions all work.",
    )
    parser.add_argument(
        "--profile",
        help="open a saved connection profile (see `synology-apm-repo-cli profile add`); the ref's <path> is then a "
        "store-relative sub-path instead of a filesystem path",
    )
    parser.add_argument("--key", help="repository key '<userKeyID>@<base64 userKey>' if encrypted")
    parser.add_argument("--dry-run", action="store_true", help="list the source disks and the firmware, then stop")
    parser.add_argument("--vm-name", help="name of the new VM")
    parser.add_argument("--cpus", type=int, default=1, help="vCPUs of the new VM (default: 1)")
    parser.add_argument("--memory-gib", type=int, default=2, help="RAM of the new VM in GiB (default: 2)")
    parser.add_argument(
        "--firmware",
        choices=("auto", "uefi", "bios"),
        default="auto",
        help="boot firmware of the new VM; auto takes the one the disks boot under: UEFI when a disk holds an EFI "
        "system partition, else BIOS (default)",
    )
    if disk_bus:
        parser.add_argument(
            "--disk-bus",
            choices=("sata", "scsi"),
            default="sata",
            help="bus of the new VM's disks (default: sata, which a guest backed up from another hypervisor is most "
            "likely to have a driver for)",
        )
    parser.add_argument(
        "--holes",
        choices=[h.value for h in Holes],
        default=Holes.LEAVE.value,
        help="how the ranges holding no data are written: leave leaves them unwritten where the target reads them as "
        "zeros, else writes zeros (default); zero writes zeros there",
    )
    parser.add_argument(
        "--unused",
        choices=[u.value for u in Unused],
        default=Unused.OMIT.value,
        help="the blocks no guest file system uses (deleted files' old contents, the page file, hibernation file and "
        "shadow-copy area): omit does not restore them, writing them as --holes says (default); keep restores them "
        "as backed up",
    )
    parser.add_argument("--insecure", action="store_true", help="do not verify the hypervisor's TLS certificate")


def check_common_args(parser: argparse.ArgumentParser, args: argparse.Namespace, required: tuple[str, ...]) -> None:
    """Rejects what the shared options cannot do. ``required`` names the script's own options that every run but a
    dry run needs."""
    if args.dry_run:
        return
    missing = [f"--{name.replace('_', '-')}" for name in ("vm_name", *required) if not getattr(args, name)]
    if missing:
        parser.error(f"required unless --dry-run: {', '.join(missing)}")
    if args.cpus < 1 or args.memory_gib < 1:
        parser.error("--cpus and --memory-gib must be at least 1")


def resolve_password(
    env: Mapping[str, str], variable: str, what: str, *, dry_run: bool, prompt: Callable[[str], str] = getpass.getpass
) -> str:
    """``variable`` from ``env``, else a prompt; a dry run needs none."""
    return env.get(variable) or ("" if dry_run else prompt(f"{what} password: "))


def parse_ref(value: str) -> NodeRef:
    """A bare path is accepted as a human ref with no segments (and then fails in ``resolve_start``)."""
    return NodeRef.parse(value, view=BrowseView()) if "#" in value else NodeRef.human(value, view=BrowseView())


def restore_name(prefix: str, vm_name: str) -> str:
    """A name for the temporary objects of one run: only characters every hypervisor accepts."""
    safe = "".join(c if (c.isascii() and c.isalnum()) or c in "-_" else "-" for c in vm_name)[:40]
    return f"{prefix}-{safe}-{uuid.uuid4().hex[:6]}"


# --------------------------------------------------------------------------- #
# Repository side
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class SourceDisk:
    """A disk image to restore: ``node`` of ``provider``, read as ``unused`` says, what holds no data written as
    ``holes`` says."""

    label: str
    node: Node
    size: int
    provider: UnitProvider
    holes: Holes = Holes.LEAVE
    unused: Unused = Unused.OMIT


async def resolve_start(repo: Repository, ref: NodeRef) -> Located:
    """The node a ``<path>#<source>/<workload>/<version>[/...]`` ref names among the version's backup items
    (``BackupView``), where its disk images are, and the version's views it is read through."""
    if ref.kind is RefKind.RAW:
        raise SystemExit("raw refs are not supported")
    frame = await repo.locate(ref.in_view(BackupView()))
    if not isinstance(frame, VersionFrame):
        raise SystemExit("REF must reach a backup version: <path>#<source>/<workload>/<version>")
    match frame.location:
        case Located() as located:
            return located
        case Elsewhere(match=match):
            raise SystemExit(other_view_message(match))
        case Missing(error=error):
            raise error


async def disk_images(start: Located) -> list[tuple[str, Node]]:
    """Every disk image at or below ``start``, with its path below it (its own name for ``start`` itself), in the
    tree's order: each folder's entries in turn, a subfolder's disks before those of the entries after it. The
    folders are listed by one walk of the subtree (``UnitProvider.walk``)."""
    if start.node.is_leaf:
        return [(start.node.name, start.node)] if start.node.kind == UnitKind.DISK_IMAGE else []
    entries: dict[NodeRef, list[Node]] = {}
    async with contextlib.aclosing(start.provider.walk(start.node)) as walk:
        async for batch in walk:
            if batch.failed is not None:
                raise batch.failed
            entries[batch.dir.ref] = batch.entries
    found: list[tuple[str, Node]] = []

    def visit(folder: Node, path: tuple[str, ...]) -> None:
        for child in entries.get(folder.ref, []):
            below = (*path, child.name)
            if not child.is_leaf:
                visit(child, below)
            elif child.kind == UnitKind.DISK_IMAGE:
                found.append(("/".join(below), child))

    visit(start.node, ())
    return found


async def collect_disks(
    start: Located, *, holes: Holes = Holes.LEAVE, unused: Unused = Unused.OMIT
) -> list[SourceDisk]:
    """Every disk image at or below ``start``: a VM's devices, a PC/PS version's disks, or one disk itself, each to
    be read as ``unused`` says and written as ``holes`` says (``export_disk``)."""
    disks = []
    for label, node in await disk_images(start):
        if node.size is None:
            raise SystemExit(f"disk {label!r} has no known size")
        disks.append(SourceDisk(label, node, node.size, start.provider, holes, unused))
    if not disks:
        raise SystemExit("REF contains no restorable disk images")
    return disks


def firmware_of(guest: GuestInfo | None) -> str:
    """``"uefi"`` or ``"bios"``: the firmware the disks boot under (``GuestInfo.firmware``), as a disk boots only
    under the firmware it was installed for; ``"bios"``, with a warning, when it is not known (``--firmware``
    overrides)."""
    if guest is None or guest.firmware is None:
        warn("the firmware the disks boot under is not known (no partition table read); assuming legacy BIOS")
        return "bios"
    return "uefi" if guest.firmware is Firmware.UEFI else "bios"


@dataclass(frozen=True)
class RestorePlan:
    disks: list[SourceDisk]
    firmware: str  # "uefi" or "bios"
    os: GuestOs | None = None  # the guest system, when the disks hold exactly one: what a script picks its OS type by
    guest_read: bool = True  # whether the guest system was read at all (not when nothing needed it)


async def open_repository(session: Session, ref: NodeRef, *, profile: str | None, key: str | None) -> Repository:
    """The one repository ``ref`` points into, opened (through a saved ``profile`` when given) and unlocked."""
    async with stage("opening repository"):
        if profile:
            repos = await session.open(await store_from_profile(profile), root=ref.repo_path)
        else:
            repos = await session.open(ref.repo_path)
    if len(repos) != 1:
        raise SystemExit(f"expected one repository at {ref.repo_path!r}, found {len(repos)}")
    repo = repos[0]
    if repo.is_encrypted:
        if not key:
            raise SystemExit("the repository is encrypted; pass --key")
        if not (await repo.set_key(key)).verification.ok:
            raise SystemExit("the repository key was rejected")
    return repo


async def plan_restore(
    repo: Repository,
    ref: NodeRef,
    *,
    firmware: str,
    holes: Holes = Holes.LEAVE,
    unused: Unused = Unused.OMIT,
    need_os: bool = False,
) -> RestorePlan:
    """The disks ``ref`` covers, to be read as ``unused`` and written as ``holes`` say, the firmware to give the new
    VM (``"auto"``: the one the disks boot under) and, when ``need_os``, the guest system they hold. The guest
    (``VersionViews.guest``, read from the disks' file systems and partition tables) is read only when the firmware
    is ``"auto"`` or the guest system is needed."""
    async with stage("resolving ref and listing disks"):
        start = await resolve_start(repo, ref)
        disks = await collect_disks(start, holes=holes, unused=unused)
    if firmware != "auto" and not need_os:
        return RestorePlan(disks, firmware, None, guest_read=False)
    async with stage("reading the guest system"):
        guest = await start.views.guest()
    systems = guest.systems if guest is not None else ()
    if len(systems) > 1:
        warn(f"the disks hold several guest systems ({', '.join(os.value for os in systems)}); none is picked")
    return RestorePlan(
        disks, firmware if firmware != "auto" else firmware_of(guest), systems[0] if len(systems) == 1 else None
    )


def describe_plan(plan: RestorePlan, *, requested_firmware: str) -> None:
    for index, disk in enumerate(plan.disks, 1):
        print(f"disk {index}/{len(plan.disks)}: {disk.label}  {format_bytes(disk.size)}")
    if plan.guest_read:
        print(f"guest OS: {plan.os.value if plan.os is not None else 'unknown'}")
    detected = " (detected from the disks)" if requested_firmware == "auto" else ""
    print(f"firmware: {plan.firmware.upper()}{detected}")


# --------------------------------------------------------------------------- #
# Exporting a disk
# --------------------------------------------------------------------------- #


class DiskProgress:
    """Progress line for one disk, rewritten in place on a tty. It counts planned bytes: holes, zero ranges and
    blocks left out by ``--unused omit`` are not in it."""

    def __init__(self, prefix: str, stream: TextIO | None = None) -> None:
        self._prefix = prefix
        self._stream = stream if stream is not None else sys.stderr
        self._tty = self._stream.isatty()
        self._meter = ProgressMeter(self._render, min_interval=0.5 if self._tty else 10.0)

    async def update(self, done: int, total: int) -> None:
        await self._meter.update(Progress(phase="reading", determinate=True, done=done, total=total, unit="bytes"))

    def _emit(self, text: str, *, final: bool) -> None:
        if self._tty:
            print(f"\r{text}\033[K", end="\n" if final else "", file=self._stream, flush=True)
        else:
            print(text, file=self._stream, flush=True)

    async def _render(self, progress: Progress) -> None:
        self._emit(self.line(progress), final=False)

    def line(self, progress: Progress) -> str:
        done, total = progress.done, progress.total or 0
        shown = self._meter.formatted("bytes")
        parts = [
            self._prefix,
            f"{100 * done // total if total else 100:3d}%",
            f"{format_bytes(done)}/{format_bytes(total)}",
            shown.rate,
            f"ETA {shown.eta}" if shown.eta else "",
            f"elapsed {shown.elapsed}",
        ]
        return "  ".join(part for part in parts if part)

    def finish(self) -> None:
        latest = self._meter.latest
        if latest is not None:
            self._emit(self.line(latest), final=True)


async def export_disk(
    disk: SourceDisk, sink: ExportSink, label: str, *, tuning: ExportTuning | None = None
) -> ExportResult:
    """``export_item`` of ``disk`` into ``sink``, read as ``disk.unused`` says (a disk whose file systems cannot be
    interpreted is read whole, with a warning) and what holds no data written as ``disk.holes`` says, with a progress
    line and a closing summary."""
    progress = DiskProgress(label)
    started = time.monotonic()
    options = ExportOptions(holes=disk.holes, progress=progress.update, tuning=tuning or ExportTuning())
    done = await export_item(disk.provider, disk.node, sink, options, disk=DiskReadOptions(unused=disk.unused))
    progress.finish()
    if done.opened.fallback is not None:
        unknown = f"its file systems' used blocks unknown: {done.opened.fallback.safe_message}"
        warn(f"every block of {disk.label!r} is restored, {unknown}")
    result = done.result
    seconds = max(time.monotonic() - started, 1e-9)
    print(
        f"{label}: wrote {format_bytes(result.bytes_written)} of {format_bytes(result.logical_size)} in "
        f"{seconds:.0f}s ({format_bytes(int(result.bytes_written / seconds))}/s)",
        file=sys.stderr,
    )
    return result


# --------------------------------------------------------------------------- #
# Running the steps
# --------------------------------------------------------------------------- #


class Rollback:
    """Undo steps for the resources created so far. If the ``async with`` body raises (Ctrl-C included), they
    run newest-first; a step that fails is attached to the original error as a note, so the original error is
    the one that surfaces."""

    def __init__(self) -> None:
        self._steps: list[Callable[[], Awaitable[object]]] = []

    def add(self, step: Callable[..., Awaitable[object]], *args: Any) -> None:
        self._steps.append(functools.partial(step, *args))

    def clear(self) -> None:
        """The body succeeded: nothing to undo."""
        self._steps.clear()

    async def __aenter__(self) -> Rollback:
        return self

    async def __aexit__(self, exc_type: object, exc: BaseException | None, tb: object) -> None:
        if exc is not None:
            for step in reversed(self._steps):
                try:
                    await step()
                except Exception as failure:  # noqa: BLE001
                    exc.add_note(f"rollback step failed: {failure}")


@contextlib.asynccontextmanager
async def stage(label: str, *, tick_seconds: float | None = None) -> AsyncIterator[None]:
    """Announces a slow step and reports its elapsed time while it runs: a remote repository can take minutes to
    open or list, and silence looks like a hang."""
    started = time.monotonic()
    interval = tick_seconds if tick_seconds is not None else (5.0 if sys.stderr.isatty() else 15.0)

    async def tick() -> None:
        while True:
            await asyncio.sleep(interval)
            print(f"{label}... {time.monotonic() - started:.0f}s elapsed", file=sys.stderr, flush=True)

    print(f"{label}...", file=sys.stderr, flush=True)
    ticker = asyncio.create_task(tick())
    try:
        yield
    finally:
        ticker.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ticker
    print(f"{label}: {time.monotonic() - started:.0f}s", file=sys.stderr, flush=True)


async def wait_until[T](
    probe: Callable[[], Awaitable[T | None]],
    *,
    what: str,
    limit: float | None,
    interval: float = 2.0,
) -> T:
    """Awaits ``probe`` every ``interval`` seconds until it returns something other than ``None``, and returns that.

    Raises:
        RestoreError: Still waiting after ``limit`` seconds (``None``: no limit).
    """
    try:
        async with asyncio.timeout(limit):
            while True:
                result = await probe()
                if result is not None:
                    return result
                await asyncio.sleep(interval)
    except TimeoutError:
        raise RestoreError(f"{what}: still not done after {limit:.0f}s") from None


def tls_context(*, insecure: bool) -> ssl.SSLContext:
    """The TLS context of the hypervisor's HTTPS endpoints; ``insecure`` checks no certificate."""
    context = ssl.create_default_context()
    if insecure:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    return context


def warn(message: str) -> None:
    print(f"warning: {message}", file=sys.stderr, flush=True)


def run_main(
    restore: Callable[[argparse.Namespace, str], Coroutine[Any, Any, None]], args: argparse.Namespace, password: str
) -> None:
    """Runs ``restore`` and turns a failed step into a one-line error. Ctrl-C and SIGTERM cancel it, so what the
    run created is removed by its ``Rollback``; a rollback step that fails is printed either way."""
    if args.insecure:
        # urllib3 warns on every request; --insecure already says the certificate is not checked.
        warnings.filterwarnings("ignore", message="Unverified HTTPS request")

    left_behind: list[str] = []

    async def cancellable() -> None:
        task = asyncio.current_task()
        assert task is not None
        with contextlib.suppress(NotImplementedError):  # no signal handlers on Windows' event loop
            asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
        try:
            await restore(args, password)
        except asyncio.CancelledError as exc:
            # asyncio.run raises a new exception for a cancelled task, without these notes.
            left_behind.extend(getattr(exc, "__notes__", []))
            raise

    started = time.monotonic()
    try:
        asyncio.run(cancellable())
    except (ApmRepoError, RestoreError) as exc:
        for note in getattr(exc, "__notes__", []):
            print(note, file=sys.stderr)
        raise SystemExit(f"error: {exc}") from exc
    except (KeyboardInterrupt, asyncio.CancelledError):
        for note in left_behind:
            print(note, file=sys.stderr)
        outcome = (
            "some of what this run created was left behind" if left_behind else "what this run created was removed"
        )
        raise SystemExit(f"interrupted; {outcome}") from None
    print(f"done in {time.monotonic() - started:.0f}s", file=sys.stderr)
