"""``synology-apm-repo-cli export <ref> -o FILE`` — export one item to a real file,
or a folder's items to a directory.

The output is written to ``<FILE>.part`` and only renamed to ``FILE`` on
success, so a failure or Ctrl-C never leaves a file named ``FILE`` that
looks complete but isn't; a folder export to a new folder is staged as a
whole, as ``<DIR>.part`` (its files under their own names), and an
unfinished one says where its files are.

**A folder REF** exports every item below it to ``DIR/<path below the folder>``,
one file at a time (``plan_tree_export`` decides what is left out). An item
whose name is taken there, or is not a file name there, is written under
another name and reported as renamed. An item whose content cannot be read
is skipped and reported, and the command then exits 1, as it does when a
folder's listing left something out. The first failure stops the run; files
already finished stay.

**``--json``** prints one object on stdout instead of the summary line:
``kind`` (``item``/``folder``), ``output``, and the byte counts (an item's
own, or a folder's ``totals`` plus one entry per ``exported`` file), with
``incomplete`` — a list of ``{path, reason}`` either way, a single item's
``path`` being the output's file name — and, for a folder, ``skipped`` and
``renamed`` (``{from, to}``: an item written under another name because
its own name is taken there or is not a file name there). Either way it has
``warnings`` when some metadata was not written (``{path, facet, stream?,
reason}``, ``facet`` ``null`` when none of it could be; what the destination has
no such thing for comes once per facet). A disk image's adds ``unused``
(``omit``/``keep``: what was applied) and ``unused_fallback`` (why its unused
blocks were restored although ``--unused omit`` was asked for, else ``null``);
a folder's has ``unused_fallbacks`` (``{path, reason}``), one per such disk image.

**``--holes``** decides how the ranges holding no data are written: ``leave``
(the default) leaves them as holes where the destination can have them,
``zero`` writes zeros there. **``--unused``** decides whether a disk image's
blocks that no guest file system uses are restored: ``omit`` (the default)
reads only the used blocks and writes the rest as ``--holes`` says, ``keep``
restores every block. So by default the guest's deleted files and the page
file, hibernation file and shadow-copy area are not restored. When the disk's
file systems cannot be interpreted, every block is restored and a warning says
why (hidden by ``--quiet`` for a single item). Every item is exported as
``export_item`` exports it, its metadata included; metadata that is not written
is a warning.

**``--acl``** also writes each item's ACL and owner, which are left out by
default: the guest's permissions then apply on this machine and may deny the
current user access to the export, its output folder included.

**Ctrl-C**: the export body runs as its own ``asyncio.Task``; the first
SIGINT cancels it for a clean unwind, the second exits immediately
(``os._exit()``). ``--keep-partial`` decides whether the ``.part`` file
survives a cancel or failure. The cancel report goes to stderr.

**Pre-existing destination**: an already-present ``FILE`` is refused
before anything is opened; ``--force`` overrides. For a folder REF every
file the export would replace is checked before the first one is written.
"""

from __future__ import annotations

import asyncio
import os
import signal
from collections.abc import Callable
from pathlib import Path
from typing import Annotated

import typer

from synology_apm_repo.cli.asyncio_support import typer_async
from synology_apm_repo.cli.browse import parse_ref_argument, resolve_reached
from synology_apm_repo.cli.consoles import console
from synology_apm_repo.cli.errors import ExitCode, err_console, fail
from synology_apm_repo.cli.options import KeyOption, NoBrowseOption, ObjectDbIdOption, ProfileOption, ref_view
from synology_apm_repo.cli.paging import render
from synology_apm_repo.cli.progress_render import build_progress_meter, finish_live_progress
from synology_apm_repo.cli.repo_session import cli_session, open_repo
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import (
    EXPORT_ACL_HELP,
    EXPORT_CONCURRENT_READS_HELP,
    EXPORT_FORCE_HELP,
    EXPORT_HOLES_HELP,
    EXPORT_KEEP_PARTIAL_HELP,
    EXPORT_OUTPUT_HELP,
    EXPORT_UNUSED_HELP,
    EXPORT_WORKERS_HELP,
    REF_HELP_EXPORT,
)
from synology_apm_repo.sdk import DiskReadOptions, OpenedItem, Reached, Unused
from synology_apm_repo.sdk.export import (
    MAX_EXPORT_WORKERS,
    Destination,
    ExportOptions,
    ExportProgressCallback,
    ExportResult,
    ExportTuning,
    ExportWarning,
    Holes,
    ItemExport,
    LocalFileSink,
    MetadataFacet,
    Overwrite,
    TreeExport,
    TreeItem,
    TreeProblem,
    export_item,
    plan_tree_export,
    preflight_tree,
    run_tree_export,
)
from synology_apm_repo.sdk.presentation import (
    ExportTracker,
    destination_state,
    folder_destination_problem,
    is_out_of_space,
    pluralize,
    reading_progress_callback,
    safe,
    single_destination_message,
    single_destination_problem,
    size_summary,
    unfinished_folder_note,
)
from synology_apm_repo.sdk.presentation.wording import incomplete_text


def _install_sigint_cancel[T](task: asyncio.Task[T]) -> Callable[[], None]:
    """Routes SIGINT into ``task.cancel()``; returns the undo callable.
    The second Ctrl-C exits immediately via ``os._exit()``.

    ``signal.signal()``, not ``loop.add_signal_handler()``, so the force quit
    stays immediate even during a synchronous stretch. The handler can
    interrupt a write to stderr (the progress line), so it writes its notices
    straight to file descriptor 2, never through ``sys.stderr``: re-entering
    that buffered writer raises ``RuntimeError``."""
    loop = asyncio.get_running_loop()
    sigint_count = 0

    def _on_sigint(signum: int, frame: object) -> None:
        nonlocal sigint_count
        sigint_count += 1
        if sigint_count == 1:
            loop.call_soon_threadsafe(task.cancel)
            os.write(2, b"\ncancelling... (press Ctrl-C again to force quit)\n")
        else:  # pragma: no cover - os._exit() below would kill pytest itself if this branch actually ran
            os.write(2, b"\nforce quit\n")
            # Bypasses all cleanup (atexit, finally blocks) — that's the point.
            os._exit(ExitCode.CANCELLED)

    previous_handler = signal.signal(signal.SIGINT, _on_sigint)

    def _restore() -> None:
        signal.signal(signal.SIGINT, previous_handler)

    return _restore


async def _export_tree(
    frame: Reached,
    *,
    output: Path,
    options: ExportOptions,
    disk: DiskReadOptions,
    keep_partial: bool,
    force: bool,
    state: CliState,
    active: ExportTracker,
) -> TreeExport:
    """Exports every item below the folder ``frame`` resolved to into the directory ``output``."""
    if (folder_problem := folder_destination_problem(output)) is not None:
        fail(folder_problem)
    plan = await plan_tree_export(frame.provider, frame.node, output)
    # Nothing is written until every destination is known to be usable; --force only replaces files.
    ready = await asyncio.to_thread(preflight_tree, plan, overwrite=_overwrite(force))
    if isinstance(ready, TreeProblem):
        fail(ready.message(force_hint=True))
    active.total = len(plan.items)

    def on_item_start(_index: int, item: TreeItem, sink: LocalFileSink) -> ExportProgressCallback:
        active.item_started(sink, item.path, item.relative)
        return reading_progress_callback(build_progress_meter(state))

    def on_item_done(_item: TreeItem, _result: ExportResult) -> None:
        finish_live_progress(state)
        active.item_finished()

    return await run_tree_export(
        frame.provider,
        ready,
        options,
        disk=disk,
        keep_partial=keep_partial,
        on_item_start=on_item_start,
        on_item_done=on_item_done,
    )


def _disk_read_json(opened: OpenedItem) -> dict[str, object]:
    """``--json``'s account of how a disk image was read; nothing for any other item."""
    if opened.unused is None:
        return {}
    fallback = opened.fallback.safe_message if opened.fallback is not None else None
    return {"unused": opened.unused.value, "unused_fallback": fallback}


def _warnings_json(warnings: list[ExportWarning]) -> dict[str, object]:
    """``--json``'s metadata that was not written: a ``warnings`` key only when there is some."""
    if not warnings:
        return {}
    return {
        "warnings": [
            {
                "path": item.relative,
                "facet": item.facet.value if item.facet is not None else None,
                **({"stream": item.stream} if item.stream is not None else {}),
                "reason": item.reason,
            }
            for item in warnings
        ]
    }


def _print_warnings(warnings: list[ExportWarning], *, own: str) -> None:
    """Each metadata warning on stderr, the item exported itself shown as ``own``."""
    for warning in warnings:
        err_console.print(f"[yellow]metadata[/yellow] {safe(warning.relative or own)}: {safe(warning.description)}")


def _overwrite(force: bool) -> Overwrite:
    """Whether ``--force`` lets the export replace a file already there."""
    return Overwrite.REPLACE if force else Overwrite.REFUSE


def _result_json(result: ExportResult) -> dict[str, int]:
    """``--json``'s byte counts of one export (``sink_wait_seconds`` is timing, left out)."""
    return {
        "bytes_written": result.bytes_written,
        "logical_size": result.logical_size,
        "holes": result.holes,
        "zeros": result.zeros,
    }


def _tree_json(done: TreeExport, output: Path) -> dict[str, object]:
    """``--json``'s report of a folder export."""
    return {
        "kind": "folder",
        "output": str(output),
        "totals": _result_json(done.totals),
        "exported": [{"path": item.relative, **_result_json(result)} for item, result in done.exported],
        "incomplete": [{"path": item.relative, "reason": item.description} for item in done.incomplete],
        "skipped": [{"path": item.relative, "reason": item.access.reason.value} for item in done.skipped],
        "renamed": [{"from": item.relative, "to": item.written} for item in done.renamed],
        **_warnings_json(done.warnings),
        "unused_fallbacks": [{"path": item.relative, "reason": item.reason.safe_message} for item in done.fallbacks],
    }


def _print_tree(done: TreeExport, output: Path, state: CliState) -> None:
    """The folder export's summary, then which items are incomplete, renamed or skipped,
    the metadata that was not written, and which disk images were restored whole."""
    if not state.quiet:
        files = f"{len(done.exported)} {pluralize(len(done.exported), 'file')}"
        console.print(f"[green]exported[/green] {files} to {output} ({size_summary(done.totals)})")
    for incomplete in done.incomplete:
        err_console.print(f"[yellow]incomplete[/yellow] {safe(incomplete.relative)}: {safe(incomplete.description)}")
    for renamed in done.renamed:
        err_console.print(
            f"[yellow]renamed[/yellow] {safe(renamed.relative)}: written as {safe(renamed.written)} "
            "(its own name is taken there or is not a file name there)"
        )
    for item in done.skipped:
        err_console.print(f"[yellow]skipped[/yellow] {safe(item.relative)}: {item.description}")
    _print_warnings(done.warnings, own=".")
    for fallback in done.fallbacks:
        err_console.print(_fallback_line(fallback.relative, fallback.reason.safe_message))


def _fallback_line(name: str, reason: str) -> str:
    """The warning that disk image ``name`` was restored whole although ``--unused omit``
    was asked for."""
    return (
        f"[yellow]warning: every block of {safe(name)} is restored, its file systems' "
        f"used blocks unknown: {safe(reason)}[/yellow]"
    )


def _report_tree(done: TreeExport, output: Path, state: CliState) -> None:
    """Reports the folder export (``--json`` or text); exits 1 when anything was skipped,
    or a folder's listing left something out (a folder note)."""
    render(console, state, json=_tree_json(done, output), human=lambda: _print_tree(done, output, state))
    if done.skipped:
        count = len(done.skipped)
        fail(f"{count} {pluralize(count, 'item')} {pluralize(count, 'was', 'were')} not exported")
    if left_out := [item for item in done.incomplete if item.left_out]:
        count = len(left_out)
        fail(f"{count} {pluralize(count, 'folder')} could not be exported whole")


def _metadata(*, acl: bool) -> frozenset[MetadataFacet]:
    """The metadata facets an export writes: the SDK's default, plus the ACL and owner
    with ``--acl``."""
    default = ExportOptions().metadata
    return default | {MetadataFacet.ACL, MetadataFacet.OWNER} if acl else default


def _tuning(*, workers: int | None, concurrent_reads: int | None) -> ExportTuning | None:
    """The ``ExportTuning`` the given flags ask for, the SDK's defaults for the rest; ``None`` when neither is given."""
    given = {
        name: value
        for name, value in (("workers", workers), ("max_concurrent_reads", concurrent_reads))
        if value is not None
    }
    return ExportTuning(**given) if given else None


@typer_async
async def export(
    ctx: typer.Context,
    ref: Annotated[str, typer.Argument(help=REF_HELP_EXPORT)],
    output: Annotated[Path, typer.Option("-o", "--output", help=EXPORT_OUTPUT_HELP)],
    key: KeyOption = None,
    holes: Annotated[Holes, typer.Option("--holes", help=EXPORT_HOLES_HELP)] = Holes.LEAVE,
    unused: Annotated[Unused, typer.Option("--unused", help=EXPORT_UNUSED_HELP)] = Unused.OMIT,
    acl: Annotated[bool, typer.Option("--acl", help=EXPORT_ACL_HELP)] = False,
    no_browse: NoBrowseOption = False,
    object_db_id: ObjectDbIdOption = None,
    keep_partial: Annotated[bool, typer.Option("--keep-partial", help=EXPORT_KEEP_PARTIAL_HELP)] = False,
    force: Annotated[bool, typer.Option("--force", help=EXPORT_FORCE_HELP)] = False,
    workers: Annotated[
        int | None, typer.Option("--workers", min=0, max=MAX_EXPORT_WORKERS, help=EXPORT_WORKERS_HELP)
    ] = None,
    concurrent_reads: Annotated[
        int | None, typer.Option("--concurrent-reads", min=1, help=EXPORT_CONCURRENT_READS_HELP)
    ] = None,
    profile: ProfileOption = None,
) -> None:
    """Export REF's content to OUTPUT: one item to a file, or a folder's items to a directory
    (each at its path below the folder; an item whose content cannot be read is skipped and
    reported, and the command then exits 1)."""
    state: CliState = ctx.obj
    parsed = parse_ref_argument(ref, ref_view(ctx, no_browse=no_browse, object_db_id=object_db_id))
    if destination_state(output) == "file" and not force:
        fail(
            f"{output} already exists — pass --force to overwrite it "
            "(only for a single item; a folder REF needs a directory)"
        )
    active = ExportTracker(output)
    tuning = _tuning(workers=workers, concurrent_reads=concurrent_reads) or ExportTuning()
    disk = DiskReadOptions(unused=unused)
    metadata = _metadata(acl=acl)
    on_export_progress = reading_progress_callback(build_progress_meter(state))

    def in_context(message: str) -> str:
        """A failure's message, led by the folder item being written and followed by
        where an unfinished folder export left its files."""
        if active.label:
            message = f"{active.label}: {message}"
        note = unfinished_folder_note(output)
        return f"{message} — {note}" if note else message

    async with cli_session(state, profile=profile, error_context=in_context) as cli:

        async def _do_export() -> ItemExport | TreeExport:
            """Everything a Ctrl-C should interrupt, discovery included."""
            repo = await open_repo(cli, parsed.fs_path, key)
            frame = await resolve_reached(repo, parsed.node_ref)
            if frame.node.is_leaf:
                if (problem := single_destination_problem(output, force=True)) is not None:
                    fail(single_destination_message(output, problem))
                active.sink = sink = LocalFileSink(
                    output,
                    Destination.replace(keep_partial=keep_partial)
                    if force
                    else Destination.new_file(keep_partial=keep_partial),
                )
                options = ExportOptions(holes=holes, progress=on_export_progress, tuning=tuning, metadata=metadata)
                return await export_item(frame.provider, frame.node, sink, options, disk=disk)
            return await _export_tree(
                frame,
                output=output,
                options=ExportOptions(holes=holes, tuning=tuning, metadata=metadata),
                disk=disk,
                keep_partial=keep_partial,
                force=force,
                state=state,
                active=active,
            )

        task = asyncio.create_task(_do_export())
        restore_sigint = _install_sigint_cancel(task)
        try:
            result = await task
        except asyncio.CancelledError:
            finish_live_progress(state)  # before printing, so the message doesn't land on the progress line
            # run_export already aborted the sink; abort() is idempotent and repeats what it left.
            leftover = await active.leftover(keep_partial_hint=True)
            err_console.print(f"[yellow]cancelled — {leftover}[/yellow]" if leftover else "[yellow]cancelled[/yellow]")
            if (files := active.files_note()) is not None:
                err_console.print(f"[yellow]{files}[/yellow]")
            if (unfinished := await asyncio.to_thread(unfinished_folder_note, output)) is not None:
                err_console.print(f"[yellow]{safe(unfinished)}[/yellow]")
            raise typer.Exit(code=ExitCode.CANCELLED) from None
        except OSError as exc:
            if not is_out_of_space(exc):
                raise  # any other OSError stays an unexpected failure
            finish_live_progress(state)
            fail(await active.out_of_space(keep_partial_hint=True), cause=exc)
        finally:
            restore_sigint()

    if isinstance(result, TreeExport):
        _report_tree(result, output, state)
        return
    unit = result.opened.unit
    incomplete = incomplete_text(unit.incomplete) if unit.incomplete is not None else None
    missing = [{"path": output.name, "reason": incomplete}] if incomplete is not None else []
    report = {
        "kind": "item",
        "output": str(output),
        **_result_json(result.result),
        **_disk_read_json(result.opened),
        "incomplete": missing,
        **_warnings_json(result.warnings),
    }
    render(console, state, json=report, human=lambda: _print_single(result, output, incomplete, state))


def _print_single(done: ItemExport, output: Path, incomplete: str | None, state: CliState) -> None:
    """The single-item export's summary line, then why it is incomplete if it is, the
    metadata that was not written, and why a disk image was restored whole."""
    if not state.quiet:
        console.print(f"[green]exported[/green] {output} ({size_summary(done.result)})")
    if incomplete is not None:
        err_console.print(f"[yellow]incomplete:[/yellow] {safe(incomplete)}")
    _print_warnings(done.warnings, own=output.name)
    if done.opened.fallback is not None and not state.quiet:
        err_console.print(_fallback_line(output.name, done.opened.fallback.safe_message))
