"""``AppEffects``: the app-level store's ``perform`` -- starts an export
worker, holds or releases an export's views, cancels a worker group, or calls
``App.notify()``.

``_run_export`` is the App-hosted export worker body (one item, by ``export_item``,
or a folder); it reports progress and completion as ``core.app.msg`` dispatches.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
from typing import TYPE_CHECKING, Any, assert_never

from textual.app import App
from textual.worker import Worker

from synology_apm_repo.browser.core.app.cmd import AppCmd, CancelGroup, HoldViews, Notify, ReleaseViews, RunExport
from synology_apm_repo.browser.core.app.model import ExportTarget, JobOutcome
from synology_apm_repo.browser.core.app.msg import AppMsg, ExportFinished, ExportProgressed
from synology_apm_repo.browser.core.keys import JobId
from synology_apm_repo.browser.runtime.resources import ResourceTable
from synology_apm_repo.browser.strings import EXPORT_SCANNING_TEXT
from synology_apm_repo.browser.widgets.worker_progress import run_worker_no_progress
from synology_apm_repo.sdk import DiskReadOptions, UnitProvider
from synology_apm_repo.sdk.export import (
    ExportOptions,
    ExportProgressCallback,
    ExportResult,
    ExportWarning,
    LocalFileSink,
    Overwrite,
    TreeItem,
    TreeProblem,
    export_item,
    plan_tree_export,
    preflight_tree,
    run_tree_export,
)
from synology_apm_repo.sdk.presentation import (
    ExportTracker,
    Progress,
    ProgressMeter,
    folder_destination_problem,
    format_bytes,
    is_out_of_space,
    pluralize,
    reading_progress_callback,
    safe,
    single_destination_message,
    single_destination_problem,
    size_summary,
    unfinished_folder_note,
    visible,
)
from synology_apm_repo.sdk.presentation.wording import incomplete_text

if TYPE_CHECKING:
    from synology_apm_repo.browser.runtime.store import Store


_NOTES_SHOWN = 5


def _metadata_notes(warnings: list[ExportWarning], own: str) -> list[str]:
    """A note per metadata warning, the item or folder exported itself shown as ``own``."""
    return [f"metadata {safe(item.relative or own)}: {safe(item.description)}" for item in warnings]


def _fallback_note(name: str, reason: str) -> str:
    """The note that disk image ``name`` was restored whole although only its used blocks
    were asked for."""
    return f"every block of {safe(name)} restored, its file systems' used blocks unknown: {safe(reason)}"


def _error_outcome(message: str, status: str | None = None) -> JobOutcome:
    return JobOutcome(
        notify_message=message, notify_severity="error", status_text=f"[red]error:[/red] {safe(status or message)}"
    )


class AppEffects:
    def __init__(self, app: App[None], store: Store[Any, AppMsg, AppCmd], resources: ResourceTable) -> None:
        self._app = app
        self._resources = resources
        #: Held shared for a whole export: ``Repository.invalidate_caches()`` replaces the
        #: db connections an export reads through.
        self._load_gate = resources.load_gate
        self._store = store

    def perform(self, cmd: AppCmd) -> None:
        match cmd:
            case RunExport():
                # functools.partial, not a lambda: Worker._run_async needs
                # inspect.iscoroutinefunction to hold. No breadcrumb spinner:
                # an export has its own progress UI.
                _worker: Worker[None] = run_worker_no_progress(
                    self._app, functools.partial(self._run_export, cmd), group=cmd.group, name=f"export-{cmd.job_id}"
                )
            case CancelGroup(group=group):
                self._app.workers.cancel_group(self._app, group)
            case HoldViews(views=handle):
                self._resources.hold_views(handle)
            case ReleaseViews(views=handle):
                _release: Worker[None] = run_worker_no_progress(
                    self._app, functools.partial(self._resources.release_views, handle), name=f"release-{handle}"
                )
            case Notify(message=message, severity=severity, title=title):
                self._app.notify(message, severity=severity, title=title or "")
            case _:
                assert_never(cmd)

    async def _run_export(self, cmd: RunExport) -> None:
        """One item or a folder; whichever way it ends, the job is reported finished exactly
        once, and the export's hold on the views (``HoldViews``) ends."""
        target = cmd.target
        active = ExportTracker(cmd.dst)
        try:
            async with self._load_gate.shared():
                try:
                    outcome = await self._export(cmd, target, active)
                finally:
                    with contextlib.suppress(
                        Exception
                    ):  # a failing close must not turn a finished export into an error
                        await self._resources.release_views(target.views)
        except asyncio.CancelledError:
            # A second cancel can interrupt the wrap-up below; the job must still be reported finished.
            note = ""
            try:
                # run_export already aborted the sink; abort() is idempotent and repeats what it left behind.
                if (leftover := await active.leftover()) is not None:
                    note = f" ({leftover})"
            except Exception:  # noqa: BLE001 - a failing abort only costs the leftover note; it must not end the app
                pass
            finally:
                if (files := active.files_note()) is not None:
                    note += f" — {files}"
                message = f"{visible(target.name)}: cancelled{note}"
                status_text = f"[yellow]cancelled[/yellow]{safe(note)}"
                outcome = JobOutcome(notify_message=message, notify_severity="warning", status_text=status_text)
                self._store.dispatch(ExportFinished(job_id=cmd.job_id, outcome=outcome))
            raise  # a swallowed cancellation would break app shutdown
        except Exception as exc:  # noqa: BLE001
            # Broader than ApmRepoError: a content source can surface a raw
            # third-party parser failure too.
            detail = f"{visible(active.label)}: {exc}" if active.label else str(exc)
            try:
                if is_out_of_space(exc) and active.sink is not None:
                    detail = await active.out_of_space()
                elif (unfinished := await asyncio.to_thread(unfinished_folder_note, cmd.dst)) is not None:
                    detail = f"{detail} — {unfinished}"
            except Exception:  # noqa: BLE001 - a failing abort only costs the out-of-space detail; it must not end the app
                pass
            finally:  # a cancel that interrupts the abort above must not leave the job unreported
                outcome = _error_outcome(f"{target.name}: export failed — {detail}", detail)
                self._store.dispatch(ExportFinished(job_id=cmd.job_id, outcome=outcome))
            return
        self._store.dispatch(ExportFinished(job_id=cmd.job_id, outcome=outcome))

    def _meter(self, job_id: JobId, position: str = "", item: str = "") -> ProgressMeter:
        """A meter whose updates become ``ExportProgressed`` for ``job_id``."""

        async def on_meter_update(p: Progress) -> None:
            # Formatted here because core/ can't hold ProgressMeter's state.
            # "" means not yet knowable.
            size_text = format_bytes(p.total) if p.total is not None else ""
            text = meter.formatted(p.unit)
            self._store.dispatch(
                ExportProgressed(
                    job_id=job_id,
                    done=p.done,
                    total=p.total,
                    size_text=size_text,
                    rate_text=text.rate,
                    eta_text=text.eta,
                    elapsed_text=text.elapsed,
                    position=position,
                    item=item,
                )
            )

        meter = ProgressMeter(callback=on_meter_update)
        return meter

    async def _export(self, cmd: RunExport, target: ExportTarget, active: ExportTracker) -> JobOutcome:
        """Exports ``target`` through the views its export holds."""
        views = self._resources.views(target.views)
        if views is None:  # pragma: no cover - defensive; held since the export started
            return _error_outcome(f"{target.name}: export failed — the version is closed")
        provider = views.provider_for(target.node.ref)
        if target.node.is_leaf:
            return await self._export_item(cmd, provider, target, active)
        return await self._export_folder(cmd, provider, target, active)

    async def _export_item(
        self, cmd: RunExport, provider: UnitProvider, target: ExportTarget, active: ExportTracker
    ) -> JobOutcome:
        dst = cmd.dst
        # This UI has no --force equivalent, so an existing dst is refused.
        if (problem := single_destination_problem(dst, force=False)) is not None:
            return _error_outcome(f"{visible(target.name)}: export failed — {single_destination_message(dst, problem)}")
        active.sink = sink = LocalFileSink(dst)
        options = ExportOptions(holes=cmd.holes, progress=reading_progress_callback(self._meter(cmd.job_id)))
        done = await export_item(provider, target.node, sink, options, disk=DiskReadOptions(unused=cmd.unused))
        result, unit = done.result, done.opened.unit
        message = f"{visible(target.name)}: exported {format_bytes(result.bytes_written)} to {dst}"
        notes = _metadata_notes(done.warnings, dst.name)
        if done.opened.fallback is not None:
            notes.append(_fallback_note(dst.name, done.opened.fallback.safe_message))
        if unit.incomplete is not None:
            missing = incomplete_text(unit.incomplete)
            status_text = "\n".join(
                [f"[yellow]done, incomplete[/yellow] — {size_summary(result)}", safe(missing), *notes]
            )
            return JobOutcome(
                notify_message=f"{message} — incomplete: {missing}",
                notify_severity="warning",
                status_text=status_text,
            )
        if notes:
            status_text = "\n".join([f"[yellow]done with warnings[/yellow] — {size_summary(result)}", *notes])
            return JobOutcome(notify_message=message, notify_severity="warning", status_text=status_text)
        status_text = f"[green]done[/green] — {size_summary(result)}"
        return JobOutcome(notify_message=message, notify_severity="information", status_text=status_text)

    async def _export_folder(
        self, cmd: RunExport, provider: UnitProvider, folder: ExportTarget, active: ExportTracker
    ) -> JobOutcome:
        dst = cmd.dst
        failed = f"{visible(folder.name)}: export failed — "
        if (folder_problem := folder_destination_problem(dst)) is not None:
            return _error_outcome(f"{failed}{folder_problem}")
        self._store.dispatch(
            ExportProgressed(
                job_id=cmd.job_id,
                done=0,
                total=None,
                size_text="",
                rate_text="",
                eta_text="",
                elapsed_text="",
                position=EXPORT_SCANNING_TEXT,
            )
        )
        plan = await plan_tree_export(provider, folder.node, dst)
        # This UI has no --force equivalent, so a file already there stops the export.
        ready = await asyncio.to_thread(preflight_tree, plan, overwrite=Overwrite.REFUSE)
        if isinstance(ready, TreeProblem):
            return _error_outcome(f"{failed}{ready.message()}")
        total = len(plan.items)
        active.total = total

        def on_item_start(index: int, item: TreeItem, sink: LocalFileSink) -> ExportProgressCallback:
            active.item_started(sink, item.path, item.relative)
            position = f"file {index + 1} of {total}"
            self._store.dispatch(
                ExportProgressed(
                    job_id=cmd.job_id,
                    done=0,
                    total=item.node.size,
                    size_text=format_bytes(item.node.size) if item.node.size is not None else "",
                    rate_text="",
                    eta_text="",
                    elapsed_text="",
                    position=position,
                    item=item.relative,
                )
            )
            return reading_progress_callback(self._meter(cmd.job_id, position, item.relative))

        def on_item_done(_item: TreeItem, _result: ExportResult) -> None:
            active.item_finished()

        done = await run_tree_export(
            provider,
            ready,
            ExportOptions(holes=cmd.holes),
            disk=DiskReadOptions(unused=cmd.unused),
            on_item_start=on_item_start,
            on_item_done=on_item_done,
        )
        files = f"{len(done.exported)} {pluralize(len(done.exported), 'file')}"
        summary = f"{files}, {size_summary(done.totals)}"
        exported = f"{visible(folder.name)}: exported {files} to {dst}"
        notes = [
            *(f"incomplete {safe(item.relative)}: {safe(item.description)}" for item in done.incomplete),
            *(
                f"renamed {safe(item.relative)}: written as {safe(item.written)}"
                " (its own name is taken there or is not a file name there)"
                for item in done.renamed
            ),
            *(f"skipped {safe(item.relative)}: {item.description}" for item in done.skipped),
            *_metadata_notes(done.warnings, "."),
            *(_fallback_note(item.relative, item.reason.safe_message) for item in done.fallbacks),
        ]
        if not notes:
            return JobOutcome(
                notify_message=exported, notify_severity="information", status_text=f"[green]done[/green] — {summary}"
            )
        shown = notes[:_NOTES_SHOWN]
        if len(notes) > _NOTES_SHOWN:
            shown.append(f"... and {len(notes) - _NOTES_SHOWN} more")
        counts = ", ".join(
            f"{count} {label}"
            for count, label in (
                (len(done.skipped), "skipped"),
                (len(done.renamed), "renamed"),
                (len(done.incomplete), "incomplete"),
                (len(done.warnings), "metadata warnings"),
                (len(done.fallbacks), "disk images restored whole"),
            )
            if count
        )
        status_text = "\n".join([f"[yellow]done with {counts}[/yellow] — {summary}", *shown])
        return JobOutcome(notify_message=f"{exported}, {counts}", notify_severity="warning", status_text=status_text)
