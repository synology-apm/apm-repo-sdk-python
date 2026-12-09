"""Unit tests for ``browser.runtime.app_effects.AppEffects``' folder export: ``StartExport`` of a folder
``ExportTarget`` through the real ``Store`` and ``core.app.update`` (plan -> preflight -> one file at a
time) through the views a screen holds in the ``ResourceTable``, held for the export; also a folder
export's queueing in ``core.app.update`` and ``ExportScreen``'s folder mode."""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, cast

from textual.app import App
from textual.widgets import Input, Static

from support.content_fakes import ReadsThroughRead
from support.fakes import faithful_to
from support.pilot import RUN_TEST_SIZE, SDK_TIMEOUT, UI_TIMEOUT, wait_for_screen, wait_until
from support.refs import browse_ref
from synology_apm_repo.browser.app import ApmRepoBrowserApp
from synology_apm_repo.browser.core.app.cmd import AppCmd, HoldViews, ReleaseViews, RunExport
from synology_apm_repo.browser.core.app.model import AppModel, ExportTarget, JobStatus
from synology_apm_repo.browser.core.app.msg import AppMsg, CancelJobRequested, StartExport
from synology_apm_repo.browser.core.app.update import update
from synology_apm_repo.browser.core.keys import ViewsHandle
from synology_apm_repo.browser.runtime.app_effects import AppEffects
from synology_apm_repo.browser.runtime.resources import ResourceTable
from synology_apm_repo.browser.runtime.store import Store
from synology_apm_repo.browser.screens.connect_dialog import ConnectDialog
from synology_apm_repo.browser.screens.export_screen import ExportScreen
from synology_apm_repo.sdk import Lack, Page, Unavailable, Unused, VersionViews
from synology_apm_repo.sdk.api import Repository, Session
from synology_apm_repo.sdk.errors import NotRestorableError
from synology_apm_repo.sdk.export import ExportContext, ExportResult, ExportWriter, Holes
from synology_apm_repo.sdk.presentation import quote
from synology_apm_repo.sdk.units.base import ContentSource, MissingFragments, Node, RestorableUnit
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.unit_provider import ClosableUnitProvider, UnitProvider
from unit.browser.unit_screen_fakes import FakeVersionViews


def _resources() -> ResourceTable:
    return ResourceTable(cast(Session, object()))


def _make_store(app: App[None], resources: ResourceTable) -> Store[AppModel, AppMsg, AppCmd]:
    effects: AppEffects

    def _perform(cmd: AppCmd) -> None:
        effects.perform(cmd)

    store: Store[AppModel, AppMsg, AppCmd] = Store(AppModel(), update, _perform)
    effects = AppEffects(app, store, resources)
    return store


def _ref(*segments: str) -> NodeRef:
    return browse_ref("repo", "ver", *segments)


def _folder_node(*segments: str) -> Node:
    return Node(ref=_ref(*segments), name=segments[-1] if segments else "ver", is_leaf=False)


def _file_node(*segments: str, name: str | None = None) -> Node:
    return Node(ref=_ref(*segments), name=name if name is not None else segments[-1], is_leaf=True, size=4)


@faithful_to(ContentSource)
class _Content(ReadsThroughRead):
    """Writes fixed bytes and sets ``started``, then blocks until cancelled (``block``) or raises ``fail``."""

    def __init__(self, data: bytes = b"data", *, block: bool = False, fail: Exception | None = None) -> None:
        self.size = len(data)
        self._data = data
        self._block = block
        self._fail = fail
        self.started = asyncio.Event()

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("not used in this test")

    def stream(self, block: int = 0) -> AsyncIterator[tuple[int, bytes]]:
        raise AssertionError("not used in this test")

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        await sink.write_at(0, self._data)
        await ctx.wrote(len(self._data))
        self.started.set()
        if self._block:
            await asyncio.Event().wait()
        if self._fail is not None:
            raise self._fail
        return ExportResult(bytes_written=len(self._data), logical_size=len(self._data), holes=0, zeros=0)


@faithful_to(UnitProvider)
class _Provider(UnitProvider):
    def __init__(
        self,
        children: dict[NodeRef, list[Node]],
        contents: dict[NodeRef, _Content],
        incomplete: dict[NodeRef, MissingFragments] | None = None,
    ) -> None:
        self._children = children
        self._contents = contents
        self._incomplete = incomplete or {}

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        return Page(self._children.get(node.ref, []))

    def root(self) -> Node:
        raise AssertionError("not used")

    async def _open(self, node: Node) -> RestorableUnit:
        if node.ref not in self._contents:
            raise NotRestorableError(f"{node.name!r} has no content")
        return RestorableUnit(
            ref=node.ref,
            name=node.name,
            is_leaf=True,
            content=self._contents[node.ref],
            incomplete=self._incomplete.get(node.ref),
        )


@faithful_to(Repository)
class _Repo:
    def __init__(self) -> None:
        self.released: list[object] = []

    async def release(self, owner: ClosableUnitProvider | VersionViews) -> None:
        self.released.append(owner)


def _folder_export(
    resources: ResourceTable,
    children: dict[NodeRef, list[Node]],
    contents: dict[NodeRef, _Content],
    *,
    name: str = "ver",
    provider: _Provider | None = None,
    repo: _Repo | None = None,
) -> tuple[ExportTarget, FakeVersionViews, _Repo]:
    """A folder export of the version root through views a screen holds in ``resources``
    (over ``provider``, by default one over ``children`` and ``contents``), the views and
    the repository releasing them."""
    views = FakeVersionViews(provider if provider is not None else _Provider(children, contents))
    repo = repo if repo is not None else _Repo()
    handle = resources.put_views(views, cast(Any, repo))
    return ExportTarget(handle, _folder_node(), name), views, repo


def _item_export(
    resources: ResourceTable, node: Node, content: _Content, provider: _Provider | None = None
) -> ExportTarget:
    """An export of item ``node`` reading ``content`` (through ``provider`` when given), through views a screen
    holds in ``resources``."""
    views = FakeVersionViews(provider if provider is not None else _Provider({}, {node.ref: content}))
    return ExportTarget(resources.put_views(views, cast(Any, _Repo())), node, node.name)


def _two_files() -> tuple[dict[NodeRef, list[Node]], dict[NodeRef, _Content]]:
    children = {_ref(): [_folder_node("d"), _file_node("top.txt")], _ref("d"): [_file_node("d", "f.txt")]}
    return children, {_ref("d", "f.txt"): _Content(b"FFFF"), _ref("top.txt"): _Content(b"TTTT")}


# -- AppEffects ---------------------------------------------------------------


async def test_a_folder_export_holds_the_load_gate_so_an_invalidation_waits_for_it(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        gate = resources.load_gate
        store = _make_store(app, resources)
        blocking = _Content(b"BBBB", block=True)
        target, _, _ = _folder_export(resources, {_ref(): [_file_node("b.txt")]}, {_ref("b.txt"): blocking})

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: blocking.started.is_set(), timeout=SDK_TIMEOUT, interval=0.02)

        invalidated = asyncio.Event()

        async def invalidate() -> None:
            async with gate.exclusive():
                invalidated.set()

        task = asyncio.create_task(invalidate())
        # Parked on the gate behind the export's shared hold: from here only a release can let it run.
        await wait_until(pilot, lambda: gate._exclusive_pending == 1 and gate._waiters, timeout=SDK_TIMEOUT)
        assert gate._shared == 1
        assert not invalidated.is_set()

        (job_id,) = store.model.jobs
        store.dispatch(CancelJobRequested(job_id=job_id))
        await wait_until(pilot, invalidated.is_set, timeout=SDK_TIMEOUT, interval=0.02)  # released on cancel
        await task


async def test_cancelling_while_the_views_are_released_does_not_report_a_finished_file_as_partial(
    tmp_path: Path,
) -> None:
    @faithful_to(Repository)
    class _SlowReleaseRepo(_Repo):
        async def release(self, owner: ClosableUnitProvider | VersionViews) -> None:
            self.released.append(owner)
            await asyncio.Event().wait()  # only a cancel ends this

    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        repo = _SlowReleaseRepo()
        target, _, _ = _folder_export(
            resources, {_ref(): [_file_node("a.txt")]}, {_ref("a.txt"): _Content(b"AAAA")}, repo=repo
        )

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await resources.release_views(target.views)  # the screen left: the export's release closes them
        await wait_until(pilot, lambda: bool(repo.released), timeout=SDK_TIMEOUT, interval=0.02)
        (job_id,) = store.model.jobs
        store.dispatch(CancelJobRequested(job_id=job_id))
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        assert store.model.recent[0].outcome.notify_message == "ver: cancelled — 1 of 1 file had been exported"
        assert (tmp_path / "out" / "a.txt").read_bytes() == b"AAAA"


async def test_a_folder_export_writes_each_item_through_the_screens_views_and_leaves_them_to_it(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        target, views, repo = _folder_export(resources, *_two_files())

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "information"
        assert outcome.notify_message == f"ver: exported 2 files to {tmp_path / 'out'}"
        assert "[green]done[/green] — 2 files" in outcome.status_text
        assert (tmp_path / "out" / "d" / "f.txt").read_bytes() == b"FFFF"
        assert (tmp_path / "out" / "top.txt").read_bytes() == b"TTTT"
        assert views.provider_views == []  # read by what read the folder, opened nothing
        assert repo.released == [] and resources.views(target.views) is views
        await resources.release_views(target.views)  # the screen leaves
        assert repo.released == [views]


async def test_a_screen_leaving_mid_export_leaves_its_views_open_until_the_export_ends(tmp_path: Path) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        blocking = _Content(b"BBBB", block=True)
        target, views, repo = _folder_export(resources, {_ref(): [_file_node("b.txt")]}, {_ref("b.txt"): blocking})

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: blocking.started.is_set(), timeout=SDK_TIMEOUT, interval=0.02)
        await resources.release_views(target.views)
        assert repo.released == [] and resources.views(target.views) is views

        (job_id,) = store.model.jobs
        store.dispatch(CancelJobRequested(job_id=job_id))
        await wait_until(pilot, lambda: bool(repo.released), timeout=SDK_TIMEOUT, interval=0.02)
        assert repo.released == [views] and resources.views(target.views) is None


async def test_an_existing_destination_file_is_refused_before_anything_is_written(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        target, _, _ = _folder_export(resources, *_two_files())
        (tmp_path / "out").mkdir()
        (tmp_path / "out" / "top.txt").write_bytes(b"mine")

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "error"
        assert "1 of 2 destination files already exists" in outcome.notify_message
        assert (tmp_path / "out" / "top.txt").read_bytes() == b"mine"
        assert not (tmp_path / "out" / "d").exists()
        assert not resources._holds  # the hold ends on this path too


async def test_a_destination_that_is_a_file_is_refused(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        target, _, _ = _folder_export(resources, *_two_files())
        (tmp_path / "out").write_bytes(b"a file")

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        assert "is a file — exporting a folder needs a directory" in store.model.recent[0].outcome.notify_message
        assert not resources._holds


async def test_skipped_items_are_reported_as_a_warning(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        children = {
            _ref(): [
                _file_node("ok.txt"),
                dataclasses.replace(_file_node("empty.txt"), access=Unavailable(Lack.NO_CONTENT)),
            ]
        }
        target, _, _ = _folder_export(resources, children, {_ref("ok.txt"): _Content(b"OK")})

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "warning"
        assert outcome.notify_message.endswith("exported 1 file to " + str(tmp_path / "out") + ", 1 skipped")
        assert "skipped empty.txt: it has no content" in outcome.status_text


async def test_incomplete_and_skipped_items_are_both_reported(
    tmp_path: Path,
) -> None:
    class _Degraded(_Provider):
        async def _open(self, node: Node) -> RestorableUnit:
            unit = await super()._open(node)
            return dataclasses.replace(unit, incomplete=MissingFragments(1, 2)) if node.name == "disk.img" else unit

    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        children = {
            _ref(): [
                _file_node("disk.img"),
                dataclasses.replace(_file_node("empty.txt"), access=Unavailable(Lack.NO_CONTENT)),
            ]
        }
        degraded = _Degraded(children, {_ref("disk.img"): _Content(b"DISK")})
        target, _, _ = _folder_export(resources, children, {}, provider=degraded)

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "warning"
        assert outcome.notify_message.endswith(", 1 skipped, 1 incomplete")
        assert outcome.status_text.splitlines()[1:] == [
            "incomplete disk.img: 1 of 2 parts of this disk are missing from the backup; they read as zeros",
            "skipped empty.txt: it has no content",
        ]


async def test_renamed_items_are_reported_as_a_warning(tmp_path: Path) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        twin = dataclasses.replace(_file_node("b.txt"), name="a.txt")
        children = {_ref(): [_file_node("a.txt"), twin]}
        contents = {_ref("a.txt"): _Content(b"A"), _ref("b.txt"): _Content(b"B")}
        target, _, _ = _folder_export(resources, children, contents)

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "warning"
        assert outcome.notify_message.endswith("exported 2 files to " + str(tmp_path / "out") + ", 1 renamed")
        assert outcome.status_text.splitlines()[1:] == [
            "renamed a.txt: written as a (2).txt (its own name is taken there or is not a file name there)"
        ]
        assert (tmp_path / "out" / "a (2).txt").read_bytes() == b"B"


async def test_an_incomplete_single_item_finishes_as_a_warning(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        node, content = _file_node("disk.img"), _Content()
        provider = _Provider({}, {node.ref: content}, {node.ref: MissingFragments(1, 2)})
        unit = _item_export(resources, node, content, provider)

        store.dispatch(
            StartExport(target=unit, dst_text=str(tmp_path / "disk.img"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "warning"
        assert outcome.notify_message.endswith(
            "— incomplete: 1 of 2 parts of this disk are missing from the backup; they read as zeros"
        )
        assert (
            outcome.status_text.splitlines()[1]
            == "1 of 2 parts of this disk are missing from the backup; they read as zeros"
        )
        assert (tmp_path / "disk.img").read_bytes() == b"data"


async def test_a_failing_item_names_itself_and_stops_the_run(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        children = {_ref(): [_file_node("a.txt"), _file_node("b.txt"), _file_node("c.txt")]}
        contents = {
            _ref("a.txt"): _Content(b"AAAA"),
            _ref("b.txt"): _Content(b"BBBB", fail=ValueError("boom")),
            _ref("c.txt"): _Content(b"CCCC"),
        }
        target, _, _ = _folder_export(resources, children, contents)

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "error"
        part = tmp_path / "out.part"
        assert outcome.notify_message == (
            f"ver: export failed — b.txt: boom — the files exported so far are in {quote(str(part))}"
        )
        assert not (tmp_path / "out").exists()  # never a complete-looking output folder
        assert (part / "a.txt").exists()  # finished files stay
        assert not (part / "b.txt").exists()
        assert not (part / "b.txt.part").exists()
        assert not (part / "c.txt").exists()
        assert not resources._holds


async def test_cancelling_mid_folder_reports_how_far_it_got(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        blocking = _Content(b"BBBB", block=True)
        children = {_ref(): [_file_node("a.txt"), _file_node("b.txt")]}
        contents = {_ref("a.txt"): _Content(b"AAAA"), _ref("b.txt"): blocking}
        target, _, _ = _folder_export(resources, children, contents)

        store.dispatch(
            StartExport(target=target, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT)
        )
        await wait_until(pilot, lambda: blocking.started.is_set(), timeout=SDK_TIMEOUT, interval=0.02)
        (job_id,) = store.model.jobs
        assert store.model.jobs[job_id].file_text == "file 2 of 2 — b.txt"
        store.dispatch(CancelJobRequested(job_id=job_id))
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        outcome = store.model.recent[0].outcome
        assert outcome.notify_severity == "warning"
        assert "cancelled" in outcome.notify_message
        assert "1 of 2 files had been exported" in outcome.notify_message
        part = tmp_path / "out.part"
        assert (part / "a.txt").exists()
        assert not (part / "b.txt").exists()
        assert not (part / "b.txt.part").exists()
        assert not resources._holds


async def test_a_single_item_onto_a_directory_says_so(
    tmp_path: Path,
) -> None:
    app = App[None]()
    async with app.run_test() as pilot:
        resources = _resources()
        store = _make_store(app, resources)
        unit = _item_export(resources, _file_node("x.bin"), _Content())
        (tmp_path / "out").mkdir()

        store.dispatch(StartExport(target=unit, dst_text=str(tmp_path / "out"), holes=Holes.LEAVE, unused=Unused.OMIT))
        await wait_until(pilot, lambda: not store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)

        assert store.model.recent[0].outcome.notify_message == (
            f"x.bin: export failed — {tmp_path / 'out'} is a directory — a single item exports to a file path"
        )


# -- core update --------------------------------------------------------------


def test_a_folder_export_queues_behind_a_running_one_and_is_promoted_with_its_target() -> None:
    first = ExportTarget(ViewsHandle(1), _folder_node(), "first")
    second = ExportTarget(ViewsHandle(2), _folder_node(), "second")

    model, cmds = update(AppModel(), StartExport(target=first, dst_text="./a", holes=Holes.LEAVE, unused=Unused.OMIT))
    model, cmds_queued = update(
        model, StartExport(target=second, dst_text="./b", holes=Holes.LEAVE, unused=Unused.OMIT)
    )

    assert [type(cmd).__name__ for cmd in cmds_queued] == ["HoldViews", "Notify"]
    assert cmds_queued[0] == HoldViews(views=ViewsHandle(2))
    assert [job.status for job in model.jobs.values()] == [JobStatus.RUNNING, JobStatus.QUEUED]
    hold, run = cmds
    assert hold == HoldViews(views=ViewsHandle(1))
    assert isinstance(run, RunExport) and run.target is first

    from synology_apm_repo.browser.core.app.model import JobOutcome
    from synology_apm_repo.browser.core.app.msg import ExportFinished

    outcome = JobOutcome(notify_message="done", notify_severity="information", status_text="done")
    _, promoted = update(model, ExportFinished(job_id=run.job_id, outcome=outcome))

    runs = [cmd for cmd in promoted if isinstance(cmd, RunExport)]
    assert len(runs) == 1 and runs[0].target is second and runs[0].dst == Path("./b")


def test_a_queued_folder_export_cancelled_ends_its_hold_on_the_views() -> None:
    first = ExportTarget(ViewsHandle(1), _folder_node(), "first")
    second = ExportTarget(ViewsHandle(2), _folder_node(), "second")
    model, _ = update(AppModel(), StartExport(target=first, dst_text="./a", holes=Holes.LEAVE, unused=Unused.OMIT))
    model, _ = update(model, StartExport(target=second, dst_text="./b", holes=Holes.LEAVE, unused=Unused.OMIT))
    queued = next(job_id for job_id, job in model.jobs.items() if job.status is JobStatus.QUEUED)

    _, cmds = update(model, CancelJobRequested(job_id=queued))

    assert cmds[0] == ReleaseViews(views=ViewsHandle(2))


# -- the dialog ---------------------------------------------------------------


async def test_the_dialog_in_folder_mode_titles_the_folder_and_suggests_its_name() -> None:
    target = ExportTarget(ViewsHandle(1), _folder_node(), "Documents")
    app = ApmRepoBrowserApp()
    async with app.run_test(size=RUN_TEST_SIZE) as pilot:
        await wait_for_screen(pilot, ConnectDialog)
        app.push_screen(ExportScreen(target))
        await wait_until(
            pilot,
            lambda: isinstance(app.screen, ExportScreen) and bool(app.screen.query("#export-dst")),
            timeout=UI_TIMEOUT,
            interval=0.02,
        )

        assert app.screen.query_one("#export-dst", Input).value == "./Documents"
        rendered = " ".join(str(static.render()) for static in app.screen.query(Static))
        assert "Export folder: Documents" in rendered
        assert "Destination folder" in rendered


async def test_the_dialog_shows_which_file_is_being_exported_and_the_scanning_phase(
    tmp_path: Path,
) -> None:
    from textual.widgets import Button

    from synology_apm_repo.browser.strings import EXPORT_SCANNING_TEXT

    @faithful_to(UnitProvider)
    class _GatedProvider(_Provider):
        """Holds the export in its scanning phase until ``release`` is set, so the phase is observable."""

        def __init__(self, children: dict[NodeRef, list[Node]], contents: dict[NodeRef, _Content]) -> None:
            super().__init__(children, contents)
            self.release = asyncio.Event()

        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            await self.release.wait()
            return await super().children(node, offset, limit)

    provider = _GatedProvider({_ref(): [_file_node("b.txt")]}, {_ref("b.txt"): _Content(b"BBBB", block=True)})
    app = ApmRepoBrowserApp()
    async with app.run_test(size=RUN_TEST_SIZE) as pilot:
        await wait_for_screen(pilot, ConnectDialog)
        target, _, _ = _folder_export(app.resources, {}, {}, provider=provider)
        app.push_screen(ExportScreen(target))
        await wait_until(
            pilot,
            lambda: isinstance(app.screen, ExportScreen) and bool(app.screen.query("#export-start")),
            timeout=UI_TIMEOUT,
            interval=0.02,
        )
        dialog = app.screen
        dialog.query_one("#export-dst", Input).value = str(tmp_path / "out")
        dialog.query_one("#export-start", Button).press()
        rate = dialog.query_one("#export-rate", Static)

        await wait_until(pilot, lambda: str(rate.render()) == EXPORT_SCANNING_TEXT, timeout=SDK_TIMEOUT, interval=0.02)

        provider.release.set()
        await wait_until(pilot, lambda: "file 1 of 1 — b.txt" in str(rate.render()), timeout=SDK_TIMEOUT, interval=0.02)

        (job_id,) = app.store.model.jobs
        app.store.dispatch(CancelJobRequested(job_id=job_id))
        await wait_until(pilot, lambda: not app.store.model.jobs, timeout=SDK_TIMEOUT, interval=0.02)
