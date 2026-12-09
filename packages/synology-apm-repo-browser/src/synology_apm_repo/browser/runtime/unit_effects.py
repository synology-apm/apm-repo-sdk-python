"""``UnitEffects``: a ``UnitScreen``'s store's ``perform`` -- opens the version's
views and loads a root, switches view, loads a page of children or the detail
pane's preview or overview (or cancels that fetch), sizes a folder,
resolves a goto target, opens a leaf as a unit and hands it to the screen,
has the screen push the export dialog, closes discarded views, or shows a toast.

It takes a plain ``Widget`` plus narrow callables rather than ``UnitScreen``,
which ``runtime/`` can't import (``browser/README.md``).

Views closes run on the App in ``UNIT_VIEWS_CLOSE_GROUP`` (``CloseViews``), which
``ApmRepoBrowserApp.on_unmount`` drains before closing the session.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import assert_never

from textual.widget import Widget
from textual.widgets import DataTable, Tree
from textual.worker import Worker

from synology_apm_repo.browser.core.keys import ViewsHandle
from synology_apm_repo.browser.core.unit.cmd import (
    CancelDetailFetch,
    CloseViews,
    LoadGuest,
    LoadListOverview,
    LoadPage,
    LoadPreview,
    LoadRoot,
    Notify,
    OpenExport,
    OpenUnit,
    ResolveGoto,
    ShowUnit,
    SizeFolder,
    SwitchView,
    UnitCmd,
)
from synology_apm_repo.browser.core.unit.model import (
    DETAIL_GROUP,
    FOLDER_SIZE_GROUP,
    GOTO_GROUP,
    UNIT_OPEN_GROUP,
    DetailBody,
    DetailError,
    DetailIdle,
    DetailOverview,
    DetailPreview,
    UnitModel,
    UnitPurpose,
    detail_loading,
)
from synology_apm_repo.browser.core.unit.msg import (
    DetailResolved,
    FolderSized,
    FolderSizeFailed,
    GotoFailed,
    GotoInOtherView,
    GotoNotFound,
    GotoResolved,
    GuestLoaded,
    GuestLoadFailed,
    PageLoaded,
    PageLoadFailed,
    RootLoaded,
    RootLoadFailed,
    UnitMsg,
    UnitOpened,
    UnitOpenFailed,
)
from synology_apm_repo.browser.runtime.list_overview import load_list_overview
from synology_apm_repo.browser.runtime.preview import PreviewError, PreviewText, load_preview
from synology_apm_repo.browser.runtime.resources import ResourceTable
from synology_apm_repo.browser.runtime.store import Store
from synology_apm_repo.browser.view.reconcile import Binding, find_node
from synology_apm_repo.browser.widgets.progress_hint import DataTableLoadingRowSink, LoadingSink, TreeNodeLoadingSink
from synology_apm_repo.browser.widgets.worker_progress import run_worker_no_progress, run_worker_with_progress
from synology_apm_repo.sdk import (
    ApmRepoError,
    Catalog,
    ClosableUnitProvider,
    Elsewhere,
    Located,
    Node,
    NodeRef,
    Repository,
    RestorableUnit,
    Version,
    VersionViews,
    children_page,
    du,
    find_path_with_pages,
)
from synology_apm_repo.sdk.presentation.wording import other_view_message

#: The App-hosted worker group of every views close.
UNIT_VIEWS_CLOSE_GROUP = "unit-views-close"


class UnitEffects:
    def __init__(
        self,
        screen: Widget,
        resources: ResourceTable,
        store: Store[UnitModel, UnitMsg, UnitCmd],
        catalog: Catalog,
        version: Version,
        *,
        repo: Callable[[], Repository | None],
        file_table: Callable[[], DataTable[object]],
        unit_tree: Callable[[], Tree[Binding[NodeRef]]],
        detail_sink: Callable[[Callable[[], bool]], LoadingSink],
        show_unit: Callable[[RestorableUnit, UnitPurpose], None],
        open_export: Callable[[ViewsHandle, Node], None],
    ) -> None:
        self._screen = screen
        self._resources = resources
        self._store = store
        self._catalog = catalog
        self._version = version
        self._repo = repo
        self._file_table = file_table
        self._unit_tree = unit_tree
        self._detail_sink = detail_sink
        self._show_unit = show_unit
        self._open_export = open_export

    def perform(self, cmd: UnitCmd) -> None:
        match cmd:
            case LoadRoot():
                # The default breadcrumb sink: the screen's identity is what
                # is loading. It needs self._screen to be a NavigableScreen.
                _worker: Worker[None] = run_worker_with_progress(self._screen, functools.partial(self._load_root, cmd))
            case SwitchView():
                _worker = run_worker_with_progress(self._screen, functools.partial(self._switch_view, cmd))
            case LoadPage():
                # On the file table when the node is the selected folder,
                # else on its tree node: expanding a tree node doesn't
                # select it.
                sink: LoadingSink

                def _is_selected() -> bool:
                    return cmd.node.ref == self._store.model.selected

                if _is_selected():
                    sink = DataTableLoadingRowSink(self._file_table(), is_current=_is_selected)
                else:
                    tree = self._unit_tree()
                    sink = TreeNodeLoadingSink(find_node(tree.root, cmd.node.ref) or tree.root)
                _worker = run_worker_with_progress(self._screen, functools.partial(self._load_page, cmd), sink=sink)
            case LoadPreview():
                _worker = run_worker_with_progress(
                    self._screen,
                    functools.partial(self._load_preview, cmd),
                    sink=self._detail_sink(lambda: detail_loading(self._store.model, cmd.request)),
                    group=DETAIL_GROUP,
                    exclusive=True,
                )
            case LoadListOverview():
                _worker = run_worker_with_progress(
                    self._screen,
                    functools.partial(self._load_list_overview, cmd),
                    sink=self._detail_sink(lambda: detail_loading(self._store.model, cmd.request)),
                    group=DETAIL_GROUP,
                    exclusive=True,
                )
            case ResolveGoto():
                _worker = run_worker_with_progress(
                    self._screen, functools.partial(self._resolve_goto, cmd), group=GOTO_GROUP, exclusive=True
                )
            case LoadGuest():
                # A background annotation nobody asked for: no busy indicator, and the
                # volumes browse while it reads.
                _worker = run_worker_no_progress(self._screen, functools.partial(self._load_guest, cmd))
            case OpenUnit():
                _worker = run_worker_with_progress(
                    self._screen, functools.partial(self._open_unit, cmd), group=UNIT_OPEN_GROUP, exclusive=True
                )
            case SizeFolder():
                _worker = run_worker_with_progress(
                    self._screen, functools.partial(self._size_folder, cmd), group=FOLDER_SIZE_GROUP, exclusive=True
                )
            case ShowUnit(unit=unit, purpose=purpose):
                self._show_unit(unit, purpose)
            case OpenExport(views=views, node=node):
                self._open_export(views, node)
            case CancelDetailFetch():
                self._screen.workers.cancel_group(self._screen, DETAIL_GROUP)
            case CloseViews(views=handle):
                app = self._screen.app
                _worker = run_worker_no_progress(
                    app,
                    functools.partial(self._resources.release_views, handle),
                    group=UNIT_VIEWS_CLOSE_GROUP,
                    name=f"close-views-{handle}",
                )
            case Notify(message=message, severity=severity, title=title):
                self._screen.notify(message, severity=severity, title=title or "")
            case _:
                assert_never(cmd)

    async def _load_root(self, cmd: LoadRoot) -> None:
        repo = self._repo()
        assert repo is not None
        views: VersionViews | None = None
        try:
            if cmd.invalidate:
                # Exclusive: the gate waits for the browse screen's loads; this
                # screen's own workers were drained before RootRequested.
                async with self._resources.load_gate.exclusive():
                    await repo.invalidate_caches()
            async with self._resources.load_gate.shared():
                views = await self._catalog.open_version(self._version)
                root = (await views.provider(cmd.view)).root()
        except Exception as exc:  # noqa: BLE001
            # Any exception: an uncaught one would leave the root loading.
            if views is not None:
                await repo.release(views)
            self._store.dispatch(RootLoadFailed(epoch=cmd.epoch, request=cmd.request, message=str(exc)))
            return
        handle = self._resources.put_views(views, repo)
        switchable = views.other is not None
        self._store.dispatch(
            RootLoaded(epoch=cmd.epoch, request=cmd.request, views=handle, root=root, switchable=switchable)
        )

    async def _switch_view(self, cmd: SwitchView) -> None:
        views = self._resources.views(cmd.views)
        if views is None:  # pragma: no cover - defensive; the views outlive their switches
            return
        place = None
        try:
            async with self._resources.load_gate.shared():
                root = (await views.provider(cmd.view)).root()
                if cmd.place is not None and (switch := views.other) is not None:
                    # A place with no counterpart is the other view's root; an
                    # error here fails the switch like one reading the root.
                    place = await switch.counterpart(Located(views, cmd.place))
        except Exception as exc:  # noqa: BLE001
            # Any exception: an uncaught one would leave the root loading.
            self._store.dispatch(RootLoadFailed(epoch=cmd.epoch, request=cmd.request, message=str(exc)))
            return
        switchable = views.other is not None
        self._store.dispatch(
            RootLoaded(
                epoch=cmd.epoch, request=cmd.request, views=cmd.views, root=root, place=place, switchable=switchable
            )
        )

    def _provider(self, handle: ViewsHandle, node: Node) -> ClosableUnitProvider | None:
        """What read ``node``, of the views ``handle`` holds (``VersionViews.provider_for``);
        ``None`` once they are released."""
        views = self._resources.views(handle)
        return views.provider_for(node.ref) if views is not None else None

    async def _load_page(self, cmd: LoadPage) -> None:
        try:
            provider = self._provider(cmd.views, cmd.node)
            if provider is None:  # pragma: no cover - defensive; a handle only exists while its views are live
                return
            page = await children_page(provider, cmd.node, cmd.offset, cmd.size)
        except Exception as exc:  # noqa: BLE001
            # Any exception: a provider can raise a third-party parser's own.
            self._store.dispatch(
                PageLoadFailed(epoch=cmd.epoch, request=cmd.request, ref=cmd.node.ref, message=str(exc))
            )
            return
        self._store.dispatch(PageLoaded(epoch=cmd.epoch, request=cmd.request, ref=cmd.node.ref, page=page))

    async def _load_preview(self, cmd: LoadPreview) -> None:
        provider = self._provider(cmd.views, cmd.node)
        if provider is None:  # pragma: no cover - defensive; a handle only exists while its views are live
            return
        result = await load_preview(provider, cmd.node, cmd.plan, read_limit=cmd.read_limit)
        body: DetailBody
        match result:
            case PreviewText(text=text):
                body = DetailPreview(text)
            case PreviewError(message=message):
                body = DetailError(message)
            case None:
                body = DetailIdle()
        self._store.dispatch(DetailResolved(epoch=cmd.epoch, request=cmd.request, body=body))

    async def _load_list_overview(self, cmd: LoadListOverview) -> None:
        body: DetailBody
        try:
            provider = self._provider(cmd.views, cmd.node)
            if provider is None:  # pragma: no cover - defensive; a handle only exists while its views are live
                return
            overview = await load_list_overview(
                provider,
                cmd.node,
                item_cap=cmd.item_cap,
                read_limit=cmd.read_limit,
                max_concurrent=cmd.max_concurrent,
            )
        except Exception as exc:  # noqa: BLE001
            # Any exception, so the pane never stays loading.
            body = DetailError(str(exc))
        else:
            body = DetailOverview(rows=tuple(overview.rows), truncated=overview.truncated)
        self._store.dispatch(DetailResolved(epoch=cmd.epoch, request=cmd.request, body=body))

    async def _resolve_goto(self, cmd: ResolveGoto) -> None:
        views = self._resources.views(cmd.views)
        if views is None:  # pragma: no cover - defensive; a handle only exists while its views are live
            return
        target = cmd.target
        try:
            provider = await views.provider(target.view)
            found = await find_path_with_pages(provider, target, page_size=cmd.page_size)
            location = await views.locate(target.view, target) if found is None else None
        except Exception as exc:  # noqa: BLE001
            # Any exception: a provider can raise a third-party parser's own.
            self._store.dispatch(GotoFailed(epoch=cmd.epoch, request=cmd.request, message=str(exc)))
            return
        if found is not None:
            self._store.dispatch(GotoResolved(epoch=cmd.epoch, request=cmd.request, path=found))
        elif isinstance(location, Elsewhere):
            message = other_view_message(location.match)
            self._store.dispatch(
                GotoInOtherView(epoch=cmd.epoch, request=cmd.request, found=location.match.found, message=message)
            )
        else:
            self._store.dispatch(GotoNotFound(epoch=cmd.epoch, request=cmd.request))

    async def _load_guest(self, cmd: LoadGuest) -> None:
        views = self._resources.views(cmd.views)
        if views is None:  # pragma: no cover - defensive; a handle only exists while its views are live
            return
        try:
            guest = await views.guest()
        except Exception as exc:  # noqa: BLE001
            # Any exception: what the repository raises reading the disks.
            message = exc.safe_message if isinstance(exc, ApmRepoError) else str(exc)
            self._store.dispatch(GuestLoadFailed(epoch=cmd.epoch, request=cmd.request, message=message))
            return
        self._store.dispatch(GuestLoaded(epoch=cmd.epoch, request=cmd.request, guest=guest))

    async def _size_folder(self, cmd: SizeFolder) -> None:
        try:
            provider = self._provider(cmd.views, cmd.node)
            if provider is None:  # pragma: no cover - defensive; a handle only exists while its views are live
                return
            usage = await du(provider, cmd.node)
        except Exception as exc:  # noqa: BLE001
            # Any exception: opening a leaf to find its data can raise a third-party parser's own.
            message = exc.safe_message if isinstance(exc, ApmRepoError) else str(exc)
            self._store.dispatch(FolderSizeFailed(epoch=cmd.epoch, request=cmd.request, message=message))
            return
        self._store.dispatch(FolderSized(epoch=cmd.epoch, request=cmd.request, node=cmd.node, usage=usage))

    async def _open_unit(self, cmd: OpenUnit) -> None:
        try:
            provider = self._provider(cmd.views, cmd.node)
            if provider is None:  # pragma: no cover - defensive; a handle only exists while its views are live
                return
            unit = await provider.unit(cmd.node)
        except Exception as exc:  # noqa: BLE001
            # Any exception: unit() can raise a third-party parser's own.
            message = exc.safe_message if isinstance(exc, ApmRepoError) else str(exc)
            self._store.dispatch(UnitOpenFailed(epoch=cmd.epoch, request=cmd.request, message=message))
            return
        self._store.dispatch(UnitOpened(epoch=cmd.epoch, request=cmd.request, unit=unit, purpose=cmd.purpose))
