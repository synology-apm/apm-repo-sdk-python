"""``update(model, msg) -> (model, cmds)`` for ``UnitScreen``'s store.

Every fetch result is checked against the model's current
``epoch``/``request`` first and dropped on a mismatch: a worker already past
its last ``await`` when cancelled still publishes."""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import assert_never

from synology_apm_repo.browser.core.keys import Epoch, RequestId, filter_closed, filter_text_changed, is_stale
from synology_apm_repo.browser.core.keys import next_request as _next_request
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
    DETAIL_SLOT,
    FOLDER_SIZE_SLOT,
    GOTO_SLOT,
    GUEST_SLOT,
    LIST_OVERVIEW_ITEM_CAP,
    LIST_OVERVIEW_MAX_CONCURRENT,
    PREVIEW_READ_LIMIT,
    PROVIDER_SLOT,
    UNIT_OPEN_SLOT,
    DetailIdle,
    DetailLoading,
    DetailState,
    FilterState,
    GotoState,
    GuestMounts,
    Landing,
    UnitModel,
    children_slot,
    has_pending_children,
)
from synology_apm_repo.browser.core.unit.msg import (
    ChildrenRequested,
    DetailRequested,
    DetailResolved,
    ExportRequested,
    FilterClosed,
    FilterOpened,
    FilterTextChanged,
    FolderSelected,
    FolderSized,
    FolderSizeFailed,
    FolderSizeRequested,
    GotoFailed,
    GotoInOtherView,
    GotoNotFound,
    GotoRequested,
    GotoResolved,
    GuestLoaded,
    GuestLoadFailed,
    PageDirection,
    PageLoaded,
    PageLoadFailed,
    PageRequested,
    RootLoaded,
    RootLoadFailed,
    RootRequested,
    UnitMsg,
    UnitOpened,
    UnitOpenFailed,
    UnitOpenRequested,
    VerboseSet,
    ViewSwitched,
)
from synology_apm_repo.browser.core.unit.select import preview_plan, unavailable_warning
from synology_apm_repo.browser.strings import (
    GOTO_REF_NOT_FOUND_WARNING,
    UNIT_NOTHING_SELECTED_WARNING,
    UNIT_PAGE_FIRST_WARNING,
    UNIT_PAGE_LAST_WARNING,
    UNIT_PAGE_LOADING_WARNING,
    UNIT_PAGE_NOTHING_LOADED_WARNING,
)
from synology_apm_repo.sdk import (
    CHILDREN_PAGE_SIZE,
    BackupView,
    BrowseView,
    ChildPage,
    Node,
    NodeRef,
    NodeRole,
    ObjectIndexView,
    View,
    VolumeFacts,
)
from synology_apm_repo.sdk.presentation import visible
from synology_apm_repo.sdk.presentation.wording import disk_usage_text, guest_unknown_text

_Result = tuple[UnitModel, tuple[UnitCmd, ...]]
"""What ``update`` and each ``_on_*`` handler return: the next model and the commands to run."""


def _reset(model: UnitModel, view: View, *, goto: GotoState | None, keep_views: bool) -> _Result:
    """Everything shown dropped for a root about to load in ``view``, and ``views``
    closed unless ``keep_views``; returns the model with the root load in flight under a
    new epoch, and the close."""
    new_epoch = Epoch(model.epoch + 1)
    request, model = _next_request(model)
    closing = [model.views] if model.views is not None and not keep_views else []
    new_model = dataclasses.replace(
        model,
        epoch=new_epoch,
        inflight={PROVIDER_SLOT: request},
        pending=frozenset(),
        views=model.views if keep_views else None,
        view=view,
        root=None,
        root_error=None,
        loaded={},
        node_index={},
        errors={},
        filter=None,
        selected=None,
        detail=None,
        guest=model.guest if keep_views else None,
        goto=goto,
        landing=None,
    )
    return new_model, tuple(CloseViews(views=handle) for handle in closing)


def _load_root(model: UnitModel, *, invalidate: bool, goto: GotoState | None) -> _Result:
    """Everything shown dropped and the version opened afresh, its root loaded in the
    view the model says, then ``goto`` resolved."""
    view = _root_view(model)
    model, closes = _reset(model, view, goto=goto, keep_views=False)
    cmd = LoadRoot(epoch=model.epoch, request=model.inflight[PROVIDER_SLOT], invalidate=invalidate, view=view)
    return model, (*closes, cmd)


def _switch_view(model: UnitModel, *, place: Node | None, goto: GotoState | None) -> _Result:
    """A version of disks read in its other view from the ``VersionViews`` held, landing
    where ``place`` is there, or on ``goto``."""
    views = model.views
    assert views is not None
    view = BrowseView() if isinstance(model.view, BackupView) else BackupView()
    model, closes = _reset(model, view, goto=goto, keep_views=True)
    cmd = SwitchView(epoch=model.epoch, request=model.inflight[PROVIDER_SLOT], views=views, view=view, place=place)
    return model, (*closes, cmd)


def _root_view(model: UnitModel) -> View:
    """The view a root load reads the version in."""
    if model.has_object_index:
        return ObjectIndexView() if model.verbose else BrowseView()
    return model.view


def _on_root_requested(model: UnitModel, msg: RootRequested) -> _Result:
    # A goto waiting for the root still waits; one being resolved read the
    # views this load replaces.
    goto = model.goto if model.goto is not None and model.root is None else None
    return _load_root(model, invalidate=msg.invalidate, goto=goto)


def _on_root_loaded(model: UnitModel, msg: RootLoaded) -> _Result:
    if is_stale(model.epoch, model.inflight, PROVIDER_SLOT, msg.epoch, msg.request):
        # Superseded: nothing else holds views it opened, so close them here.
        stale = () if msg.views == model.views else (CloseViews(views=msg.views),)
        return model, stale
    model = dataclasses.replace(
        model, views=msg.views, switchable=msg.switchable, root=msg.root, root_error=None, selected=msg.root.ref
    )
    goto = model.goto
    if goto is None and msg.place is not None and msg.place != msg.root.ref:
        goto = GotoState(target=msg.place)
    if goto is None:
        return model, ()
    # The view sees the pending goto as the root renders and leaves the
    # root collapsed for the landing.
    return _start_goto(model, GotoState(target=goto.target, root_expand_skipped=True))


def _load_page(model: UnitModel, node: Node, offset: int, size: int = CHILDREN_PAGE_SIZE) -> _Result:
    """Fetches ``node``'s ``size`` page from ``offset`` into its children slot."""
    slot = children_slot(node.ref)
    request, model = _next_request(model)
    views = model.views
    assert views is not None  # a node is only ever expandable once the root has loaded
    model = dataclasses.replace(model, inflight={**model.inflight, slot: request}, pending=model.pending | {slot})
    return model, (LoadPage(epoch=model.epoch, request=request, views=views, node=node, offset=offset, size=size),)


def _on_children_requested(model: UnitModel, msg: ChildrenRequested) -> _Result:
    if msg.node.ref in model.loaded or has_pending_children(model, msg.node.ref):
        # Already fetched (possibly empty) or in flight; callers re-request
        # freely.
        return model, ()
    return _load_page(model, msg.node, 0)


def _on_page_requested(model: UnitModel, msg: PageRequested) -> _Result:
    page = model.loaded.get(msg.node.ref)
    if page is None:
        return model, (Notify(message=UNIT_PAGE_NOTHING_LOADED_WARNING, severity="warning"),)
    if msg.direction is PageDirection.NEXT:
        offset, at_end = page.next_offset, UNIT_PAGE_LAST_WARNING
    else:
        offset, at_end = page.previous_offset, UNIT_PAGE_FIRST_WARNING
    if offset is None:
        return model, (Notify(message=at_end, severity="warning"),)
    if has_pending_children(model, msg.node.ref):
        return model, (Notify(message=UNIT_PAGE_LOADING_WARNING, severity="warning"),)
    # The page turned to has the size of the one shown, so its offset lands on a page boundary.
    return _load_page(model, msg.node, offset, page.size)


def _show_pages(model: UnitModel, pages: Mapping[NodeRef, ChildPage]) -> UnitModel:
    """``model`` showing ``pages`` in place of the pages shown for their nodes, their
    errors cleared; then, the only way ``loaded``, ``node_index``, ``errors`` and the
    children fetches change together, everything no page shown reaches any longer is
    dropped (what a replaced page held, with all that was open below it), and
    ``node_index`` is rebuilt from the pages kept. A fetch dropped here lands stale."""
    root = model.root
    assert root is not None  # pages only load below a root
    every = {**model.loaded, **pages}
    loaded: dict[NodeRef, ChildPage] = {}
    node_index: dict[NodeRef, Node] = {}
    reached = [root.ref]
    while reached:
        ref = reached.pop()
        page = every.get(ref)
        if page is None:
            continue
        loaded[ref] = page
        for child in page.children:
            node_index[child.ref] = child
            if not child.is_leaf:
                reached.append(child.ref)
    shown = node_index.keys() | {root.ref}
    errors = {ref: e for ref, e in model.errors.items() if ref in shown and ref not in pages}
    gone = {
        slot
        for slot in model.pending
        if isinstance(slot.key, NodeRef) and slot == children_slot(slot.key) and slot.key not in shown
    }
    inflight = {slot: r for slot, r in model.inflight.items() if slot not in gone}
    return dataclasses.replace(
        model, loaded=loaded, node_index=node_index, errors=errors, inflight=inflight, pending=model.pending - gone
    )


def _on_page_loaded(model: UnitModel, msg: PageLoaded) -> _Result:
    if is_stale(model.epoch, model.inflight, children_slot(msg.ref), msg.epoch, msg.request):
        # `pending` is left alone: a root reset cleared it, or it belongs
        # to the newer request for this slot.
        return model, ()
    model = dataclasses.replace(model, pending=model.pending - {children_slot(msg.ref)})
    model = _show_pages(model, {msg.ref: msg.page})
    if _wants_guest(model, msg):
        return _load_guest(model)
    return model, ()


def _wants_guest(model: UnitModel, msg: PageLoaded) -> bool:
    """Whether ``msg`` lists a version of disks' volumes whose mounts are neither read
    nor being read."""
    return (
        model.root is not None
        and msg.ref == model.root.ref
        and model.guest is None
        and GUEST_SLOT not in model.inflight
        and any(isinstance(child.of, VolumeFacts) for child in msg.page.children)
    )


def _load_guest(model: UnitModel) -> _Result:
    views = model.views
    assert views is not None  # a page only loads once the root has
    request, model = _next_request(model)
    model = dataclasses.replace(model, inflight={**model.inflight, GUEST_SLOT: request})
    return model, (LoadGuest(epoch=model.epoch, request=request, views=views),)


def _on_guest_loaded(model: UnitModel, msg: GuestLoaded) -> _Result:
    if is_stale(model.epoch, model.inflight, GUEST_SLOT, msg.epoch, msg.request):
        return model, ()
    guest = msg.guest
    if guest is None:
        shown = GuestMounts({})
    else:
        note = guest_unknown_text(guest.unknown) if guest.unknown is not None else None
        shown = GuestMounts(guest.mounts, note)
    return dataclasses.replace(model, guest=shown), ()


def _on_page_load_failed(model: UnitModel, msg: PageLoadFailed) -> _Result:
    if is_stale(model.epoch, model.inflight, children_slot(msg.ref), msg.epoch, msg.request):
        return model, ()
    model = dataclasses.replace(model, pending=model.pending - {children_slot(msg.ref)})
    if msg.ref in model.loaded:
        # A page turn's: the page shown stays.
        return model, (Notify(message=msg.message, severity="warning"),)
    # A first page's: an error leaf under `ref` (select.py's error_leaf_ref).
    return dataclasses.replace(model, errors={**model.errors, msg.ref: msg.message}), ()


def _start_goto(model: UnitModel, goto: GotoState) -> _Result:
    request, model = _next_request(model)
    assert model.views is not None
    resolve = ResolveGoto(
        epoch=model.epoch,
        request=request,
        views=model.views,
        # Read in the view shown.
        target=goto.target.in_view(model.view),
        page_size=CHILDREN_PAGE_SIZE,
    )
    return dataclasses.replace(model, goto=goto, inflight={**model.inflight, GOTO_SLOT: request}), (resolve,)


def _on_goto_requested(model: UnitModel, msg: GotoRequested) -> _Result:
    if model.root is None:
        # Resolved by _on_root_loaded.
        return dataclasses.replace(model, goto=GotoState(target=msg.target)), ()
    # A goto superseding one that kept the root collapsed inherits that, so
    # if it fails in turn the root still gets expanded.
    skipped = model.goto is not None and model.goto.root_expand_skipped
    return _start_goto(model, GotoState(target=msg.target, root_expand_skipped=skipped))


def _select_folder(model: UnitModel, folder: Node) -> _Result:
    """``FolderSelected``'s effect (see there), also a goto landing's."""
    if folder.role is NodeRole.LIST_OVERVIEW:
        return model, ()
    model = dataclasses.replace(model, selected=folder.ref)
    if folder.role is NodeRole.FLAT_CATEGORY:
        return _on_children_requested(model, ChildrenRequested(node=folder))
    return model, ()


def _on_goto_resolved(model: UnitModel, msg: GotoResolved) -> _Result:
    if is_stale(model.epoch, model.inflight, GOTO_SLOT, msg.epoch, msg.request):
        return model, ()
    # Each step's page holding the next step replaces whatever page it showed;
    # its children slot is cleared so an older fetch's result drops.
    pages = msg.path.pages_by_ref
    slots = {children_slot(ref) for ref in pages}
    model = _show_pages(
        dataclasses.replace(
            model,
            inflight={k: v for k, v in model.inflight.items() if k not in slots},
            pending=model.pending - slots,
            goto=None,
        ),
        pages,
    )
    chain = msg.path.chain
    target = msg.path.target
    # A leaf shows as a file-table row of its parent folder, expanded like
    # every other step whose children the goto loaded.
    folder = chain[-2] if target.is_leaf and len(chain) > 1 else target
    landing = (
        Landing(request=msg.request, folder=folder.ref)
        if folder is target
        else Landing(request=msg.request, folder=folder.ref, leaf=target.ref, expand=True)
    )
    model, select_cmds = _select_folder(dataclasses.replace(model, landing=landing), folder)
    model, detail_cmds = _on_detail_requested(model, DetailRequested(node=target))
    return model, (*select_cmds, *detail_cmds)


def _goto_ended_unlanded(model: UnitModel, request: RequestId, notify: Notify) -> _Result:
    """A goto that found nothing to land on; a root it left collapsed is
    expanded after all."""
    goto = model.goto
    landing = model.landing
    if goto is not None and goto.root_expand_skipped and model.root is not None:
        landing = Landing(request=request, folder=model.root.ref, expand=True)
    return dataclasses.replace(model, goto=None, landing=landing), (notify,)


def _on_unit_open_requested(model: UnitModel, msg: UnitOpenRequested) -> _Result:
    views = model.views
    if views is None or model.root is None:
        return model, ()
    if (warning := unavailable_warning(msg.node)) is not None:
        return model, (Notify(message=warning, severity="warning"),)
    request, model = _next_request(model)
    open_cmd = OpenUnit(epoch=model.epoch, request=request, views=views, node=msg.node, purpose=msg.purpose)
    return dataclasses.replace(model, inflight={**model.inflight, UNIT_OPEN_SLOT: request}), (open_cmd,)


def _on_export_requested(model: UnitModel, msg: ExportRequested) -> _Result:
    """The export dialog for ``msg.node``, or a warning when nothing is loaded to export
    from or its content is not in the backup."""
    views = model.views
    if views is None or model.root is None:
        return model, (Notify(message=UNIT_NOTHING_SELECTED_WARNING, severity="warning"),)
    if (warning := unavailable_warning(msg.node)) is not None:
        return model, (Notify(message=warning, severity="warning"),)
    return model, (OpenExport(views=views, node=msg.node),)


def _on_folder_size_requested(model: UnitModel, msg: FolderSizeRequested) -> _Result:
    views = model.views
    if views is None or model.root is None:
        return model, ()
    request, model = _next_request(model)
    size_cmd = SizeFolder(epoch=model.epoch, request=request, views=views, node=msg.node)
    return dataclasses.replace(model, inflight={**model.inflight, FOLDER_SIZE_SLOT: request}), (size_cmd,)


def _on_detail_requested(model: UnitModel, msg: DetailRequested) -> _Result:
    was_loading = model.detail is not None and isinstance(model.detail.body, DetailLoading)
    request, model = _next_request(model)
    inflight = {**model.inflight, DETAIL_SLOT: request}
    handle = model.views if model.root is not None else None
    fetch: LoadPreview | LoadListOverview
    plan = preview_plan(msg.node)
    fetches = plan is not None or msg.node.role is NodeRole.LIST_OVERVIEW
    if handle is None or not fetches:
        detail = DetailState(node=msg.node, body=DetailIdle())
        cancel = (CancelDetailFetch(),) if was_loading else ()
        return dataclasses.replace(model, inflight=inflight, detail=detail), cancel
    if plan is not None:
        fetch = LoadPreview(
            epoch=model.epoch,
            request=request,
            views=handle,
            node=msg.node,
            plan=plan,
            read_limit=PREVIEW_READ_LIMIT,
        )
    else:
        fetch = LoadListOverview(
            epoch=model.epoch,
            request=request,
            views=handle,
            node=msg.node,
            item_cap=LIST_OVERVIEW_ITEM_CAP,
            read_limit=PREVIEW_READ_LIMIT,
            max_concurrent=LIST_OVERVIEW_MAX_CONCURRENT,
        )
    detail = DetailState(node=msg.node, body=DetailLoading())
    return dataclasses.replace(model, inflight=inflight, detail=detail), (fetch,)


def update(model: UnitModel, msg: UnitMsg) -> _Result:
    match msg:
        case RootRequested():
            return _on_root_requested(model, msg)
        case ViewSwitched(place=place):
            if not model.switchable or model.root is None:
                return model, ()
            return _switch_view(model, place=place, goto=None)
        case RootLoaded():
            return _on_root_loaded(model, msg)
        case RootLoadFailed(epoch=epoch, request=request, message=message):
            if is_stale(model.epoch, model.inflight, PROVIDER_SLOT, epoch, request):
                return model, ()
            # Shown by the detail pane (detail_view), not a toast. A goto
            # waiting for this root is dropped rather than firing after some
            # later reload.
            return dataclasses.replace(model, root_error=message, goto=None), ()
        case ChildrenRequested():
            return _on_children_requested(model, msg)
        case PageRequested():
            return _on_page_requested(model, msg)
        case PageLoaded():
            return _on_page_loaded(model, msg)
        case PageLoadFailed():
            return _on_page_load_failed(model, msg)
        case GotoRequested():
            return _on_goto_requested(model, msg)
        case GotoResolved():
            return _on_goto_resolved(model, msg)
        case GotoNotFound(epoch=epoch, request=request):
            if is_stale(model.epoch, model.inflight, GOTO_SLOT, epoch, request):
                return model, ()
            return _goto_ended_unlanded(model, request, Notify(message=GOTO_REF_NOT_FOUND_WARNING, severity="warning"))
        case GotoInOtherView(epoch=epoch, request=request, found=found, message=message):
            if is_stale(model.epoch, model.inflight, GOTO_SLOT, epoch, request):
                return model, ()
            if not model.switchable or found.view == model.view:
                return _goto_ended_unlanded(
                    model, request, Notify(message=GOTO_REF_NOT_FOUND_WARNING, severity="warning")
                )
            model, cmds = _switch_view(model, place=None, goto=GotoState(target=found))
            return model, (*cmds, Notify(message=message))
        case GotoFailed(epoch=epoch, request=request, message=message):
            if is_stale(model.epoch, model.inflight, GOTO_SLOT, epoch, request):
                return model, ()
            return _goto_ended_unlanded(model, request, Notify(message=message, severity="warning"))
        case UnitOpenRequested():
            return _on_unit_open_requested(model, msg)
        case ExportRequested():
            return _on_export_requested(model, msg)
        case UnitOpened(epoch=epoch, request=request, unit=unit, purpose=purpose):
            if is_stale(model.epoch, model.inflight, UNIT_OPEN_SLOT, epoch, request):
                return model, ()
            return model, (ShowUnit(unit=unit, purpose=purpose),)
        case UnitOpenFailed(epoch=epoch, request=request, message=message):
            if is_stale(model.epoch, model.inflight, UNIT_OPEN_SLOT, epoch, request):
                return model, ()
            return model, (Notify(message=message, severity="warning"),)
        case GuestLoaded():
            return _on_guest_loaded(model, msg)
        case GuestLoadFailed(epoch=epoch, request=request, message=message):
            # Shown by the detail pane of a volume (detail_view), never a toast: browsing
            # goes on without the mounts.
            if is_stale(model.epoch, model.inflight, GUEST_SLOT, epoch, request):
                return model, ()
            return dataclasses.replace(model, guest=GuestMounts({}, message)), ()
        case FolderSizeRequested():
            return _on_folder_size_requested(model, msg)
        case FolderSized(epoch=epoch, request=request, node=node, usage=usage):
            if is_stale(model.epoch, model.inflight, FOLDER_SIZE_SLOT, epoch, request):
                return model, ()
            return model, (Notify(message=f"{visible(node.name)}: {disk_usage_text(usage)}"),)
        case FolderSizeFailed(epoch=epoch, request=request, message=message):
            if is_stale(model.epoch, model.inflight, FOLDER_SIZE_SLOT, epoch, request):
                return model, ()
            return model, (Notify(message=message, severity="warning"),)
        case FilterOpened(ref=ref):
            return dataclasses.replace(model, filter=FilterState(ref=ref)), ()
        case FilterTextChanged(text=text):
            return (
                filter_text_changed(model, lambda m: m.filter, lambda m, s: dataclasses.replace(m, filter=s), text),
                (),
            )
        case FilterClosed():
            return filter_closed(model, lambda m: m.filter, lambda m: dataclasses.replace(m, filter=None)), ()
        case FolderSelected(folder=folder):
            return _select_folder(model, folder)
        case DetailRequested():
            return _on_detail_requested(model, msg)
        case DetailResolved(epoch=epoch, request=request, body=body):
            if is_stale(model.epoch, model.inflight, DETAIL_SLOT, epoch, request) or model.detail is None:
                return model, ()
            return dataclasses.replace(model, detail=DetailState(node=model.detail.node, body=body)), ()
        case VerboseSet(verbose=verbose):
            return dataclasses.replace(model, verbose=verbose), ()
        case _:
            assert_never(msg)
