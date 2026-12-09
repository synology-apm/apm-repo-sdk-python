"""Unit tests for ``browser.core.unit.update``; each test asserts on the
returned ``(model, cmds)`` pair, with no Textual or effects layer."""

from __future__ import annotations

import dataclasses

import pytest

from support.refs import browse_ref
from synology_apm_repo.browser.content_preview import render_mail_preview
from synology_apm_repo.browser.core.keys import Epoch, RequestId, ViewsHandle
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
    DetailError,
    DetailIdle,
    DetailLoading,
    DetailPreview,
    DetailState,
    GotoState,
    GuestMounts,
    Landing,
    UnitModel,
    UnitPurpose,
    children_slot,
    detail_loading,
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
    UnitOpened,
    UnitOpenFailed,
    UnitOpenRequested,
    VerboseSet,
    ViewSwitched,
)
from synology_apm_repo.browser.core.unit.select import PreviewPlan
from synology_apm_repo.browser.core.unit.update import update
from synology_apm_repo.browser.strings import (
    GOTO_REF_NOT_FOUND_WARNING,
    UNIT_NOTHING_SELECTED_WARNING,
    UNIT_PAGE_FIRST_WARNING,
    UNIT_PAGE_LAST_WARNING,
    UNIT_PAGE_LOADING_WARNING,
    UNIT_PAGE_NOTHING_LOADED_WARNING,
)
from synology_apm_repo.sdk import BackupView, BrowseView, DiskUsage, ObjectIndexView
from synology_apm_repo.sdk.asynccache import Admit
from synology_apm_repo.sdk.units.base import (
    GuestInfo,
    GuestMount,
    Lack,
    Node,
    NodeRole,
    RestorableUnit,
    Unavailable,
    UnitKind,
    Unreadable,
    VolumeFacts,
)
from synology_apm_repo.sdk.units.content.saas_artifact import LazyArtifact
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.pages import CHILDREN_PAGE_SIZE, ChildPage
from synology_apm_repo.sdk.units.resolve import PagedPath


async def _unread_content(_: Admit) -> bytes:
    raise AssertionError("this test never reads a unit's content")


def _node(name: str = "item") -> Node:
    return Node(ref=browse_ref("repo", "root", name), name=name, is_leaf=False)


def _leaf(name: str = "leaf", **changes: object) -> Node:
    """A mail: a leaf with a preview."""
    node = Node(ref=browse_ref("repo", "root", name), name=name, is_leaf=True, kind=UnitKind.MAIL)
    return dataclasses.replace(node, **changes)  # type: ignore[arg-type]


def test_root_requested_bumps_epoch_and_mints_a_load_root_command() -> None:
    model = UnitModel()
    new_model, cmds = update(model, RootRequested(invalidate=False))

    assert new_model.epoch == Epoch(1)
    assert new_model.inflight == {PROVIDER_SLOT: RequestId(1)}
    assert cmds == (LoadRoot(epoch=Epoch(1), request=RequestId(1), invalidate=False, view=BrowseView()),)


@pytest.mark.parametrize(("verbose", "view"), [(True, ObjectIndexView()), (False, BrowseView())])
def test_a_version_with_an_object_index_reads_it_in_verbose_mode(
    verbose: bool, view: ObjectIndexView | BrowseView
) -> None:
    model = UnitModel(has_object_index=True, verbose=verbose, view=ObjectIndexView())
    new_model, cmds = update(model, RootRequested(invalidate=False))

    assert new_model.view == view
    assert cmds == (LoadRoot(epoch=Epoch(1), request=RequestId(1), invalidate=False, view=view),)


def test_root_requested_also_closes_the_views_already_open() -> None:
    model = UnitModel(views=ViewsHandle(7), root=_node())
    new_model, cmds = update(model, RootRequested(invalidate=True))

    assert new_model.views is None
    assert new_model.root is None
    assert cmds == (
        CloseViews(views=ViewsHandle(7)),
        LoadRoot(epoch=Epoch(1), request=RequestId(1), invalidate=True, view=BrowseView()),
    )


def test_root_requested_clears_loaded_errors_filter_root_error_and_selected() -> None:
    ref = browse_ref("repo", "x")
    child = _leaf("child")
    model = UnitModel(
        loaded={ref: ChildPage(0, (child,), exhausted=True, size=CHILDREN_PAGE_SIZE)},
        node_index={child.ref: child},
        errors={ref: "boom"},
        root_error="a previous root load failed",
        filter=None,
        selected=ref,
        pending=frozenset({children_slot(ref)}),
    )
    model = update(model, FilterOpened(ref=ref))[0]
    assert model.filter is not None

    new_model, _cmds = update(model, RootRequested(invalidate=False))

    assert new_model.loaded == {}
    assert new_model.node_index == {}
    assert new_model.errors == {}
    assert new_model.filter is None
    assert new_model.root_error is None
    assert new_model.selected is None
    assert new_model.pending == frozenset()


def test_root_loaded_publishes_when_epoch_and_request_match() -> None:
    model = UnitModel(epoch=Epoch(1), inflight={PROVIDER_SLOT: RequestId(1)})
    root = _node("root")
    new_model, cmds = update(model, RootLoaded(epoch=Epoch(1), request=RequestId(1), views=ViewsHandle(1), root=root))

    assert new_model.views == ViewsHandle(1)
    assert new_model.root is root
    assert new_model.selected == root.ref
    assert cmds == ()


def test_root_loaded_sets_selected_even_for_a_leaf_root() -> None:
    model = UnitModel(epoch=Epoch(1), inflight={PROVIDER_SLOT: RequestId(1)})
    root = _leaf("solo")
    new_model, _cmds = update(model, RootLoaded(epoch=Epoch(1), request=RequestId(1), views=ViewsHandle(1), root=root))

    assert new_model.selected == root.ref


@pytest.mark.parametrize(
    "model_epoch",
    [
        pytest.param(2, id="closes_superseded_views_instead_of_publishing_them"),
        pytest.param(1, id="dropped_on_a_request_mismatch_within_the_same_epoch"),
    ],
)
def test_stale_root_loaded_closes_its_views(model_epoch: int) -> None:
    model = UnitModel(epoch=Epoch(model_epoch), inflight={PROVIDER_SLOT: RequestId(2)})
    new_model, cmds = update(
        model, RootLoaded(epoch=Epoch(1), request=RequestId(1), views=ViewsHandle(9), root=_node())
    )

    assert new_model is model
    assert cmds == (CloseViews(views=ViewsHandle(9)),)


def test_root_load_failed_sets_root_error_when_current() -> None:
    """A current root failure is stored as ``root_error`` (shown in the detail pane), with no command."""
    model = UnitModel(epoch=Epoch(1), inflight={PROVIDER_SLOT: RequestId(1)})
    new_model, cmds = update(model, RootLoadFailed(epoch=Epoch(1), request=RequestId(1), message="boom"))

    assert new_model.root_error == "boom"
    assert cmds == ()


def test_root_loaded_clears_a_prior_root_error() -> None:
    model = UnitModel(epoch=Epoch(1), inflight={PROVIDER_SLOT: RequestId(1)}, root_error="stale error")
    new_model, _cmds = update(
        model, RootLoaded(epoch=Epoch(1), request=RequestId(1), views=ViewsHandle(1), root=_node())
    )

    assert new_model.root_error is None


def test_root_load_failed_is_a_no_op_when_superseded() -> None:
    model = UnitModel(epoch=Epoch(2), inflight={PROVIDER_SLOT: RequestId(2)})
    new_model, cmds = update(model, RootLoadFailed(epoch=Epoch(1), request=RequestId(1), message="boom"))

    assert new_model is model
    assert cmds == ()


def test_children_requested_for_an_already_loaded_level_is_a_no_op() -> None:
    node = _node("folder")
    model = UnitModel(
        views=ViewsHandle(3), loaded={node.ref: ChildPage(0, (), exhausted=True, size=CHILDREN_PAGE_SIZE)}
    )
    new_model, cmds = update(model, ChildrenRequested(node=node))

    assert new_model is model
    assert cmds == ()


def test_children_requested_while_its_fetch_is_still_pending_is_a_no_op() -> None:
    node = _node("folder")
    model = UnitModel(views=ViewsHandle(3))
    model, _ = update(model, ChildrenRequested(node=node))
    new_model, cmds = update(model, ChildrenRequested(node=node))

    assert new_model is model
    assert cmds == ()


def test_children_requested_loads_the_first_page() -> None:
    node = _node("folder")
    model = UnitModel(views=ViewsHandle(3))
    new_model, cmds = update(model, ChildrenRequested(node=node))

    assert new_model.inflight == {children_slot(node.ref): RequestId(1)}
    assert new_model.pending == frozenset({children_slot(node.ref)})
    assert cmds == (
        LoadPage(
            epoch=Epoch(0),
            request=RequestId(1),
            views=ViewsHandle(3),
            node=node,
            offset=0,
            size=CHILDREN_PAGE_SIZE,
        ),
    )


def _loading(node: Node, request: int = 1, **changes: object) -> UnitModel:
    """A loaded root with ``node``'s children fetch in flight as ``request``."""
    slot = children_slot(node.ref)
    model = UnitModel(
        views=_PROVIDER,
        root=_ROOT,
        loaded={_ROOT.ref: ChildPage(0, (node,), exhausted=True, size=CHILDREN_PAGE_SIZE)},
        node_index={node.ref: node},
        inflight={slot: RequestId(request)},
        pending=frozenset({slot}),
    )
    return dataclasses.replace(model, **changes)  # type: ignore[arg-type]


def test_page_loaded_shows_the_page_when_current() -> None:
    node = _node("folder")
    page = ChildPage(0, (_leaf("a"), _leaf("b")), exhausted=True, size=CHILDREN_PAGE_SIZE)
    new_model, cmds = update(_loading(node), PageLoaded(epoch=Epoch(0), request=RequestId(1), ref=node.ref, page=page))

    assert new_model.loaded[node.ref] == page
    a, b = page.children
    assert new_model.node_index == {node.ref: node, a.ref: a, b.ref: b}
    assert new_model.pending == frozenset()
    assert cmds == ()


def test_page_loaded_clears_a_prior_error_for_the_same_ref() -> None:
    node = _node("folder")
    model = _loading(node, errors={node.ref: "boom"})
    new_model, _ = update(
        model,
        PageLoaded(
            epoch=Epoch(0),
            request=RequestId(1),
            ref=node.ref,
            page=ChildPage(0, (), exhausted=True, size=CHILDREN_PAGE_SIZE),
        ),
    )

    assert node.ref not in new_model.errors


@pytest.mark.parametrize(
    "msg",
    [
        PageLoaded(
            epoch=Epoch(0),
            request=RequestId(1),
            ref=_node("folder").ref,
            page=ChildPage(0, (), exhausted=True, size=CHILDREN_PAGE_SIZE),
        ),
        PageLoadFailed(epoch=Epoch(0), request=RequestId(1), ref=_node("folder").ref, message="boom"),
    ],
    ids=["loaded", "failed"],
)
def test_a_superseded_page_result_is_dropped(msg: PageLoaded | PageLoadFailed) -> None:
    """A stale result leaves both ``loaded`` and ``pending`` untouched."""
    model = _loading(_node("folder"), request=2)
    new_model, cmds = update(model, msg)

    assert new_model is model
    assert cmds == ()


def test_a_first_page_that_fails_becomes_an_error_leaf() -> None:
    node = _node("folder")
    new_model, cmds = update(
        _loading(node), PageLoadFailed(epoch=Epoch(0), request=RequestId(1), ref=node.ref, message="boom")
    )

    assert new_model.errors == {node.ref: "boom"}
    assert new_model.pending == frozenset()
    assert cmds == ()


def test_a_page_turn_that_fails_keeps_the_page_shown_and_notifies() -> None:
    node = _node("folder")
    shown = ChildPage(0, (_leaf("a"),), exhausted=False, size=1)
    model = _loading(
        node, loaded={_ROOT.ref: ChildPage(0, (node,), exhausted=True, size=CHILDREN_PAGE_SIZE), node.ref: shown}
    )
    new_model, cmds = update(model, PageLoadFailed(epoch=Epoch(0), request=RequestId(1), ref=node.ref, message="boom"))

    assert new_model.loaded[node.ref] == shown
    assert new_model.errors == {}
    assert new_model.pending == frozenset()
    assert cmds == (Notify(message="boom", severity="warning"),)


def test_page_requested_warns_when_nothing_loaded() -> None:
    node = _node("folder")
    model = UnitModel()
    new_model, cmds = update(model, PageRequested(node=node, direction=PageDirection.NEXT))

    assert new_model is model
    assert cmds == (Notify(message=UNIT_PAGE_NOTHING_LOADED_WARNING, severity="warning"),)


@pytest.mark.parametrize(
    ("direction", "warning"),
    [(PageDirection.NEXT, UNIT_PAGE_LAST_WARNING), (PageDirection.PREVIOUS, UNIT_PAGE_FIRST_WARNING)],
)
def test_a_page_turn_past_either_end_warns(direction: PageDirection, warning: str) -> None:
    node = _node("folder")
    model = UnitModel(loaded={node.ref: ChildPage(0, (), exhausted=True, size=CHILDREN_PAGE_SIZE)})
    new_model, cmds = update(model, PageRequested(node=node, direction=direction))

    assert new_model is model
    assert cmds == (Notify(message=warning, severity="warning"),)


@pytest.mark.parametrize(
    ("offset", "direction", "wanted"),
    [(0, PageDirection.NEXT, 2), (2, PageDirection.NEXT, 4), (4, PageDirection.PREVIOUS, 2)],
)
def test_page_requested_loads_the_next_or_previous_page(offset: int, direction: PageDirection, wanted: int) -> None:
    """The offset comes from the page shown (its own size, 2), never from a page size
    the browser assumes."""
    node = _node("folder")
    model = UnitModel(
        views=ViewsHandle(5),
        loaded={node.ref: ChildPage(offset, (_leaf("a"), _leaf("b")), exhausted=False, size=2)},
    )
    new_model, cmds = update(model, PageRequested(node=node, direction=direction))

    assert new_model.inflight == {children_slot(node.ref): RequestId(1)}
    assert new_model.pending == frozenset({children_slot(node.ref)})
    assert cmds == (
        LoadPage(
            epoch=Epoch(0),
            request=RequestId(1),
            views=ViewsHandle(5),
            node=node,
            offset=wanted,
            size=2,
        ),
    )


def test_page_requested_warns_when_already_pending() -> None:
    node = _node("folder")
    model = UnitModel(
        loaded={node.ref: ChildPage(0, (_leaf("a"),), exhausted=False, size=1)},
        pending=frozenset({children_slot(node.ref)}),
    )
    new_model, cmds = update(model, PageRequested(node=node, direction=PageDirection.NEXT))

    assert new_model is model
    assert cmds == (Notify(message=UNIT_PAGE_LOADING_WARNING, severity="warning"),)


def _paged_tree() -> tuple[UnitModel, Node]:
    """A root whose folder shows page 0 with an expanded subfolder below it, and the
    folder's next page requested as request 2."""
    folder = Node(ref=_ROOT.ref.child("f"), name="f", is_leaf=False)
    sub = Node(ref=folder.ref.child("sub"), name="sub", is_leaf=False)
    deep = Node(ref=sub.ref.child("deep"), name="deep", is_leaf=False)
    model = UnitModel(
        root=_ROOT,
        inflight={children_slot(folder.ref): RequestId(2), children_slot(deep.ref): RequestId(3)},
        pending=frozenset({children_slot(folder.ref), children_slot(deep.ref)}),
        loaded={
            _ROOT.ref: ChildPage(0, (folder,), exhausted=True, size=CHILDREN_PAGE_SIZE),
            folder.ref: ChildPage(0, (sub,), exhausted=False, size=1),
            sub.ref: ChildPage(0, (deep,), exhausted=True, size=CHILDREN_PAGE_SIZE),
        },
        node_index={folder.ref: folder, sub.ref: sub, deep.ref: deep},
        errors={sub.ref.child("broken"): "boom"},
    )
    return model, folder


def test_page_loaded_shows_the_new_page_in_place_of_the_old_and_drops_what_only_it_reached() -> None:
    model, folder = _paged_tree()
    page = ChildPage(500, (_leaf("x"), _leaf("y")), exhausted=True, size=CHILDREN_PAGE_SIZE)
    new_model, cmds = update(model, PageLoaded(epoch=Epoch(0), request=RequestId(2), ref=folder.ref, page=page))

    assert new_model.loaded == {
        _ROOT.ref: ChildPage(0, (folder,), exhausted=True, size=CHILDREN_PAGE_SIZE),
        folder.ref: page,
    }
    x, y = page.children
    assert new_model.node_index == {folder.ref: folder, x.ref: x, y.ref: y}
    assert new_model.errors == {}
    assert new_model.pending == frozenset()  # deep's own fetch dropped with it
    assert cmds == ()


def test_a_fetch_for_a_node_a_page_turn_dropped_lands_stale() -> None:
    model, folder = _paged_tree()
    model, _ = update(
        model,
        PageLoaded(
            epoch=Epoch(0),
            request=RequestId(2),
            ref=folder.ref,
            page=ChildPage(500, (_leaf("x"),), exhausted=True, size=CHILDREN_PAGE_SIZE),
        ),
    )
    deep_ref = browse_ref("repo", "root", "f", "sub", "deep")
    new_model, cmds = update(
        model,
        PageLoaded(
            epoch=Epoch(0),
            request=RequestId(3),
            ref=deep_ref,
            page=ChildPage(0, (_leaf("z"),), exhausted=True, size=CHILDREN_PAGE_SIZE),
        ),
    )

    assert new_model is model
    assert cmds == ()


# -- goto ---------------------------------------------------------------------

_ROOT = Node(ref=browse_ref("repo", "root"), name="root", is_leaf=False)
_PROVIDER = ViewsHandle(3)


def _resolving(target: NodeRef, *, root_expand_skipped: bool = False, **changes: object) -> UnitModel:
    """A loaded root with ``target``'s goto in flight as request 9."""
    fields: dict[str, object] = {
        "views": _PROVIDER,
        "root": _ROOT,
        "selected": _ROOT.ref,
        "goto": GotoState(target=target, root_expand_skipped=root_expand_skipped),
        "inflight": {GOTO_SLOT: RequestId(9)},
        "next_request": RequestId(10),
        **changes,
    }
    return UnitModel(**fields)  # type: ignore[arg-type]


def test_goto_requested_before_the_root_loads_waits_for_it() -> None:
    target = browse_ref("repo", "root", "x")
    new_model, cmds = update(UnitModel(), GotoRequested(target=target))

    assert new_model.goto == GotoState(target=target)
    assert cmds == ()


def test_a_waiting_goto_is_resolved_when_the_root_loads_and_skips_its_auto_expand() -> None:
    target = browse_ref("repo", "root", "x")
    model = UnitModel(goto=GotoState(target=target), inflight={PROVIDER_SLOT: RequestId(1)}, next_request=RequestId(2))
    new_model, cmds = update(model, RootLoaded(epoch=Epoch(0), request=RequestId(1), views=_PROVIDER, root=_ROOT))

    assert new_model.goto == GotoState(target=target, root_expand_skipped=True)
    assert new_model.inflight[GOTO_SLOT] == RequestId(2)
    assert cmds == (
        ResolveGoto(
            epoch=Epoch(0),
            request=RequestId(2),
            views=_PROVIDER,
            target=target,
            page_size=CHILDREN_PAGE_SIZE,
        ),
    )


def test_goto_requested_with_a_loaded_root_resolves_at_once() -> None:
    target = browse_ref("repo", "root", "x")
    model = UnitModel(views=_PROVIDER, root=_ROOT, next_request=RequestId(5))
    new_model, cmds = update(model, GotoRequested(target=target))

    assert new_model.goto == GotoState(target=target)
    assert cmds == (
        ResolveGoto(
            epoch=Epoch(0),
            request=RequestId(5),
            views=_PROVIDER,
            target=target,
            page_size=CHILDREN_PAGE_SIZE,
        ),
    )


def test_a_reload_drops_a_goto_being_resolved_but_keeps_one_still_waiting() -> None:
    target = browse_ref("repo", "root", "x")
    resolving, _ = update(_resolving(target), RootRequested(invalidate=False))
    waiting, _ = update(UnitModel(goto=GotoState(target=target)), RootRequested(invalidate=False))

    assert resolving.goto is None
    assert waiting.goto == GotoState(target=target)


def test_goto_resolved_to_a_folder_loads_every_step_selects_and_lands_on_it() -> None:
    folder_a, folder_b = _node("a"), _node("b")
    sibling = _node("sibling")
    model = _resolving(folder_b.ref)
    new_model, cmds = update(
        model,
        GotoResolved(
            epoch=Epoch(0),
            request=RequestId(9),
            path=PagedPath(
                (_ROOT, folder_a, folder_b),
                (
                    ChildPage(0, (folder_a, sibling), exhausted=True, size=CHILDREN_PAGE_SIZE),
                    ChildPage(0, (folder_b,), exhausted=True, size=CHILDREN_PAGE_SIZE),
                ),
            ),
        ),
    )

    assert new_model.loaded == {
        _ROOT.ref: ChildPage(0, (folder_a, sibling), exhausted=True, size=CHILDREN_PAGE_SIZE),
        folder_a.ref: ChildPage(0, (folder_b,), exhausted=True, size=CHILDREN_PAGE_SIZE),
    }
    assert new_model.selected == folder_b.ref
    assert new_model.goto is None
    assert new_model.landing == Landing(request=RequestId(9), folder=folder_b.ref)
    assert new_model.detail == DetailState(node=folder_b, body=DetailIdle())
    assert cmds == ()


def test_goto_resolved_to_a_leaf_selects_its_folder_and_previews_it() -> None:
    folder, target = _node("a"), _leaf("file")
    model = _resolving(target.ref)
    new_model, cmds = update(
        model,
        GotoResolved(
            epoch=Epoch(0),
            request=RequestId(9),
            path=PagedPath(
                (_ROOT, folder, target),
                (
                    ChildPage(0, (folder,), exhausted=True, size=CHILDREN_PAGE_SIZE),
                    ChildPage(0, (target,), exhausted=True, size=CHILDREN_PAGE_SIZE),
                ),
            ),
        ),
    )

    assert new_model.selected == folder.ref
    assert new_model.landing == Landing(request=RequestId(9), folder=folder.ref, leaf=target.ref, expand=True)
    assert cmds == (
        LoadPreview(
            epoch=Epoch(0),
            request=RequestId(10),
            views=_PROVIDER,
            node=target,
            plan=PreviewPlan(render_mail_preview),
            read_limit=PREVIEW_READ_LIMIT,
        ),
    )


def test_goto_resolved_shows_each_steps_page_and_keeps_only_what_the_pages_reach() -> None:
    folder, kept = _node("a"), _node("kept")
    kept_level = ChildPage(0, (), exhausted=True, size=CHILDREN_PAGE_SIZE)
    unreached = browse_ref("repo", "other")
    model = _resolving(
        folder.ref,
        loaded={
            _ROOT.ref: ChildPage(0, (_leaf("stale"), kept), exhausted=False, size=2),
            kept.ref: kept_level,
            unreached: ChildPage(0, (), exhausted=True, size=CHILDREN_PAGE_SIZE),
        },
    )
    page = ChildPage(1000, (kept, folder), exhausted=False, size=2)
    new_model, _ = update(
        model, GotoResolved(epoch=Epoch(0), request=RequestId(9), path=PagedPath((_ROOT, folder), (page,)))
    )

    assert new_model.loaded == {
        _ROOT.ref: ChildPage(1000, (kept, folder), exhausted=False, size=2),
        kept.ref: kept_level,
    }
    assert new_model.node_index == {kept.ref: kept, folder.ref: folder}


def test_goto_resolved_drops_a_late_page_of_a_step_it_shows() -> None:
    folder = _node("a")
    slot = children_slot(_ROOT.ref)
    model = _resolving(
        folder.ref,
        inflight={GOTO_SLOT: RequestId(9), slot: RequestId(4)},
        pending=frozenset({slot}),
        loaded={_ROOT.ref: ChildPage(0, (_leaf("a"),), exhausted=False, size=1)},
    )
    model, _ = update(
        model,
        GotoResolved(
            epoch=Epoch(0),
            request=RequestId(9),
            path=PagedPath((_ROOT, folder), (ChildPage(0, (folder,), exhausted=True, size=CHILDREN_PAGE_SIZE),)),
        ),
    )
    assert slot not in model.inflight
    assert slot not in model.pending

    new_model, cmds = update(
        model,
        PageLoaded(
            epoch=Epoch(0),
            request=RequestId(4),
            ref=_ROOT.ref,
            page=ChildPage(500, (_leaf("x"),), exhausted=True, size=CHILDREN_PAGE_SIZE),
        ),
    )
    assert new_model is model
    assert cmds == ()


def test_a_superseded_or_pre_reload_goto_result_is_dropped() -> None:
    folder = _node("a")
    path = PagedPath((_ROOT, folder), (ChildPage(0, (folder,), exhausted=True, size=CHILDREN_PAGE_SIZE),))
    model = _resolving(folder.ref)

    for epoch, request in ((Epoch(0), RequestId(8)), (Epoch(1), RequestId(9))):
        new_model, cmds = update(model, GotoResolved(epoch=epoch, request=request, path=path))
        assert new_model is model
        assert cmds == ()


def test_goto_not_found_warns_and_expands_a_root_it_left_collapsed() -> None:
    target = browse_ref("repo", "root", "missing")
    new_model, cmds = update(
        _resolving(target, root_expand_skipped=True), GotoNotFound(epoch=Epoch(0), request=RequestId(9))
    )

    assert new_model.goto is None
    assert new_model.landing == Landing(request=RequestId(9), folder=_ROOT.ref, expand=True)
    assert cmds == (Notify(message=GOTO_REF_NOT_FOUND_WARNING, severity="warning"),)


def test_a_goto_superseding_one_that_kept_the_root_collapsed_still_expands_it_on_failure() -> None:
    first = browse_ref("repo", "root", "first")
    model, cmds = update(_resolving(first, root_expand_skipped=True), GotoRequested(target=browse_ref("repo", "x")))
    assert model.goto is not None and model.goto.root_expand_skipped
    (resolve,) = cmds
    assert isinstance(resolve, ResolveGoto)

    new_model, _ = update(model, GotoNotFound(epoch=Epoch(0), request=resolve.request))

    assert new_model.landing == Landing(request=resolve.request, folder=_ROOT.ref, expand=True)


def test_a_failed_root_load_drops_a_waiting_goto() -> None:
    model = UnitModel(goto=GotoState(target=browse_ref("repo", "x")), inflight={PROVIDER_SLOT: RequestId(1)})
    new_model, _ = update(model, RootLoadFailed(epoch=Epoch(0), request=RequestId(1), message="boom"))

    assert new_model.goto is None
    assert new_model.root_error == "boom"


def test_goto_failed_warns_and_leaves_the_view_where_it_was() -> None:
    target = browse_ref("repo", "root", "x")
    new_model, cmds = update(_resolving(target), GotoFailed(epoch=Epoch(0), request=RequestId(9), message="boom"))

    assert new_model.goto is None
    assert new_model.landing is None
    assert cmds == (Notify(message="boom", severity="warning"),)


def test_goto_failed_after_the_root_was_left_collapsed_warns_and_expands_it() -> None:
    target = browse_ref("repo", "root", "x")
    new_model, cmds = update(
        _resolving(target, root_expand_skipped=True), GotoFailed(epoch=Epoch(0), request=RequestId(9), message="boom")
    )

    assert new_model.goto is None
    assert new_model.landing == Landing(request=RequestId(9), folder=_ROOT.ref, expand=True)
    assert cmds == (Notify(message="boom", severity="warning"),)


# -- opening a unit -------------------------------------------------------------


def test_unit_open_requested_opens_it_through_the_views_in_the_view_shown() -> None:
    leaf = _leaf("file")
    model = UnitModel(views=_PROVIDER, root=_ROOT, next_request=RequestId(3))
    new_model, cmds = update(model, UnitOpenRequested(node=leaf, purpose=UnitPurpose.HEX_PREVIEW))

    assert new_model.inflight[UNIT_OPEN_SLOT] == RequestId(3)
    assert cmds == (
        OpenUnit(
            epoch=Epoch(0),
            request=RequestId(3),
            views=_PROVIDER,
            node=leaf,
            purpose=UnitPurpose.HEX_PREVIEW,
        ),
    )


@pytest.mark.parametrize("model", [UnitModel(), UnitModel(views=ViewsHandle(3))], ids=["no-views", "root-loading"])
def test_unit_open_requested_without_a_loaded_root_does_nothing(model: UnitModel) -> None:
    assert update(model, UnitOpenRequested(node=_leaf(), purpose=UnitPurpose.HEX_PREVIEW)) == (model, ())


# -- an export ------------------------------------------------------------------


def test_export_requested_opens_the_export_dialog_through_the_views_shown() -> None:
    leaf = _leaf("file")
    model = UnitModel(views=_PROVIDER, root=_ROOT)

    assert update(model, ExportRequested(node=leaf)) == (model, (OpenExport(views=_PROVIDER, node=leaf),))


def test_export_requested_for_an_unreadable_leaf_says_why_and_opens_nothing() -> None:
    leaf = _leaf("cloud.zip", kind=UnitKind.FILE, access=Unavailable(Lack.CLOUD_ONLY))

    _, cmds = update(_live_model(), ExportRequested(node=leaf))

    assert cmds == (
        Notify(
            message="cloud.zip: a cloud file not downloaded when it was backed up; its content is not in this backup",
            severity="warning",
        ),
    )


@pytest.mark.parametrize("model", [UnitModel(), UnitModel(views=ViewsHandle(3))], ids=["no-views", "root-loading"])
def test_export_requested_without_a_loaded_root_warns(model: UnitModel) -> None:
    assert update(model, ExportRequested(node=_leaf())) == (
        model,
        (Notify(message=UNIT_NOTHING_SELECTED_WARNING, severity="warning"),),
    )


# -- a folder's size -------------------------------------------------------------


def test_folder_size_requested_sums_it_up_through_the_views() -> None:
    folder = _node("docs")
    model = UnitModel(views=_PROVIDER, root=_ROOT, next_request=RequestId(5))

    new_model, cmds = update(model, FolderSizeRequested(node=folder))

    assert new_model.inflight[FOLDER_SIZE_SLOT] == RequestId(5)
    assert cmds == (SizeFolder(epoch=Epoch(0), request=RequestId(5), views=_PROVIDER, node=folder),)


@pytest.mark.parametrize("model", [UnitModel(), UnitModel(views=ViewsHandle(3))], ids=["no-views", "root-loading"])
def test_folder_size_requested_without_a_loaded_root_does_nothing(model: UnitModel) -> None:
    assert update(model, FolderSizeRequested(node=_node())) == (model, ())


def test_only_the_latest_folder_size_is_told() -> None:
    folder = _node("docs")
    usage = DiskUsage(bytes=3 << 20, allocated=1 << 20, files=2, dirs=1)
    model = UnitModel(views=_PROVIDER, inflight={FOLDER_SIZE_SLOT: RequestId(4)})

    _, cmds = update(model, FolderSized(epoch=Epoch(0), request=RequestId(4), node=folder, usage=usage))
    assert cmds == (Notify(message="docs: 3.0 MiB in 2 files and 1 folder, 1.0 MiB of it data"),)
    superseded = update(model, FolderSized(epoch=Epoch(0), request=RequestId(3), node=folder, usage=usage))
    assert superseded == (model, ())


def test_a_folder_size_that_fails_warns() -> None:
    model = UnitModel(views=_PROVIDER, inflight={FOLDER_SIZE_SLOT: RequestId(4)})

    _, cmds = update(model, FolderSizeFailed(epoch=Epoch(0), request=RequestId(4), message="docs is damaged"))

    assert cmds == (Notify(message="docs is damaged", severity="warning"),)


def test_only_the_latest_opened_unit_is_shown() -> None:
    unit = RestorableUnit(ref=_leaf().ref, name="leaf", is_leaf=True, content=LazyArtifact(_unread_content))
    model = UnitModel(views=_PROVIDER, inflight={UNIT_OPEN_SLOT: RequestId(4)})

    _, cmds = update(
        model, UnitOpened(epoch=Epoch(0), request=RequestId(4), unit=unit, purpose=UnitPurpose.HEX_PREVIEW)
    )
    assert cmds == (ShowUnit(unit=unit, purpose=UnitPurpose.HEX_PREVIEW),)
    superseded = update(
        model, UnitOpened(epoch=Epoch(0), request=RequestId(3), unit=unit, purpose=UnitPurpose.HEX_PREVIEW)
    )
    assert superseded == (model, ())


def test_unit_open_failed_warns() -> None:
    model = UnitModel(inflight={UNIT_OPEN_SLOT: RequestId(4)})
    _, cmds = update(model, UnitOpenFailed(epoch=Epoch(0), request=RequestId(4), message="boom"))

    assert cmds == (Notify(message="boom", severity="warning"),)


def test_filter_opened_sets_the_filter_state() -> None:
    ref = browse_ref("repo", "folder")
    model = UnitModel()
    new_model, cmds = update(model, FilterOpened(ref=ref))

    assert new_model.filter is not None
    assert new_model.filter.ref == ref
    assert new_model.filter.text == ""
    assert cmds == ()


def test_filter_text_changed_updates_the_open_filters_text() -> None:
    ref = browse_ref("repo", "folder")
    model = update(UnitModel(), FilterOpened(ref=ref))[0]
    new_model, cmds = update(model, FilterTextChanged(text="needle"))

    assert new_model.filter is not None
    assert new_model.filter.text == "needle"
    assert cmds == ()


def test_filter_text_changed_is_a_no_op_with_no_filter_open() -> None:
    model = UnitModel()
    new_model, cmds = update(model, FilterTextChanged(text="needle"))

    assert new_model is model
    assert cmds == ()


def test_filter_closed_clears_the_filter_state() -> None:
    ref = browse_ref("repo", "folder")
    model = update(UnitModel(), FilterOpened(ref=ref))[0]
    new_model, cmds = update(model, FilterClosed())

    assert new_model.filter is None
    assert cmds == ()


def test_filter_closed_is_a_no_op_with_no_filter_open() -> None:
    model = UnitModel()
    new_model, cmds = update(model, FilterClosed())

    assert new_model is model
    assert cmds == ()


def test_folder_selected_updates_selected_with_no_cmd() -> None:
    folder = _node("folder")
    model = UnitModel()
    new_model, cmds = update(model, FolderSelected(folder=folder))

    assert new_model.selected == folder.ref
    assert cmds == ()


def test_selecting_a_flat_category_fetches_its_children() -> None:
    category = Node(ref=browse_ref("repo", "cat"), name="cat", is_leaf=False, role=NodeRole.FLAT_CATEGORY)
    model = UnitModel(views=_PROVIDER)
    new_model, cmds = update(model, FolderSelected(folder=category))

    assert new_model.selected == category.ref
    assert cmds == (
        LoadPage(
            epoch=Epoch(0),
            request=RequestId(1),
            views=_PROVIDER,
            node=category,
            offset=0,
            size=CHILDREN_PAGE_SIZE,
        ),
    )


def test_selecting_a_list_overview_group_keeps_the_previous_folder() -> None:
    group = Node(ref=browse_ref("repo", "list"), name="list", is_leaf=False, role=NodeRole.LIST_OVERVIEW)
    model = UnitModel(selected=_ROOT.ref)
    assert update(model, FolderSelected(folder=group)) == (model, ())


# -- detail pane ------------------------------------------------------------


def _list_group() -> Node:
    return Node(ref=browse_ref("repo", "root", "list"), name="L", is_leaf=False, role=NodeRole.LIST_OVERVIEW)


def _live_model() -> UnitModel:
    return UnitModel(epoch=Epoch(2), views=ViewsHandle(7), root=_node("root"))


def test_selecting_a_leaf_shows_it_loading_and_fetches_its_preview() -> None:
    leaf = _leaf("a")

    new_model, cmds = update(_live_model(), DetailRequested(node=leaf))

    assert new_model.detail == DetailState(node=leaf, body=DetailLoading())
    assert new_model.inflight[DETAIL_SLOT] == RequestId(1)
    assert cmds == (
        LoadPreview(
            epoch=Epoch(2),
            request=RequestId(1),
            views=ViewsHandle(7),
            node=leaf,
            plan=PreviewPlan(render_mail_preview),
            read_limit=PREVIEW_READ_LIMIT,
        ),
    )


@pytest.mark.parametrize(
    "leaf",
    [
        pytest.param(_leaf("report.pdf", kind=UnitKind.FILE), id="no_renderer"),
        pytest.param(_leaf("cloud.eml", access=Unavailable(Lack.CLOUD_ONLY)), id="cloud_only"),
        pytest.param(_leaf("lost.eml", access=Unavailable(Lack.MISSING_DATA)), id="missing_data"),
    ],
)
def test_selecting_a_leaf_with_no_preview_shows_it_at_once_and_reads_nothing(leaf: Node) -> None:
    model = dataclasses.replace(_live_model(), epoch=Epoch(2))

    new_model, cmds = update(model, DetailRequested(node=leaf))

    assert new_model.detail == DetailState(node=leaf, body=DetailIdle())
    assert cmds == ()


def test_opening_an_unreadable_leaf_says_why_and_opens_nothing() -> None:
    leaf = _leaf("cloud.zip", kind=UnitKind.FILE, access=Unavailable(Lack.CLOUD_ONLY))

    new_model, cmds = update(_live_model(), UnitOpenRequested(node=leaf, purpose=UnitPurpose.HEX_PREVIEW))

    assert UNIT_OPEN_SLOT not in new_model.inflight
    assert cmds == (
        Notify(
            message="cloud.zip: a cloud file not downloaded when it was backed up; its content is not in this backup",
            severity="warning",
        ),
    )


def test_selecting_a_list_overview_group_fetches_its_overview() -> None:
    group = _list_group()

    new_model, cmds = update(_live_model(), DetailRequested(node=group))

    assert new_model.detail == DetailState(node=group, body=DetailLoading())
    assert cmds == (
        LoadListOverview(
            epoch=Epoch(2),
            request=RequestId(1),
            views=ViewsHandle(7),
            node=group,
            item_cap=LIST_OVERVIEW_ITEM_CAP,
            read_limit=PREVIEW_READ_LIMIT,
            max_concurrent=LIST_OVERVIEW_MAX_CONCURRENT,
        ),
    )


def test_selecting_a_readable_volume_fetches_nothing() -> None:
    volume = dataclasses.replace(_node("C"), of=VolumeFacts(key="p1", fs="ntfs"))

    new_model, cmds = update(_live_model(), DetailRequested(node=volume))

    assert new_model.detail == DetailState(node=volume, body=DetailIdle())
    assert cmds == ()


def test_selecting_an_unreadable_volume_fetches_nothing() -> None:
    facts = VolumeFacts(key="p1", state=Unreadable.ENCRYPTED)
    volume = Node(
        ref=browse_ref("repo", "root", "C"),
        name="C",
        is_leaf=True,
        access=Unavailable(Unreadable.ENCRYPTED),
        of=facts,
    )

    new_model, cmds = update(_live_model(), DetailRequested(node=volume))

    assert new_model.detail == DetailState(node=volume, body=DetailIdle())
    assert cmds == ()


def test_selecting_an_ordinary_folder_fetches_nothing() -> None:
    folder = _node("dir")

    new_model, cmds = update(_live_model(), DetailRequested(node=folder))

    assert new_model.detail == DetailState(node=folder, body=DetailIdle())
    assert cmds == ()


def test_selecting_without_a_loaded_root_fetches_nothing() -> None:
    leaf = _leaf("a")

    new_model, cmds = update(UnitModel(), DetailRequested(node=leaf))

    assert new_model.detail == DetailState(node=leaf, body=DetailIdle())
    assert cmds == ()


def test_a_later_selection_supersedes_an_earlier_fetch_even_with_no_fetch_of_its_own() -> None:
    model, _ = update(_live_model(), DetailRequested(node=_leaf("a")))

    model, cmds = update(model, DetailRequested(node=_node("dir")))

    assert cmds == (CancelDetailFetch(),)
    assert model.inflight[DETAIL_SLOT] == RequestId(2)
    assert not detail_loading(model, RequestId(1))


def test_detail_resolved_replaces_the_body_of_the_awaited_fetch() -> None:
    leaf = _leaf("a")
    model, _ = update(_live_model(), DetailRequested(node=leaf))

    new_model, cmds = update(model, DetailResolved(epoch=Epoch(2), request=RequestId(1), body=DetailPreview("hi")))

    assert new_model.detail == DetailState(node=leaf, body=DetailPreview("hi"))
    assert cmds == ()


def test_detail_resolved_for_a_superseded_request_is_dropped() -> None:
    model, _ = update(_live_model(), DetailRequested(node=_leaf("a")))
    model, _ = update(model, DetailRequested(node=_leaf("b")))

    new_model, cmds = update(model, DetailResolved(epoch=Epoch(2), request=RequestId(1), body=DetailPreview("late")))

    assert new_model == model
    assert cmds == ()


def test_detail_resolved_from_before_a_reset_is_dropped() -> None:
    model, _ = update(_live_model(), DetailRequested(node=_leaf("a")))
    model, _ = update(model, RootRequested(invalidate=False))

    new_model, _ = update(model, DetailResolved(epoch=Epoch(2), request=RequestId(1), body=DetailError("x")))

    assert new_model == model


def test_detail_resolved_with_nothing_selected_is_dropped() -> None:
    model = UnitModel(epoch=Epoch(2), inflight={DETAIL_SLOT: RequestId(1)})

    new_model, _ = update(model, DetailResolved(epoch=Epoch(2), request=RequestId(1), body=DetailPreview("x")))

    assert new_model.detail is None


def test_a_reset_clears_the_detail() -> None:
    model, _ = update(_live_model(), DetailRequested(node=_leaf("a")))

    new_model, _ = update(model, RootRequested(invalidate=False))

    assert new_model.detail is None


def test_verbose_set_updates_the_mirrored_flag() -> None:
    new_model, cmds = update(UnitModel(), VerboseSet(verbose=True))

    assert new_model.verbose is True
    assert cmds == ()


def test_a_selection_with_no_fetch_cancels_nothing_when_none_is_running() -> None:
    model, _ = update(_live_model(), DetailRequested(node=_node("dir")))

    _, cmds = update(model, DetailRequested(node=_node("other")))

    assert cmds == ()


def test_a_selection_that_fetches_supersedes_the_running_fetch_without_a_cancel_command() -> None:
    """A newer fetching selection issues only ``LoadPreview``; its exclusive worker group cancels the old fetch."""
    model, _ = update(_live_model(), DetailRequested(node=_leaf("a")))

    _, cmds = update(model, DetailRequested(node=_leaf("b")))

    assert [type(cmd) for cmd in cmds] == [LoadPreview]


# -- views -------------------------------------------------------------------


_VIEWS = ViewsHandle(4)


def test_root_requested_reloads_the_view_shown_and_closes_the_versions_views() -> None:
    model = UnitModel(views=_VIEWS, switchable=True, root=_ROOT, view=BackupView())
    new_model, cmds = update(model, RootRequested(invalidate=False))

    assert (new_model.view, new_model.views, new_model.root) == (BackupView(), None, None)
    assert cmds == (
        CloseViews(views=_VIEWS),
        LoadRoot(epoch=Epoch(1), request=RequestId(1), invalidate=False, view=BackupView()),
    )


@pytest.mark.parametrize(("shown", "other"), [(BrowseView(), BackupView()), (BackupView(), BrowseView())])
def test_a_switch_of_view_reads_the_other_view_of_the_views_held_from_the_place_shown(
    shown: BrowseView | BackupView, other: BrowseView | BackupView
) -> None:
    place = Node(ref=browse_ref("repo", "root", "p2"), name="Local Disk (C:)", is_leaf=False)
    model = UnitModel(views=_VIEWS, switchable=True, root=_ROOT, view=shown, selected=_ROOT.ref)

    new_model, cmds = update(model, ViewSwitched(place=place))

    assert (new_model.view, new_model.root, new_model.selected) == (other, None, None)
    assert new_model.views == _VIEWS
    assert cmds == (SwitchView(epoch=Epoch(1), request=RequestId(1), views=_VIEWS, view=other, place=place),)


def test_a_version_with_one_view_ignores_a_switch_of_view() -> None:
    model = UnitModel(views=_VIEWS, root=_ROOT, selected=_ROOT.ref)
    assert update(model, ViewSwitched(place=None)) == (model, ())


def test_a_switch_of_view_before_the_root_loads_is_ignored() -> None:
    model = UnitModel(views=_VIEWS, switchable=True)
    assert update(model, ViewSwitched(place=None)) == (model, ())


def test_a_switch_of_view_drops_a_goto_being_resolved() -> None:
    new_model, _ = update(_resolving(browse_ref("repo", "root", "x"), switchable=True), ViewSwitched(place=None))
    assert new_model.goto is None


def test_a_root_loaded_by_a_switch_of_view_lands_on_the_place_there() -> None:
    place = NodeRef("repo", ("root", "host", "disk.img"), view=BackupView())
    model = UnitModel(
        view=BackupView(), views=_VIEWS, inflight={PROVIDER_SLOT: RequestId(1)}, next_request=RequestId(2)
    )

    new_model, cmds = update(
        model, RootLoaded(epoch=Epoch(0), request=RequestId(1), views=_VIEWS, root=_ROOT, place=place)
    )

    assert new_model.goto == GotoState(target=place, root_expand_skipped=True)
    assert cmds == (
        ResolveGoto(
            epoch=Epoch(0),
            request=RequestId(2),
            views=_VIEWS,
            target=place,
            page_size=CHILDREN_PAGE_SIZE,
        ),
    )


def test_a_root_loaded_by_a_switch_of_view_to_the_version_itself_just_shows_the_root() -> None:
    model = UnitModel(inflight={PROVIDER_SLOT: RequestId(1)})
    new_model, cmds = update(
        model, RootLoaded(epoch=Epoch(0), request=RequestId(1), views=_VIEWS, root=_ROOT, place=_ROOT.ref)
    )

    assert (new_model.goto, cmds) == (None, ())


def test_a_superseded_root_load_closes_the_views_it_opened_but_not_the_views_still_held() -> None:
    model = UnitModel(epoch=Epoch(2), views=_VIEWS, inflight={PROVIDER_SLOT: RequestId(5)})
    switched = RootLoaded(epoch=Epoch(1), request=RequestId(1), views=_VIEWS, root=_ROOT)
    opened = dataclasses.replace(switched, views=ViewsHandle(8))

    assert update(model, switched) == (model, ())
    assert update(model, opened) == (model, (CloseViews(views=ViewsHandle(8)),))


def test_a_goto_target_is_read_in_the_view_shown() -> None:
    target = browse_ref("repo", "root", "host", "disk.img")
    model = UnitModel(views=_VIEWS, root=_ROOT, view=BackupView(), next_request=RequestId(5))

    _, cmds = update(model, GotoRequested(target=target))

    (resolve,) = cmds
    assert isinstance(resolve, ResolveGoto)
    assert resolve.target == target.in_view(BackupView())


def test_a_goto_target_in_the_other_view_reloads_the_root_there_and_resolves_it() -> None:
    target = browse_ref("repo", "root", "host", "disk.img")
    found = target.in_view(BackupView())

    model = _resolving(target, switchable=True)
    message = "it is a disk image, a backup item"
    new_model, cmds = update(model, GotoInOtherView(epoch=Epoch(0), request=RequestId(9), found=found, message=message))

    assert (new_model.view, new_model.views, new_model.goto) == (BackupView(), _PROVIDER, GotoState(target=found))
    assert cmds == (
        SwitchView(epoch=Epoch(1), request=RequestId(10), views=_PROVIDER, view=BackupView()),
        Notify(message=message),
    )


def test_a_superseded_goto_in_the_other_view_is_dropped() -> None:
    target = browse_ref("repo", "root", "x")
    model = _resolving(target)
    new_model, cmds = update(
        model, GotoInOtherView(epoch=Epoch(0), request=RequestId(8), found=target.in_view(BackupView()), message="")
    )
    assert (new_model, cmds) == (model, ())


def _volumes_listed() -> tuple[UnitModel, tuple[object, ...]]:
    """A version of disks' root page listed: its one volume, ``p2``."""
    volume = dataclasses.replace(_node("p2"), of=VolumeFacts(key="p2"))
    model = dataclasses.replace(
        _loading(_ROOT), loaded={}, node_index={}, inflight={children_slot(_ROOT.ref): RequestId(1)}
    )
    page = ChildPage(0, (volume,), exhausted=True, size=CHILDREN_PAGE_SIZE)
    return update(model, PageLoaded(epoch=Epoch(0), request=RequestId(1), ref=_ROOT.ref, page=page))


def test_a_listing_of_volumes_reads_where_the_guest_mounts_them_once() -> None:
    model, cmds = _volumes_listed()
    request = model.inflight[GUEST_SLOT]
    assert cmds == (LoadGuest(epoch=Epoch(0), request=request, views=_PROVIDER),)
    # The same listing again while it reads asks nothing more.
    page = model.loaded[_ROOT.ref]
    again = dataclasses.replace(model, inflight={**model.inflight, children_slot(_ROOT.ref): RequestId(9)})
    again = dataclasses.replace(again, pending=again.pending | {children_slot(_ROOT.ref)})
    _, cmds = update(again, PageLoaded(epoch=Epoch(0), request=RequestId(9), ref=_ROOT.ref, page=page))
    assert cmds == ()
    guest = GuestInfo((), None, (), {"p2": GuestMount("C:")}, Unreadable.DATA_MISSING)
    read, cmds = update(model, GuestLoaded(epoch=Epoch(0), request=request, guest=guest))
    assert cmds == ()
    assert read.guest is not None and read.guest.mounts == {"p2": GuestMount("C:")}
    assert read.guest.note is not None and read.guest.note.startswith("the guest system is not known")
    stale, _ = update(model, GuestLoaded(epoch=Epoch(0), request=RequestId(99), guest=guest))
    assert stale.guest is None


def test_a_folder_of_no_volumes_reads_no_guest() -> None:
    page = ChildPage(0, (_leaf("a"),), exhausted=True, size=CHILDREN_PAGE_SIZE)
    model = dataclasses.replace(_loading(_ROOT), loaded={}, node_index={})
    _, cmds = update(model, PageLoaded(epoch=Epoch(0), request=RequestId(1), ref=_ROOT.ref, page=page))
    assert cmds == ()


def test_a_guest_that_cannot_be_read_is_a_note_not_a_toast() -> None:
    model, _ = _volumes_listed()
    failed, cmds = update(model, GuestLoadFailed(epoch=Epoch(0), request=model.inflight[GUEST_SLOT], message="offline"))
    assert cmds == ()
    assert failed.guest == GuestMounts({}, "offline")
    unread, _ = update(model, GuestLoaded(epoch=Epoch(0), request=model.inflight[GUEST_SLOT], guest=None))
    assert unread.guest == GuestMounts({})


def test_the_guest_read_is_kept_across_a_switch_of_view_and_dropped_by_a_reload() -> None:
    model = UnitModel(views=_PROVIDER, root=_ROOT, switchable=True, guest=GuestMounts({}))
    switched, _ = update(model, ViewSwitched(place=None))
    assert switched.guest == GuestMounts({})
    reloaded, _ = update(model, RootRequested(invalidate=True))
    assert reloaded.guest is None
