"""``UnitCmd``: every effect ``update()`` can ask ``runtime/unit_effects.py``
to perform."""

from __future__ import annotations

import dataclasses

from synology_apm_repo.browser.core.keys import Epoch, RequestId, ViewsHandle
from synology_apm_repo.browser.core.notify import Notify as Notify
from synology_apm_repo.browser.core.unit.model import UnitPurpose
from synology_apm_repo.browser.core.unit.select import PreviewPlan
from synology_apm_repo.sdk import Node, NodeRef, RestorableUnit, View


@dataclasses.dataclass(frozen=True, slots=True)
class LoadRoot:
    """The version's views (``VersionViews``) opened afresh, and its root in ``view``;
    the views are held for the switches of view that follow."""

    epoch: Epoch
    request: RequestId
    invalidate: bool
    view: View


@dataclasses.dataclass(frozen=True, slots=True)
class SwitchView:
    """The root of ``view`` of the ``VersionViews`` held as ``views``, which reads nothing
    again; with ``place``, landing where that node is in ``view``
    (``ViewSwitch.counterpart``)."""

    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    view: View
    place: Node | None = None


@dataclasses.dataclass(frozen=True, slots=True)
class CloseViews:
    """Releases a superseded or discarded ``VersionViews``, on an App-hosted
    worker: a screen-hosted one would be cancelled mid-close when the
    screen unmounts."""

    views: ViewsHandle


@dataclasses.dataclass(frozen=True, slots=True)
class LoadPage:
    """The ``size`` page of ``node``'s children from ``offset`` (``sdk.children_page``),
    read by what read ``node`` (``VersionViews.provider_for``)."""

    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    node: Node
    offset: int
    size: int


@dataclasses.dataclass(frozen=True, slots=True)
class LoadPreview:
    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    node: Node
    plan: PreviewPlan
    read_limit: int


@dataclasses.dataclass(frozen=True, slots=True)
class LoadListOverview:
    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    node: Node
    item_cap: int
    read_limit: int
    max_concurrent: int


@dataclasses.dataclass(frozen=True, slots=True)
class ResolveGoto:
    """Finds ``target``'s chain from the root of its view, with the ``page_size`` page of
    each ancestor's children that holds the next step (``sdk.find_path_with_pages``)."""

    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    target: NodeRef
    page_size: int


@dataclasses.dataclass(frozen=True, slots=True)
class LoadGuest:
    """Where the guest systems mount the volumes of ``views`` (``VersionViews.guest``)."""

    epoch: Epoch
    request: RequestId
    views: ViewsHandle


@dataclasses.dataclass(frozen=True, slots=True)
class OpenUnit:
    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    node: Node
    purpose: UnitPurpose


@dataclasses.dataclass(frozen=True, slots=True)
class ShowUnit:
    """Pushes the screen ``purpose`` names for ``unit``."""

    unit: RestorableUnit
    purpose: UnitPurpose


@dataclasses.dataclass(frozen=True, slots=True)
class OpenExport:
    """Pushes the export dialog for ``node``, read through ``views``."""

    views: ViewsHandle
    node: Node


@dataclasses.dataclass(frozen=True, slots=True)
class SizeFolder:
    """Sums up what folder ``node`` holds below it (``sdk.du``)."""

    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    node: Node


@dataclasses.dataclass(frozen=True, slots=True)
class CancelDetailFetch:
    """Stops the detail pane's in-flight fetch, for a selection that starts
    none of its own (one that does supersedes it by running exclusively)."""


UnitCmd = (
    LoadRoot
    | SwitchView
    | CloseViews
    | LoadPage
    | LoadPreview
    | LoadListOverview
    | ResolveGoto
    | LoadGuest
    | OpenUnit
    | ShowUnit
    | OpenExport
    | SizeFolder
    | CancelDetailFetch
    | Notify
)
