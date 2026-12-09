"""``UnitMsg``: every event ``UnitScreen``'s store handles. Every fetch
result carries the ``epoch``/``request`` of the ``Cmd`` that started it, so
``update()`` can drop a stale one."""

from __future__ import annotations

import dataclasses
import enum

from synology_apm_repo.browser.core.keys import Epoch, RequestId, ViewsHandle
from synology_apm_repo.browser.core.unit.model import DetailBody, UnitPurpose
from synology_apm_repo.sdk import ChildPage, DiskUsage, GuestInfo, Node, NodeRef, PagedPath, RestorableUnit


@dataclasses.dataclass(frozen=True, slots=True)
class RootRequested:
    """A fresh root load, the version's views reopened, in the view the model says (``update``'s
    ``_root_view``)."""

    invalidate: bool


@dataclasses.dataclass(frozen=True, slots=True)
class ViewSwitched:
    """Read a version of disks in its other view, landing where ``place`` (the
    selection, if any) is there; nothing for a version with one view."""

    place: Node | None


@dataclasses.dataclass(frozen=True, slots=True)
class RootLoaded:
    """The root loaded, read through ``views`` (the version's ``VersionViews``); ``place``
    is where a switch of view lands, ``None`` for the root; ``switchable`` whether the
    views switch (``VersionViews.other``)."""

    epoch: Epoch
    request: RequestId
    views: ViewsHandle
    root: Node
    place: NodeRef | None = None
    switchable: bool = False


@dataclasses.dataclass(frozen=True, slots=True)
class RootLoadFailed:
    epoch: Epoch
    request: RequestId
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class ChildrenRequested:
    """A request for ``node``'s first page of children; a no-op if they
    are loaded or loading."""

    node: Node


class PageDirection(enum.Enum):
    """Which page ``PageRequested`` turns to."""

    NEXT = enum.auto()
    PREVIOUS = enum.auto()


@dataclasses.dataclass(frozen=True, slots=True)
class PageRequested:
    """The next or previous page of ``node``'s children in place of the one shown."""

    node: Node
    direction: PageDirection


@dataclasses.dataclass(frozen=True, slots=True)
class PageLoaded:
    """A page of ``ref``'s children: its first after an expand, or the one a page
    turn asked for."""

    epoch: Epoch
    request: RequestId
    ref: NodeRef
    page: ChildPage


@dataclasses.dataclass(frozen=True, slots=True)
class PageLoadFailed:
    """A page fetch's failure: an error leaf under ``ref`` when no page of it is
    shown yet, a warning toast over the page shown otherwise."""

    epoch: Epoch
    request: RequestId
    ref: NodeRef
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class GotoRequested:
    """A ``g`` target in this version; resolved once the root has loaded."""

    target: NodeRef


@dataclasses.dataclass(frozen=True, slots=True)
class GotoResolved:
    """The goto's target with the page of each ancestor's children on its way."""

    epoch: Epoch
    request: RequestId
    path: PagedPath


@dataclasses.dataclass(frozen=True, slots=True)
class GotoNotFound:
    epoch: Epoch
    request: RequestId


@dataclasses.dataclass(frozen=True, slots=True)
class GotoInOtherView:
    """The goto's target names nothing in the view shown, but ``found`` in the
    version's other view, as ``message`` says (``other_view_message``)."""

    epoch: Epoch
    request: RequestId
    found: NodeRef
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class GotoFailed:
    epoch: Epoch
    request: RequestId
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class UnitOpenRequested:
    """Open leaf ``node`` as a unit, for ``purpose``."""

    node: Node
    purpose: UnitPurpose


@dataclasses.dataclass(frozen=True, slots=True)
class ExportRequested:
    """Export ``node``: one file, or everything below a folder."""

    node: Node


@dataclasses.dataclass(frozen=True, slots=True)
class UnitOpened:
    epoch: Epoch
    request: RequestId
    unit: RestorableUnit
    purpose: UnitPurpose


@dataclasses.dataclass(frozen=True, slots=True)
class UnitOpenFailed:
    epoch: Epoch
    request: RequestId
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class GuestLoaded:
    """What ``VersionViews.guest`` said; ``None`` when no disk could be read or the disks cannot be interpreted."""

    epoch: Epoch
    request: RequestId
    guest: GuestInfo | None


@dataclasses.dataclass(frozen=True, slots=True)
class GuestLoadFailed:
    epoch: Epoch
    request: RequestId
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class FolderSizeRequested:
    """Sum up what folder ``node`` holds below it."""

    node: Node


@dataclasses.dataclass(frozen=True, slots=True)
class FolderSized:
    epoch: Epoch
    request: RequestId
    node: Node
    usage: DiskUsage


@dataclasses.dataclass(frozen=True, slots=True)
class FolderSizeFailed:
    epoch: Epoch
    request: RequestId
    message: str


@dataclasses.dataclass(frozen=True, slots=True)
class FilterOpened:
    ref: NodeRef


@dataclasses.dataclass(frozen=True, slots=True)
class FilterTextChanged:
    text: str


@dataclasses.dataclass(frozen=True, slots=True)
class FilterClosed:
    pass


@dataclasses.dataclass(frozen=True, slots=True)
class FolderSelected:
    """The user navigated to ``folder`` (in the folder tree or the file
    table): the file table shows its children. A flat category's are
    fetched here (it has no expand arrow); any other folder's come with its
    expansion (``ChildrenRequested``). A List-overview group, which has no
    file-table contents, leaves the selection as it was."""

    folder: Node


@dataclasses.dataclass(frozen=True, slots=True)
class DetailRequested:
    """The user selected ``node`` (a folder, a file row, a goto landing):
    the detail pane shows its header and, for a leaf or a SharePoint List
    group, fetches what goes under it."""

    node: Node


@dataclasses.dataclass(frozen=True, slots=True)
class DetailResolved:
    """The finished body of the detail fetch ``request`` started."""

    epoch: Epoch
    request: RequestId
    body: DetailBody


@dataclasses.dataclass(frozen=True, slots=True)
class VerboseSet:
    verbose: bool


UnitMsg = (
    RootRequested
    | ViewSwitched
    | RootLoaded
    | RootLoadFailed
    | ChildrenRequested
    | PageRequested
    | PageLoaded
    | PageLoadFailed
    | GotoRequested
    | GotoResolved
    | GotoNotFound
    | GotoInOtherView
    | GotoFailed
    | UnitOpenRequested
    | ExportRequested
    | UnitOpened
    | UnitOpenFailed
    | GuestLoaded
    | GuestLoadFailed
    | FolderSizeRequested
    | FolderSized
    | FolderSizeFailed
    | FilterOpened
    | FilterTextChanged
    | FilterClosed
    | FolderSelected
    | DetailRequested
    | DetailResolved
    | VerboseSet
)
