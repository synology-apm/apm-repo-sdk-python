"""Ref parsing and tree walking shared by ``ls``/``tree``/``find``/``du``/``cat``/``export``.

A CLI ``<ref>`` argument is ``<path>[#<fragment>]``: ``<path>`` is what to
open (a local directory, or with ``--profile`` a root in that profile's
store) and the fragment where to navigate once there, via
``Repository.locate``, so ``ls``/``tree`` never branch on ref kind. A ref that names
nothing in its view but something in its version's other view fails saying what, and
what to pass or drop instead (``--no-browse``).
"""

from __future__ import annotations

import contextlib
import dataclasses
from collections.abc import AsyncIterator

from synology_apm_repo.cli.errors import fail
from synology_apm_repo.cli.repo_session import opened_repo
from synology_apm_repo.cli.state import CliState
from synology_apm_repo.cli.strings import (
    BACKUP_ITEM_IN_BROWSE_HINT,
    DISK_IMAGE_IN_BROWSE_HINT,
    VOLUME_PATH_IN_BACKUP_HINT,
)
from synology_apm_repo.sdk import (
    BackupItemMatch,
    CatalogFrame,
    DiskImageMatch,
    Elsewhere,
    Located,
    Missing,
    NodeRef,
    OtherViewMatch,
    RawFrame,
    Reached,
    Repository,
    RestorableUnit,
    RootFrame,
    UnitKind,
    VersionFrame,
    View,
    VolumePathMatch,
    WorkloadFrame,
    node_kind_label,
)
from synology_apm_repo.sdk.presentation import quote
from synology_apm_repo.sdk.presentation.wording import other_view_message

#: Where a listing command's REF landed: above a version, or on a node.
type Walked = RootFrame | CatalogFrame | WorkloadFrame | Located | RawFrame


@dataclasses.dataclass(frozen=True, slots=True)
class ParsedRef:
    """A CLI ``<ref>`` argument split into the path to open and the parsed
    navigation fragment."""

    fs_path: str
    node_ref: NodeRef


def parse_ref_argument(value: str, view: View) -> ParsedRef:
    """``value`` read in ``view``. A bare path (no ``#``) is a human ref with zero
    segments — "browse from the top of whatever's discovered there". A fragment that
    does not parse is the CLI error exit."""
    if "#" not in value:
        return ParsedRef(fs_path=value, node_ref=NodeRef.human(value, view=view))
    try:
        node_ref = NodeRef.parse(value, view=view)
    except ValueError as exc:
        fail(str(exc), cause=exc)
    return ParsedRef(fs_path=node_ref.repo_path, node_ref=node_ref)


@dataclasses.dataclass(frozen=True, slots=True)
class WalkedRef:
    """Where a listing command's REF landed: the open repository, the frame
    it walked to, the REF's filesystem path and whether to show refs."""

    repo: Repository
    frame: Walked
    fs_path: str
    show_ref: bool


@contextlib.asynccontextmanager
async def walked_ref(
    state: CliState, ref: str, key: str | None, *, profile: str | None, view: View, show_ref: bool
) -> AsyncIterator[WalkedRef]:
    """Parse REF, read in ``view``, open its repository (``opened_repo``) and walk to it,
    for ``ls``/``tree``/``find``/``du``. ``--verbose`` implies ``--ref``."""
    parsed = parse_ref_argument(ref, view)
    async with opened_repo(parsed.fs_path, key, profile=profile, state=state) as repo:
        frame = await repo.locate(parsed.node_ref)
        walked = reached(frame) if isinstance(frame, VersionFrame) else frame
        yield WalkedRef(repo, walked, parsed.fs_path, state.verbose or show_ref)


def reached(frame: VersionFrame) -> Located:
    """The node ``frame``'s ref names in its version; a ref that names something in the
    other view instead fails saying what and what to pass or drop, one that names nothing
    raises its ``NotFoundError``."""
    match frame.location:
        case Located() as located:
            return located
        case Elsewhere(match=match):
            fail(f"{other_view_message(match)}; {_other_view_hint(match)}")
        case Missing(error=error):
            raise error


def _other_view_hint(match: OtherViewMatch) -> str:
    match match:
        case DiskImageMatch():
            return DISK_IMAGE_IN_BROWSE_HINT
        case BackupItemMatch(version=version):
            return BACKUP_ITEM_IN_BROWSE_HINT.format(version=quote(str(version)))
        case VolumePathMatch():
            return VOLUME_PATH_IN_BACKUP_HINT


async def resolve_reached(repo: Repository, node_ref: NodeRef) -> Reached:
    """``Repository.resolve``, failing as ``reached`` does for a ref into a version."""
    frame = await repo.locate(node_ref)
    match frame:
        case VersionFrame():
            return reached(frame)
        case RawFrame():
            return frame
        case _:
            return await repo.resolve(node_ref)  # raises: the ref stops above a version


async def resolve_restorable(repo: Repository, node_ref: NodeRef, *, ref: str, hint: str) -> RestorableUnit:
    """``resolve_reached`` narrowed to a single item, its content read once
    (``ContentSource.once``: what it reads is not kept in the caches) —
    ``fail()``s with ``hint`` appended when REF instead names a folder, or a guest link or
    device, which are not files.
    For ``cat``, whose entire output *is* one item's content and so has
    nothing meaningful to do with a folder ref."""
    frame = await resolve_reached(repo, node_ref)
    node = frame.node
    if not node.is_leaf:
        fail(f"{quote(ref)} names a folder, not a single item — {hint}")
    if node.kind in (UnitKind.SYMLINK, UnitKind.SPECIAL):
        fail(f"{quote(ref)} names a {node_kind_label(node)}, not a file — {hint}")
    unit = await frame.unit()
    return dataclasses.replace(unit, content=unit.content.once())
