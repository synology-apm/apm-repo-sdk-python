"""The Repository Layer, the SDK's facade (see ``ARCHITECTURE.md``'s
"Repository Layer"): ``Session``/``Repository``/``Catalog`` and every
public name they need, gathered from below — the value types their methods
return.
The export surface is gathered separately, in ``synology_apm_repo.sdk.export``.

Internal: the top-level ``synology_apm_repo.sdk`` package re-exports all of
it, and consumers import from there.
"""

from __future__ import annotations

from ..catalog.connection import Connection
from ..catalog.version import Version
from ..catalog.workload import Workload
from ..dedup.keys import KeyVerification
from ..findings import Finding, Stage, Symptom, VerifyLevel, VerifyOptions, VerifyScope, VerifyTuning
from ..storage.layout import RepositoryLayout
from ..units.other_view import BackupItemMatch, DiskImageMatch, OtherViewMatch, VolumePathMatch
from ..units.pages import CHILDREN_PAGE_SIZE, ChildPage, children_page
from ..units.resolve import PagedPath, find_path_with_pages
from ..units.version_views import Elsewhere, Located, Location, Missing, VersionViews, ViewSwitch
from ..units.views import BackupView, BrowseView, ObjectIndexView, View
from .catalog import (
    Catalog,
    CatalogFrame,
    Frame,
    RawFrame,
    Reached,
    RootFrame,
    VersionFrame,
    VersionLocation,
    WorkloadFrame,
)
from .key_manager import validate_key_string
from .repository import KeyStatus, Repository, SetKeyResult
from .session import Session, TraceEvent

__all__ = [
    "CHILDREN_PAGE_SIZE",
    "BackupItemMatch",
    "BackupView",
    "BrowseView",
    "Catalog",
    "CatalogFrame",
    "ChildPage",
    "Connection",
    "DiskImageMatch",
    "Elsewhere",
    "Finding",
    "Frame",
    "KeyStatus",
    "KeyVerification",
    "Located",
    "Location",
    "Missing",
    "ObjectIndexView",
    "OtherViewMatch",
    "PagedPath",
    "RawFrame",
    "Reached",
    "Repository",
    "RepositoryLayout",
    "RootFrame",
    "Session",
    "SetKeyResult",
    "Stage",
    "Symptom",
    "TraceEvent",
    "VerifyLevel",
    "VerifyOptions",
    "VerifyScope",
    "VerifyTuning",
    "Version",
    "VersionFrame",
    "VersionLocation",
    "VersionViews",
    "View",
    "ViewSwitch",
    "VolumePathMatch",
    "Workload",
    "WorkloadFrame",
    "children_page",
    "find_path_with_pages",
    "validate_key_string",
]
