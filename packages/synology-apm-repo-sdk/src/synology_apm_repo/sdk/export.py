"""Exporting a ``RestorableUnit``'s content: the sink contract a consumer
implements for its own destination (``ExportSink`` and the writers it
hands out), the built-in ``LocalFileSink``/``BufferedExportSink``,
``run_export`` and the ``ExportOptions`` it takes (``Holes``,
``ExportTuning``, ``MetadataFacet``), ``export_item`` (the one way an item
is exported, its metadata included), the ``ExportContext`` an
``export_range`` runs in, the folder-export helpers that plan, check and
run a whole subtree into a local directory,
the ``NameRule`` that turns stored names into file names, and
``preload_resource_tracker``, the start-up hook a frontend that
captures stderr calls before export or verify starts a worker pool.
"""

from __future__ import annotations

from .api.export import run_export
from .api.export_item import ExportWarning, ItemExport, UnusedFallback, export_item
from .api.export_tree import (
    IncompleteItem,
    Overwrite,
    ReadyTree,
    RenamedItem,
    SkippedItem,
    TreeExport,
    TreeItem,
    TreePlan,
    TreeProblem,
    TreeProblemKind,
    plan_tree_export,
    preflight_tree,
    run_tree_export,
)
from .concurrency import preload_resource_tracker
from .dedup.buffered_export_sink import BufferedExportSink, FlushableSegment
from .dedup.export_scheduler import (
    MAX_EXPORT_WORKERS,
    ExportContext,
    ExportOptions,
    ExportProgressCallback,
    ExportTuning,
)
from .dedup.export_sink import (
    AbortOutcome,
    ExportSink,
    ExportWriter,
    Holes,
    MetadataFacet,
    RandomAccessExportSink,
    SegmentWriter,
    SinkCaps,
    SinkDescriptor,
    WorkerTarget,
    WorkerWriter,
)
from .dedup.extent import ExportResult
from .dedup.local_file_sink import Destination, LocalFileSink, RenameTaken
from .names import Namer, NameRule, Platform, host_names

__all__ = [
    "MAX_EXPORT_WORKERS",
    "AbortOutcome",
    "BufferedExportSink",
    "Destination",
    "ExportContext",
    "ExportOptions",
    "ExportProgressCallback",
    "ExportResult",
    "ExportSink",
    "ExportTuning",
    "ExportWarning",
    "ExportWriter",
    "FlushableSegment",
    "Holes",
    "IncompleteItem",
    "ItemExport",
    "LocalFileSink",
    "MetadataFacet",
    "NameRule",
    "Namer",
    "Overwrite",
    "Platform",
    "RandomAccessExportSink",
    "ReadyTree",
    "RenameTaken",
    "RenamedItem",
    "SegmentWriter",
    "SinkCaps",
    "SinkDescriptor",
    "SkippedItem",
    "TreeExport",
    "TreeItem",
    "TreePlan",
    "TreeProblem",
    "TreeProblemKind",
    "UnusedFallback",
    "WorkerTarget",
    "WorkerWriter",
    "export_item",
    "host_names",
    "plan_tree_export",
    "preflight_tree",
    "preload_resource_tracker",
    "run_export",
    "run_tree_export",
]
