"""``export_item``: the one way an item is exported, by every frontend and by a folder
export for each of its items. It opens the item for an export
(``UnitProvider.open_for_export``: a disk image read as the caller's
``DiskReadOptions`` say), writes its content (``run_export``) and, into a local file,
its own metadata (``UnitProvider.restore_metadata``), the parts
``ExportOptions.metadata`` names.

Metadata never fails an export: what was not written, whether the destination did not
take a part or the metadata could not be read at all, is an ``ExportWarning``.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path

from ..dedup.export_scheduler import ExportOptions
from ..dedup.export_sink import ExportSink, MetadataFacet
from ..dedup.extent import ExportResult
from ..dedup.local_file_sink import LocalFileSink
from ..errors import ApmRepoError
from ..presentation.wording import skipped_metadata_text
from ..units.base import Node, SkippedMetadata
from ..units.disk_read import DiskReadOptions, OpenedItem
from ..units.unit_provider import UnitProvider
from .export import run_export


@dataclasses.dataclass(frozen=True, slots=True)
class ExportWarning:
    """Part of an exported item's metadata that was not written
    (``UnitProvider.restore_metadata``): the destination did not take it, or the
    metadata could not be read (``facet`` ``None``). The item and the rest of its
    metadata are written. Parts the host or the destination has no such thing for are
    rolled up: one warning per facet per export, at the first item it was skipped for.

    Attributes:
        relative: The file's or folder's path, shown to the user (``""`` for the item or
            folder exported itself).
        facet: Which part; ``None`` for all of it.
        stream: For ``MetadataFacet.STREAMS``, the stream's name (none on a rolled-up
            warning).
        reason: Why, as the host or the reading said it.
    """

    relative: str
    facet: MetadataFacet | None
    stream: str | None
    reason: str

    @property
    def description(self) -> str:
        """How a warning line words it, after the path (``wording.skipped_metadata_text``)."""
        return skipped_metadata_text(self.facet, self.stream, self.reason)


class ExportWarnings:
    """An export's warnings as they come, the unsupported ones rolled up per facet."""

    def __init__(self) -> None:
        self._warnings: list[ExportWarning] = []
        #: Per facet skipped as unsupported: the index of its warning, and for how many items.
        self._unsupported: dict[MetadataFacet | None, tuple[int, int]] = {}

    def add(self, relative: str, skipped: SkippedMetadata) -> None:
        """A part of the metadata of ``relative`` that was not written."""
        if not skipped.unsupported:
            self._warnings.append(ExportWarning(relative, skipped.facet, skipped.stream, skipped.reason))
            return
        if (seen := self._unsupported.get(skipped.facet)) is not None:
            self._unsupported[skipped.facet] = (seen[0], seen[1] + 1)
            return
        self._unsupported[skipped.facet] = (len(self._warnings), 1)
        self._warnings.append(ExportWarning(relative, skipped.facet, None, skipped.reason))

    def warnings(self) -> list[ExportWarning]:
        """Every warning, in order; a rolled-up one says for how many more it was skipped."""
        out = list(self._warnings)
        for index, count in self._unsupported.values():
            if count > 1:
                first = out[index]
                out[index] = dataclasses.replace(first, reason=f"{first.reason} (and {count - 1} more)")
        return out


@dataclasses.dataclass(frozen=True, slots=True)
class UnusedFallback:
    """A disk image exported whole although only its used blocks were asked for
    (``OpenedItem.fallback``).

    Attributes:
        relative: The disk image's path, shown to the user (``""`` for the item exported
            itself).
        reason: Why its used blocks could not be told.
    """

    relative: str
    reason: ApmRepoError


@dataclasses.dataclass(frozen=True, slots=True)
class ItemExport:
    """What ``export_item`` did.

    Attributes:
        result: What was written.
        opened: The item as it was opened: for a disk image, whether its unused blocks
            were left out (``OpenedItem.unused``) and why not (``OpenedItem.fallback``).
        warnings: Metadata that was not written.
    """

    result: ExportResult
    opened: OpenedItem
    warnings: list[ExportWarning] = dataclasses.field(default_factory=list)


async def export_item(
    provider: UnitProvider,
    node: Node,
    sink: ExportSink,
    options: ExportOptions | None = None,
    *,
    disk: DiskReadOptions | None = None,
) -> ItemExport:
    """Exports ``node``, an item of ``provider``, into ``sink``: opens it
    (``UnitProvider.open_for_export``, a disk image read as ``disk`` says), writes its
    content (``run_export`` with ``options``) and, when ``sink`` is a ``LocalFileSink``,
    its metadata (the parts ``options.metadata`` names) onto the file written
    (``ExportWarning``).

    Raises:
        NotRestorableError: ``node`` has no restorable content.
        ApmRepoError: Opening or reading it failed.
        ValueError: The sink's ``segment_size`` is not a positive multiple of 4096 (as
            for ``run_export``).
        OSError: The sink failed (as for ``run_export``).
    """
    options = options if options is not None else ExportOptions()
    opened = await provider.open_for_export(node, disk)
    result = await run_export(opened.unit.content, sink, options)
    warnings = ExportWarnings()
    if isinstance(sink, LocalFileSink):
        await restore_metadata(provider, node, sink.destination, options.metadata, "", warnings)
    return ItemExport(result, opened, warnings.warnings())


async def restore_metadata(
    provider: UnitProvider,
    node: Node,
    path: Path,
    facets: frozenset[MetadataFacet],
    relative: str,
    warnings: ExportWarnings,
) -> None:
    """``provider.restore_metadata`` of ``node``'s ``facets`` onto ``path``, shown as
    ``relative``: what it did not write goes into ``warnings``, all of the metadata when
    it fails. Nothing when ``facets`` is empty."""
    if not facets:
        return
    try:
        skipped = await provider.restore_metadata(node, path, facets)
    except (ApmRepoError, OSError) as exc:
        reason = exc.safe_message if isinstance(exc, ApmRepoError) else str(exc)
        skipped = [SkippedMetadata(None, reason)]
    for each in skipped:
        warnings.add(relative, each)
