"""Exporting a folder: ``plan_tree_export`` maps each item below it to a
destination, ``preflight_tree`` checks those destinations against the disk,
and ``run_tree_export`` writes the items.

Each output folder's names are given by a ``Namer`` under the plan's
``NameRule`` (``Namer.names``): a valid name keeps itself; one the rule
refuses is made safe, and one another entry of its folder already has under
the rule (``Docs`` beside ``docs`` where case does not matter) is numbered,
each reported as a ``RenamedItem``. Nothing is merged and no name is skipped.

A planned name found taken when its file is written (a file made since
preflight, or one it only answers to) gives way to the next name its folder's
``Namer`` gives, reported as a ``RenamedItem``; only a file under the item's own
name is overwritten, and only under ``Overwrite.REPLACE``.

A run opens each item as ``export_item`` does and writes each file's and folder's
metadata (``ExportOptions.metadata``); what is not written is an ``ExportWarning``.
Files ``UnitProvider.link_key`` says are one are written once and hard linked, or
written again where a link cannot be made.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import enum
import os
from collections.abc import Callable, Hashable, Iterator
from contextlib import aclosing
from pathlib import Path

from ..dedup.export_scheduler import ExportOptions, ExportProgressCallback
from ..dedup.extent import ExportResult
from ..dedup.local_file_sink import Destination, LocalFileSink, RenameTaken
from ..errors import NotRestorableError
from ..names import Namer, NameRule
from ..presentation.export_target import destination_state, part_path_for
from ..presentation.format import pluralize
from ..presentation.wording import incomplete_text, note_text, unavailable_text
from ..units.base import (
    FolderNote,
    Incomplete,
    Lack,
    MissingFragments,
    Node,
    RawChatId,
    Unavailable,
)
from ..units.disk_read import DiskReadOptions
from ..units.unit_provider import UnitProvider
from .export import run_export
from .export_item import ExportWarning, ExportWarnings, UnusedFallback, restore_metadata

_NO_CONTENT = Unavailable(Lack.NO_CONTENT)


class Overwrite(enum.Enum):
    """Whether an export may replace a file already at its destination."""

    #: A file there is left alone.
    REFUSE = "refuse"
    #: A file there under the destination's own name is replaced.
    REPLACE = "replace"


@dataclasses.dataclass(frozen=True, slots=True)
class TreeItem:
    """One item to export: ``node`` to ``path``, shown to the user as ``relative``."""

    node: Node
    path: Path
    relative: str


@dataclasses.dataclass(frozen=True, slots=True)
class SkippedItem:
    """An item that is not exported: its content cannot be read (its ``Node.access``).

    Attributes:
        relative: Its path, shown to the user.
        access: Why it cannot be read.
    """

    relative: str
    access: Unavailable

    @property
    def description(self) -> str:
        """How a skipped-item line words why, after the item's path
        (``wording.unavailable_text``)."""
        return unavailable_text(self.access)


@dataclasses.dataclass(frozen=True, slots=True)
class IncompleteItem:
    """Something exported only in part, and what is missing: an item whose content could
    only be partly resolved (its unit's ``Node.incomplete``), or a folder whose listing
    leaves something out (one of its ``Page.notes``), found while planning.

    Attributes:
        relative: The item's or folder's path, shown to the user (``""`` for the folder
            exported itself).
        reason: What is missing.
    """

    relative: str
    reason: Incomplete | FolderNote

    @property
    def left_out(self) -> bool:
        """Whether ``reason`` is a folder's note, meaning something below it was not
        exported at all, rather than exported in part."""
        return not isinstance(self.reason, MissingFragments | RawChatId)

    @property
    def description(self) -> str:
        """How an incomplete-item line words ``reason``, after the path
        (``wording.incomplete_text`` or ``wording.note_text``)."""
        if isinstance(self.reason, MissingFragments | RawChatId):
            return incomplete_text(self.reason)
        return note_text(self.reason)


@dataclasses.dataclass(frozen=True, slots=True)
class RenamedItem:
    """An item written under another name than its own: one the ``NameRule`` refused
    (made safe), one its folder had already under the rule (numbered), or one found
    taken when it was written.

    Attributes:
        relative: Its path under its own name, shown to the user.
        written: Its path as written.
    """

    relative: str
    written: str


@dataclasses.dataclass(frozen=True, slots=True)
class TreePlan:
    """The items to export below ``output``, and those skipped or numbered while
    planning; ``preflight_tree`` checks it against the disk.

    Attributes:
        items: Items, each folder's in the provider's order, a folder's before those of its
            subfolders.
        skipped: Skipped while planning.
        renamed: Renamed while planning: names the ``NameRule`` refused, made safe, and
            names their folder had already, numbered.
        incomplete: Folders whose listing leaves something out, each note once.
        output: The folder the items go below.
        rule: How stored names became file names.
        namers: Each output folder's names, from which a run numbers an item whose
            planned name it finds taken.
        folders: The folder exported (``relative`` ``""``, at ``output``) and every
            folder planned below it, each before those below it; a run writes their
            metadata.
    """

    items: list[TreeItem]
    skipped: list[SkippedItem]
    renamed: list[RenamedItem]
    output: Path
    rule: NameRule
    namers: dict[Path, Namer] = dataclasses.field(repr=False)
    incomplete: list[IncompleteItem] = dataclasses.field(default_factory=list)
    folders: list[TreeItem] = dataclasses.field(default_factory=list)


@dataclasses.dataclass(frozen=True, slots=True)
class _Folder:
    """A folder to plan the children of: ``node`` written to ``path``, shown as ``relative``."""

    node: Node
    path: Path
    relative: str


def _own_name(child: Node) -> str:
    """The name ``child`` is written under before its folder's rule applies."""
    return child.file_name or child.name


def _plan_folder(
    entries: list[Node], folder: _Folder, namer: Namer, renamed: list[RenamedItem]
) -> Iterator[SkippedItem | TreeItem | _Folder]:
    """The plan for ``entries``, the children of ``folder``, in their order: the readable
    ones named together by ``namer`` (``Namer.names``), the rest skipped."""

    def shown(name: str) -> str:
        return f"{folder.relative}/{name}" if folder.relative else name

    readable = [child for child in entries if not isinstance(child.access, Unavailable)]
    own = [_own_name(child) for child in readable]
    written = dict(zip(map(id, readable), zip(own, namer.names(own), strict=True), strict=True))
    for child in entries:
        if isinstance(child.access, Unavailable):
            yield SkippedItem(shown(_own_name(child)), child.access)
            continue
        own_name, name = written[id(child)]
        if name != own_name:
            renamed.append(RenamedItem(shown(own_name), shown(name)))
        path, relative = folder.path / name, shown(name)
        yield TreeItem(child, path, relative) if child.is_leaf else _Folder(child, path, relative)


async def plan_tree_export(
    provider: UnitProvider, folder: Node, output: Path, *, rule: NameRule | None = None
) -> TreePlan:
    """Every exportable item below ``folder``, a folder's items before those of its
    subfolders (``UnitProvider.walk``), with its destination under ``output``. Nothing is
    written.

    A child whose content cannot be read (``Node.access``: an unreadable volume, a link,
    a cloud-only or encrypted file) is skipped, by its metadata alone.

    Args:
        provider: The provider ``folder`` is from.
        folder: The folder whose items are exported.
        output: The folder they go below.
        rule: How stored names become file names; ``NameRule.export()`` (this host's
            rules) by default.

    Raises:
        ApmRepoError: A folder below ``folder`` cannot be listed.
    """
    rule = rule if rule is not None else NameRule.export()
    items: list[TreeItem] = []
    skipped: list[SkippedItem] = []
    renamed: list[RenamedItem] = []
    incomplete: list[IncompleteItem] = []
    namers: dict[Path, Namer] = {}
    # The folders planned, waiting for their batch; the walk skips every other folder.
    folders = {folder.ref: _Folder(folder, output, "")}
    planned_folders = [TreeItem(folder, output, "")]
    async with aclosing(provider.walk(folder)) as walk:
        async for batch in walk:
            target = folders.pop(batch.dir.ref)
            if batch.failed is not None:
                raise batch.failed
            namer = namers.setdefault(target.path, Namer(rule))
            incomplete.extend(IncompleteItem(target.relative, note) for note in batch.notes)
            for planned in _plan_folder(batch.entries, target, namer, renamed):
                match planned:
                    case SkippedItem():
                        skipped.append(planned)
                    case TreeItem():
                        items.append(planned)
                    case _Folder():
                        folders[planned.node.ref] = planned
                        planned_folders.append(TreeItem(planned.node, planned.path, planned.relative))
            for entry in batch.entries:
                if not entry.is_leaf and entry.ref not in folders:
                    walk.skip(entry)
    return TreePlan(items, skipped, renamed, output, rule, namers, incomplete, planned_folders)


class TreeProblemKind(enum.Enum):
    """What stops a folder export before it writes anything."""

    DIRECTORY_IN_THE_WAY = "directory_in_the_way"
    FILE_IN_THE_WAY = "file_in_the_way"
    EXISTS = "exists"


@dataclasses.dataclass(frozen=True, slots=True)
class TreeProblem:
    """The first reason a folder export cannot start.

    Attributes:
        path: The destination that cannot be written, or for ``EXISTS`` the first
            of the ``existing`` destinations.
        blocker: For ``FILE_IN_THE_WAY``, the file standing where a parent folder
            of ``path`` has to be.
        existing: For ``EXISTS``, how many destinations are already taken.
        total: For ``EXISTS``, how many items the plan has.
    """

    kind: TreeProblemKind
    path: Path
    blocker: Path | None = None
    existing: int = 0
    total: int = 0

    def message(self, *, force_hint: bool = False) -> str:
        """This problem as one sentence; ``force_hint`` adds the ``--force``
        advice where the surface has that option."""
        match self.kind:
            case TreeProblemKind.DIRECTORY_IN_THE_WAY:
                return f"{self.path} is a directory — an item cannot replace it"
            case TreeProblemKind.FILE_IN_THE_WAY:
                return f"{self.blocker} is a file, so {self.path} cannot be created under it"
            case TreeProblemKind.EXISTS:
                existing, files = self.existing, pluralize(self.total, "file")
                text = (
                    f"{existing} of {self.total} destination {files} already "
                    f"{pluralize(existing, 'exists', 'exist')}, starting with {self.path}"
                )
                return f"{text} — pass --force to overwrite {pluralize(existing, 'it', 'them')}" if force_hint else text


@dataclasses.dataclass(frozen=True, slots=True)
class ReadyTree:
    """A plan whose destinations passed ``preflight_tree``.

    Attributes:
        plan: The plan that passed.
        replaceable: Destinations a file has under its own name already, which the
            run replaces (only under ``Overwrite.REPLACE``).
    """

    plan: TreePlan
    replaceable: frozenset[Path] = frozenset()


class _DiskCheck:
    """One look at the disk for a plan: each folder's state and listing, read once."""

    def __init__(self, output: Path, rule: NameRule) -> None:
        self._output = output
        self._rule = rule
        self._directories: set[Path] = set()
        self._listings: dict[Path, frozenset[str]] = {}

    def parent_blocker(self, path: Path) -> Path | None:
        """A file standing where a parent folder of ``path`` goes. An existing folder's
        own parents are folders too, so a folder seen to exist ends the search."""
        for parent in path.parents:
            if parent == self._output or parent in self._directories:
                return None
            state = destination_state(parent)
            if state == "file":
                return parent
            if state == "directory":
                self._directories.add(parent)
                return None
        return None

    def under_own_name(self, path: Path) -> bool:
        """Whether what ``path`` finds is there under ``path``'s own name, as the rule
        tells names apart, rather than one it only answers to (a Windows short name, a
        case variant where the rule tells case apart)."""
        folder = path.parent
        if (names := self._listings.get(folder)) is None:
            try:
                names = frozenset(self._rule.fold(name) for name in os.listdir(folder))
            except OSError:
                names = frozenset()
            self._listings[folder] = names
        return self._rule.fold(path.name) in names


def preflight_tree(plan: TreePlan, *, overwrite: Overwrite) -> ReadyTree | TreeProblem:
    """Checks every destination of ``plan`` against the disk before anything is written.

    A directory where an item goes, or a file where one of its parent folders goes,
    is a problem whatever ``overwrite`` says. A file already there under an item's own
    name is a problem under ``Overwrite.REFUSE`` and is replaced under
    ``Overwrite.REPLACE``; one the destination only answers to is left alone (the
    item is then written under another name).

    Synchronous, with a few ``stat()`` calls per item and one listing of each folder
    where something is found: call it through ``asyncio.to_thread``.
    """
    check = _DiskCheck(plan.output, plan.rule)
    replaceable: set[Path] = set()
    existing: list[Path] = []
    for item in plan.items:
        state = destination_state(item.path)
        own = state != "missing" and check.under_own_name(item.path)
        if state == "directory" and own:
            return TreeProblem(TreeProblemKind.DIRECTORY_IN_THE_WAY, item.path)
        if (blocker := check.parent_blocker(item.path)) is not None:
            return TreeProblem(TreeProblemKind.FILE_IN_THE_WAY, item.path, blocker)
        if state == "file" and own:
            if overwrite is Overwrite.REPLACE:
                replaceable.add(item.path)
            else:
                existing.append(item.path)
    if existing:
        return TreeProblem(TreeProblemKind.EXISTS, existing[0], existing=len(existing), total=len(plan.items))
    return ReadyTree(plan, frozenset(replaceable))


@dataclasses.dataclass(frozen=True, slots=True)
class TreeExport:
    """What ``run_tree_export`` did.

    Attributes:
        exported: Items written, as written (under another name, if their own was
            taken), with their results.
        skipped: Items skipped, the plan's included.
        renamed: Items written under another name than their own: the plan's, and
            those whose names were found taken when written.
        incomplete: Folders whose listing leaves something out (the plan's), then
            written items that are incomplete.
        warnings: Metadata that was not written, files' as they are written, then
            folders'.
        fallbacks: Disk images exported whole although only their used blocks were
            asked for, and why.
    """

    exported: list[tuple[TreeItem, ExportResult]]
    skipped: list[SkippedItem]
    renamed: list[RenamedItem] = dataclasses.field(default_factory=list)
    incomplete: list[IncompleteItem] = dataclasses.field(default_factory=list)
    warnings: list[ExportWarning] = dataclasses.field(default_factory=list)
    fallbacks: list[UnusedFallback] = dataclasses.field(default_factory=list)

    @property
    def totals(self) -> ExportResult:
        """Every exported item's result, summed."""
        results = [result for _, result in self.exported]
        return ExportResult(
            bytes_written=sum(r.bytes_written for r in results),
            logical_size=sum(r.logical_size for r in results),
            holes=sum(r.holes for r in results),
            zeros=sum(r.zeros for r in results),
        )


def _staged_folder(output: Path) -> Path | None:
    """``<output>.part``, made, when ``output`` and it are both missing: the folder a
    run writes to and renames once it ends."""
    part = part_path_for(output)
    if destination_state(output) != "missing" or destination_state(part) != "missing":
        return None
    part.mkdir(parents=True)
    return part


def _renaming(namers: dict[Path, Namer], item: TreeItem) -> RenameTaken:
    """Names ``item``'s file when its planned name is found taken: the next name its
    folder's ``Namer`` gives for it, in the folder written to."""
    namer, own = namers[item.path.parent], item.path.name
    return lambda taken: taken.with_name(namer.name(own))


def _destination(
    ready: ReadyTree, item: TreeItem, staged: Path | None, keep_partial: bool, rename: RenameTaken
) -> Destination:
    """How ``item``'s file is written: inside the staged folder when there is one (made
    only where the output folder did not exist, so nothing there is replaced), else
    staged as ``<file>.part``, replacing the file preflight found under its own name."""
    if staged is not None:
        return Destination.in_staged_folder(rename=rename, keep_partial=keep_partial)
    if item.path in ready.replaceable:
        return Destination.replace(keep_partial=keep_partial)
    return Destination.new_file(rename=rename, keep_partial=keep_partial)


def _hard_link(first: Path, to: Path) -> bool:
    """Links ``to`` to the file already written at ``first``; ``False`` where the link
    cannot be made (a name there already, a file system without hard links)."""
    try:
        to.parent.mkdir(parents=True, exist_ok=True)
        os.link(first, to)
    except OSError:
        return False
    return True


def _folder_at(folder: TreeItem, plan: TreePlan, staged: Path | None) -> Path | None:
    """Where ``folder`` was written, when it was: the output folder only when the run
    made it (``staged``), a folder below it only when something below it was written."""
    if not folder.relative:
        return staged
    path = folder.path if staged is None else staged / folder.path.relative_to(plan.output)
    return path if path.is_dir() else None


def _named(item: TreeItem, name: str) -> TreeItem:
    """``item`` written under ``name`` in its folder."""
    parent, slash, _ = item.relative.rpartition("/")
    return TreeItem(item.node, item.path.with_name(name), f"{parent}{slash}{name}")


async def run_tree_export(
    provider: UnitProvider,
    ready: ReadyTree,
    options: ExportOptions | None = None,
    *,
    disk: DiskReadOptions | None = None,
    keep_partial: bool = False,
    on_item_start: Callable[[int, TreeItem, LocalFileSink], ExportProgressCallback | None] | None = None,
    on_item_done: Callable[[TreeItem, ExportResult], None] | None = None,
) -> TreeExport:
    """Exports a checked plan's items, one at a time, each opened as ``export_item``
    opens one (``UnitProvider.open_for_export``); the first failure stops the run and
    propagates (items already written stay). Metadata never fails it (``ExportWarning``).

    Where the output folder does not exist yet (nor ``<output>.part``), the whole tree
    is written to ``<output>.part``, its files under their own names, and renamed to
    the output folder once every item is written: a run that does not finish leaves
    ``<output>.part`` with what it wrote (no folder, if it wrote nothing), never an
    output folder that looks complete. Into a folder that exists, each file is staged
    as ``<file>.part`` instead.

    Args:
        provider: The provider the plan's items are from.
        ready: What ``preflight_tree`` returned for the plan.
        options: Each item's ``run_export`` options (default ``ExportOptions()``): how
            its ranges holding no data are written, and its tuning (with ``workers``,
            each item starts and stops its own pool of worker processes). Its
            ``progress``, when set, is each item's that ``on_item_start`` gives none.
            Its ``metadata`` is which parts of each file's and folder's metadata are
            written.
        disk: How each disk image is read (default ``DiskReadOptions()``); one whose
            used blocks cannot be told is exported whole and listed in
            ``TreeExport.fallbacks``.
        keep_partial: Keep what a failed or cancelled item wrote, as ``<file>.part``.
        on_item_start: Called with the item's index in the plan's items, the item, and
            its sink before the item is opened, so a caller can say what is in flight
            while that runs; the item may still turn out to have no content and be
            skipped. May return this item's ``progress`` callback for ``run_export``.
        on_item_done: Called after each item is written, with the item as written.

    Raises:
        ApmRepoError: Opening or reading an item failed.
        OSError: Writing an item failed, or renaming ``<output>.part`` to the output
            folder did.
    """
    run = _TreeRun(provider, ready, options or ExportOptions(), disk, keep_partial, on_item_start, on_item_done)
    output = ready.plan.output
    staged = await asyncio.to_thread(_staged_folder, output)
    if staged is None:
        return await run.write(staged)
    try:
        done = await run.write(staged)
    except BaseException:
        with contextlib.suppress(OSError):
            staged.rmdir()  # only when it holds nothing
        raise
    await asyncio.to_thread(os.rename, staged, output)
    return done


@dataclasses.dataclass(frozen=True, slots=True)
class _TreeRun:
    """One ``run_tree_export``: what it was asked."""

    provider: UnitProvider
    ready: ReadyTree
    options: ExportOptions
    disk: DiskReadOptions | None
    keep_partial: bool
    on_item_start: Callable[[int, TreeItem, LocalFileSink], ExportProgressCallback | None] | None
    on_item_done: Callable[[TreeItem, ExportResult], None] | None

    async def write(self, staged: Path | None) -> TreeExport:
        """Writes the plan's items, below ``staged`` (``<output>.part``) when given, then
        its folders' metadata."""
        plan = self.ready.plan
        namers = {folder: namer.copy() for folder, namer in plan.namers.items()}
        done = TreeExport([], list(plan.skipped), list(plan.renamed), list(plan.incomplete))
        # Where each file is written that its provider says other items are the same file as.
        links: dict[Hashable, Path] = {}
        warnings = ExportWarnings()
        for index, item in enumerate(plan.items):
            to = item.path if staged is None else staged / item.path.relative_to(plan.output)
            sink = LocalFileSink(to, _destination(self.ready, item, staged, self.keep_partial, _renaming(namers, item)))
            progress = self.on_item_start(index, item, sink) if self.on_item_start is not None else None
            key = self.provider.link_key(item.node)
            first = links.get(key) if key is not None else None
            if first is not None and await asyncio.to_thread(_hard_link, first, to):
                linked = ExportResult(bytes_written=0, logical_size=item.node.size or 0, holes=0, zeros=0)
                done.exported.append((item, linked))
                if self.on_item_done is not None:
                    self.on_item_done(item, linked)
                continue
            try:
                opened = await self.provider.open_for_export(item.node, self.disk)
            except NotRestorableError:
                done.skipped.append(SkippedItem(item.relative, _NO_CONTENT))
                continue
            options = self.options if progress is None else dataclasses.replace(self.options, progress=progress)
            result = await run_export(opened.unit.content, sink, options)
            written = item if sink.destination.name == to.name else _named(item, sink.destination.name)
            if written is not item:
                done.renamed.append(RenamedItem(item.relative, written.relative))
            done.exported.append((written, result))
            if key is not None:
                links.setdefault(key, sink.destination)
            if opened.fallback is not None:
                done.fallbacks.append(UnusedFallback(written.relative, opened.fallback))
            await restore_metadata(
                self.provider, item.node, sink.destination, self.options.metadata, written.relative, warnings
            )
            if opened.unit.incomplete is not None:
                done.incomplete.append(IncompleteItem(written.relative, opened.unit.incomplete))
            if self.on_item_done is not None:
                self.on_item_done(written, result)
        if self.provider.restores_metadata and self.options.metadata:
            await self._folders_metadata(staged, warnings)
        done.warnings.extend(warnings.warnings())
        return done

    async def _folders_metadata(self, staged: Path | None, warnings: ExportWarnings) -> None:
        """Each written folder's metadata, written where the folder was, the plan's
        folders taken in reverse: the plan lists each folder before the folders below it,
        so each comes after everything below it is written."""
        plan = self.ready.plan
        written = await asyncio.to_thread(
            lambda: [(folder, _folder_at(folder, plan, staged)) for folder in reversed(plan.folders)]
        )
        for folder, path in written:
            if path is not None:
                await restore_metadata(
                    self.provider, folder.node, path, self.options.metadata, folder.relative, warnings
                )
