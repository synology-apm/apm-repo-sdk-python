"""``find`` and ``du``: what a folder's subtree holds, through ``UnitProvider.walk``.

A folder that cannot be listed is reported (``UnreadableFolder``) and left out; the walk
goes on. The repository failing to serve a listing (``StorageBackendError``) ends it.
"""

from __future__ import annotations

import dataclasses
import enum
import re
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import override

from ..errors import ApmRepoError, NotRestorableError, StorageBackendError
from .base import Node, RandomAccessContent, TreeWalkOptions, Unavailable, UnitKind, VolumeFacts
from .unit_provider import UnitProvider


class EntryKind(enum.StrEnum):
    """What an entry is, as ``find --type`` tells them apart."""

    FILE = "file"
    """A leaf with content, such as a regular file, a mail or a disk image."""
    DIR = "dir"
    """A folder."""
    SYMLINK = "symlink"
    """A symbolic link (or Windows junction)."""
    OTHER = "other"
    """Anything else, such as a device, FIFO or socket, or a volume that cannot be read."""


def entry_kind(node: Node) -> EntryKind:
    """What ``node`` is (``EntryKind``)."""
    if not node.is_leaf:
        return EntryKind.DIR
    if node.kind is UnitKind.SYMLINK:
        return EntryKind.SYMLINK
    if node.kind is UnitKind.SPECIAL or isinstance(node.of, VolumeFacts):
        return EntryKind.OTHER
    return EntryKind.FILE


class Glob:
    """A name pattern, matched against a whole name, case as written: ``*`` any run of
    characters, ``?`` any one, ``[...]`` one of a set (``a-z`` a range; ``]`` first is
    itself), ``[!...]`` or ``[^...]`` one not in it, and ``\\`` makes the next character
    stand for itself. A ``[`` with no closing ``]`` stands for itself.

    Args:
        pattern: The pattern.

    Raises:
        ValueError: ``pattern`` ends in a lone ``\\``.
    """

    __slots__ = ("_regex", "pattern")

    def __init__(self, pattern: str) -> None:
        self.pattern = pattern
        self._regex = re.compile(_translate(pattern), re.DOTALL)

    def matches(self, name: str) -> bool:
        """Whether ``name`` matches the whole pattern."""
        return self._regex.fullmatch(name) is not None

    @override
    def __eq__(self, other: object) -> bool:
        return isinstance(other, Glob) and other.pattern == self.pattern

    @override
    def __hash__(self) -> int:
        return hash(self.pattern)

    @override
    def __repr__(self) -> str:
        return f"Glob({self.pattern!r})"


def _translate(pattern: str) -> str:
    """``pattern`` (``Glob``'s dialect) as a regular expression."""
    out: list[str] = []
    i, n = 0, len(pattern)
    while i < n:
        char = pattern[i]
        i += 1
        if char == "\\":
            if i == n:
                raise ValueError(f"{pattern!r} ends in a lone backslash")
            out.append(re.escape(pattern[i]))
            i += 1
        elif char == "*":
            out.append(".*")
        elif char == "?":
            out.append(".")
        elif char == "[" and (parsed := _set(pattern, i)) is not None:
            regex, i = parsed
            out.append(regex)
        else:
            out.append(re.escape(char))
    return "".join(out)


def _set(pattern: str, start: int) -> tuple[str, int] | None:
    """The set opened by the ``[`` before ``start`` as a regex class, and where the
    pattern goes on after its ``]``; ``None`` when no ``]`` closes it."""
    i, n = start, len(pattern)
    negate = i < n and pattern[i] in "!^"
    if negate:
        i += 1
    members: list[str] = []
    while i < n:
        if pattern[i] == "]" and members:
            body = "".join(members)
            return (f"[^{body}]" if negate else f"[{body}]"), i + 1
        low, i = _set_char(pattern, i)
        if i + 1 < n and pattern[i] == "-" and pattern[i + 1] != "]":
            high, i = _set_char(pattern, i + 1)
            members.append(f"{re.escape(low)}-{re.escape(high)}")
        else:
            members.append(re.escape(low))
    return None


def _set_char(pattern: str, i: int) -> tuple[str, int]:
    """The set member character at ``i`` (``\\`` taking the next one as itself), and
    where the pattern goes on after it."""
    if pattern[i] == "\\" and i + 1 < len(pattern):
        return pattern[i + 1], i + 2
    return pattern[i], i + 1


@dataclasses.dataclass(frozen=True, slots=True)
class FindQuery:
    """Which entries ``find`` hands out: those every condition given holds for.

    Attributes:
        name: The pattern the entry's ``name`` matches (``Glob``).
        kind: What the entry is (``EntryKind``).
        size: The inclusive bounds a regular file's (``EntryKind.FILE``) ``Node.size``
            falls in; anything else, or a file whose size is not known, does not match.
        max_depth: At most this many levels below the folder (1: its own entries).
    """

    name: Glob | None = None
    kind: EntryKind | None = None
    size: tuple[int, int] | None = None
    max_depth: int | None = None

    def matches(self, node: Node) -> bool:
        """Whether ``node`` is one to hand out."""
        if self.name is not None and not self.name.matches(node.name):
            return False
        if self.kind is not None and entry_kind(node) is not self.kind:
            return False
        if self.size is not None:
            low, high = self.size
            if entry_kind(node) is not EntryKind.FILE or node.size is None or not low <= node.size <= high:
                return False
        return True


@dataclasses.dataclass(frozen=True, slots=True)
class Found:
    """An entry ``find`` found.

    Attributes:
        path: Its names from the folder searched, joined by ``/``.
        node: The entry.
    """

    path: str
    node: Node


@dataclasses.dataclass(frozen=True, slots=True)
class UnreadableFolder:
    """A folder ``find`` or ``du`` could not list, and so left out.

    Attributes:
        path: Its names from the folder searched, joined by ``/`` (``""``: that folder).
        node: The folder.
        error: Why it could not be listed.
    """

    path: str
    node: Node
    error: ApmRepoError


async def find(
    provider: UnitProvider, folder: Node, query: FindQuery | None = None
) -> AsyncGenerator[Found | UnreadableFolder, None]:
    """Every entry below ``folder`` that ``query`` matches (every entry by default), a
    folder's entries before those of its subfolders, and each folder that could not be
    listed (``UnreadableFolder``), ``folder`` itself included, where it would have been.

    Raises:
        StorageBackendError: The repository failed to serve a listing.
        ApmRepoError: The walk could not go on.
    """
    query = query or FindQuery()
    paths = {folder.ref: ""}
    async with aclosing(provider.walk(folder, TreeWalkOptions(max_depth=query.max_depth))) as batches:
        async for batch in batches:
            base = paths.pop(batch.dir.ref)
            if batch.failed is not None:
                yield _unreadable(base, batch.dir, batch.failed)
                continue
            for entry in batch.entries:
                path = f"{base}/{entry.name}" if base else entry.name
                if not entry.is_leaf:
                    paths[entry.ref] = path
                if query.matches(entry):
                    yield Found(path, entry)


def _unreadable(path: str, folder: Node, error: ApmRepoError) -> UnreadableFolder:
    """``folder`` reported as not listed, unless the repository failed to serve it."""
    if isinstance(error, StorageBackendError):
        raise error
    return UnreadableFolder(path, folder, error)


@dataclasses.dataclass(frozen=True, slots=True)
class DiskUsage:
    """What a folder's subtree holds (``du``).

    Attributes:
        bytes: The sizes of its regular files (``EntryKind.FILE``), summed (one of
            unknown size counts none).
        allocated: The bytes those files' contents hold data in: what the walk's stat
            says the file system holds for each (``Node.allocated``), else their data
            ranges (``RandomAccessContent.data_ranges``), a whole file's size where its
            content does not say, none for a file that cannot be read.
        files: Its regular files; links and special files are not counted.
        dirs: Its folders, the folder itself left out, those that could not be listed
            included.
        unreadable: The folders that could not be listed, and so are left out.
    """

    bytes: int = 0
    allocated: int = 0
    files: int = 0
    dirs: int = 0
    unreadable: tuple[UnreadableFolder, ...] = ()


async def du(provider: UnitProvider, folder: Node) -> DiskUsage:
    """What ``folder``'s subtree holds. A file the walk says nothing of the allocation of
    is opened (``UnitProvider.unit``) to learn where its data is.

    Raises:
        StorageBackendError: The repository failed to serve a listing.
        ApmRepoError: The walk could not go on, or a file's content could not be read.
    """
    total = allocated = files = dirs = 0
    unreadable: list[UnreadableFolder] = []
    paths = {folder.ref: ""}
    async with aclosing(provider.walk(folder)) as batches:
        async for batch in batches:
            base = paths.pop(batch.dir.ref)
            if batch.failed is not None:
                unreadable.append(_unreadable(base, batch.dir, batch.failed))
                continue
            for entry in batch.entries:
                match entry_kind(entry):
                    case EntryKind.DIR:
                        dirs += 1
                        paths[entry.ref] = f"{base}/{entry.name}" if base else entry.name
                    case EntryKind.FILE:
                        files += 1
                        total += entry.size or 0
                        allocated += await _allocated(provider, entry)
                    case _:
                        pass
    return DiskUsage(total, allocated, files, dirs, tuple(unreadable))


async def _allocated(provider: UnitProvider, leaf: Node) -> int:
    """The bytes ``leaf``'s content holds data in."""
    if leaf.allocated is not None:
        return leaf.allocated
    if isinstance(leaf.access, Unavailable) or not leaf.size:
        return 0
    try:
        unit = await provider.unit(leaf)
    except NotRestorableError:
        return 0
    content = unit.content
    if isinstance(content, RandomAccessContent) and content.size is not None:
        return sum(length for _, length in await content.data_ranges(0, content.size))
    return leaf.size
