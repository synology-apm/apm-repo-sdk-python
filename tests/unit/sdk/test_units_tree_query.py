"""``units/tree_query.py``: ``find`` hands out the entries below a folder that a
``FindQuery`` matches, with their paths, and ``du`` sums up what a folder's subtree holds."""

from __future__ import annotations

from collections.abc import AsyncIterator, Buffer, Sequence
from typing import Self

import pytest

from support.content_fakes import TreeProvider
from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk.dedup.export_scheduler import ExportContext
from synology_apm_repo.sdk.dedup.export_sink import ExportWriter
from synology_apm_repo.sdk.dedup.extent import ExportResult, Spans
from synology_apm_repo.sdk.errors import DataCorruptError, StorageBackendError
from synology_apm_repo.sdk.units.base import (
    READABLE,
    Access,
    ContentSource,
    Lack,
    Node,
    Page,
    RandomAccessContent,
    Unavailable,
    UnitKind,
)
from synology_apm_repo.sdk.units.tree_query import (
    DiskUsage,
    EntryKind,
    FindQuery,
    Found,
    Glob,
    UnreadableFolder,
    du,
    find,
)


def _dir(*segments: str) -> Node:
    return Node(ref=browse_ref("repo", *segments), name=segments[-1] if segments else "root", is_leaf=False)


def _leaf(
    *segments: str,
    size: int | None = 10,
    kind: UnitKind = UnitKind.FILE,
    access: Access = READABLE,
    allocated: int | None = None,
) -> Node:
    return Node(
        ref=browse_ref("repo", *segments),
        name=segments[-1],
        is_leaf=True,
        kind=kind,
        size=size,
        access=access,
        allocated=allocated,
    )


@faithful_to(ContentSource)
class _Plain:
    """Content that does not say where its data is; never read or exported."""

    def __init__(self, size: int) -> None:
        self.size = size

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("not read")

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        raise AssertionError("not read")

    def stream(self, block: int = 0) -> AsyncIterator[tuple[int, bytes]]:
        raise AssertionError("not read")

    def views(self, block: int = 0) -> AsyncIterator[tuple[int, memoryview]]:
        raise AssertionError("not read")

    def once(self) -> Self:
        return self

    async def export_range(self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        raise AssertionError("not exported")

    async def planned_bytes(self, start: int, end: int, /) -> int:
        raise AssertionError("not exported")


@faithful_to(RandomAccessContent)
class _Sparse(RandomAccessContent):
    """Content whose data is only in ``ranges``; never read or exported."""

    def __init__(self, size: int, ranges: list[tuple[int, int]]) -> None:
        self._size = size
        self._ranges = ranges

    @property
    def size(self) -> int:
        return self._size

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        raise AssertionError("not read")

    def once(self) -> Self:
        return self

    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        return self._ranges

    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        raise AssertionError("not read")

    async def export_range(
        self, writer: ExportWriter, start: int, end: int, ctx: ExportContext, /, *, within: Spans | None = None
    ) -> ExportResult:
        raise AssertionError("not exported")


def _provider(cls: type[TreeProvider] = TreeProvider) -> TreeProvider:
    """``root/{a.txt, b.log, link, docs/{c.txt, deep/{d.txt}}, empty/}``."""
    return cls(
        _dir(),
        {
            _dir().ref: [
                _leaf("a.txt", size=100),
                _leaf("b.log", size=5000),
                _leaf("link", size=None, kind=UnitKind.SYMLINK, access=Unavailable(Lack.NO_CONTENT)),
                _dir("docs"),
                _dir("empty"),
            ],
            _dir("docs").ref: [_leaf("docs", "c.txt", size=10), _dir("docs", "deep")],
            _dir("docs", "deep").ref: [_leaf("docs", "deep", "d.txt", size=4096)],
        },
        {
            browse_ref("repo", "a.txt"): _Plain(100),
            browse_ref("repo", "b.log"): _Sparse(5000, [(0, 1000), (4000, 96)]),
            browse_ref("repo", "docs", "c.txt"): _Plain(10),
            browse_ref("repo", "docs", "deep", "d.txt"): _Sparse(4096, []),
        },
    )


async def _found(query: FindQuery | None = None) -> list[str]:
    provider = _provider()
    return [found.path async for found in find(provider, provider.root(), query) if isinstance(found, Found)]


async def test_find_hands_out_every_entry_with_its_path_by_default() -> None:
    assert await _found() == [
        "a.txt",
        "b.log",
        "link",
        "docs",
        "empty",
        "docs/c.txt",
        "docs/deep",
        "docs/deep/d.txt",
    ]


@pytest.mark.parametrize(
    ("query", "paths"),
    [
        (FindQuery(name=Glob("*.txt")), ["a.txt", "docs/c.txt", "docs/deep/d.txt"]),
        (FindQuery(name=Glob("*.TXT")), []),
        (FindQuery(name=Glob("[ab].*")), ["a.txt", "b.log"]),
        (FindQuery(name=Glob("[!ab]*.txt")), ["docs/c.txt", "docs/deep/d.txt"]),
        (FindQuery(kind=EntryKind.SYMLINK), ["link"]),
        (FindQuery(kind=EntryKind.DIR), ["docs", "empty", "docs/deep"]),
        (FindQuery(kind=EntryKind.FILE, max_depth=1), ["a.txt", "b.log"]),
        (FindQuery(size=(100, 4096)), ["a.txt", "docs/deep/d.txt"]),
        (FindQuery(size=(0, 1 << 40)), ["a.txt", "b.log", "docs/c.txt", "docs/deep/d.txt"]),
        (FindQuery(max_depth=1), ["a.txt", "b.log", "link", "docs", "empty"]),
        (FindQuery(name=Glob("*.txt"), max_depth=2), ["a.txt", "docs/c.txt"]),
    ],
)
async def test_find_hands_out_only_what_every_condition_holds_for(query: FindQuery, paths: list[str]) -> None:
    assert await _found(query) == paths


async def test_find_hands_out_the_entry_itself() -> None:
    provider = _provider()

    (found,) = [found async for found in find(provider, provider.root(), FindQuery(name=Glob("d.txt")))]

    assert found == Found("docs/deep/d.txt", _leaf("docs", "deep", "d.txt", size=4096))


def _failing(name: str, error: Exception) -> type[TreeProvider]:
    class _Failing(TreeProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node.name == name:
                raise error
            return await super().children(node, offset, limit)

    return _Failing


async def test_find_reports_a_folder_that_cannot_be_listed_and_goes_on() -> None:
    damage = DataCorruptError("docs is damaged")
    damaged = _provider(_failing("docs", damage))

    found = [found async for found in find(damaged, damaged.root())]

    assert [f.path for f in found if isinstance(f, Found)] == ["a.txt", "b.log", "link", "docs", "empty"]
    assert [f for f in found if isinstance(f, UnreadableFolder)] == [UnreadableFolder("docs", _dir("docs"), damage)]


async def test_find_reports_the_folder_searched_when_it_cannot_be_listed() -> None:
    damage = DataCorruptError("the root is damaged")
    damaged = _provider(_failing("root", damage))

    assert [f async for f in find(damaged, damaged.root())] == [UnreadableFolder("", _dir(), damage)]


async def test_find_raises_a_store_error_listing_a_folder() -> None:
    offline = _provider(_failing("docs", StorageBackendError("the store is offline")))

    with pytest.raises(StorageBackendError, match="offline"):
        [found async for found in find(offline, offline.root())]


@pytest.mark.parametrize(
    ("pattern", "name", "matches"),
    [
        ("*.txt", "a.txt", True),
        ("?.txt", "ab.txt", False),
        ("[a-c]x", "bx", True),
        ("[!a-c]x", "bx", False),
        ("[^a-c]x", "dx", True),
        ("[]]", "]", True),
        ("\\*", "*", True),
        ("\\*", "a", False),
        ("[\\]]x", "]x", True),
        ("a[b", "a[b", True),
        ("A*", "a", False),
    ],
)
def test_a_glob_matches_the_whole_name_as_its_dialect_says(pattern: str, name: str, matches: bool) -> None:
    assert Glob(pattern).matches(name) is matches


def test_a_glob_ending_in_a_lone_backslash_is_refused() -> None:
    with pytest.raises(ValueError, match="lone backslash"):
        Glob("a\\")


async def test_du_sums_sizes_data_files_and_folders_below_the_folder() -> None:
    provider = _provider()

    usage = await du(provider, provider.root())

    # b.log holds data in 1096 of its 5000 bytes, d.txt in none; a.txt and c.txt do not
    # say, so count whole; the link is no regular file.
    assert usage == DiskUsage(bytes=100 + 5000 + 10 + 4096, allocated=100 + 1096 + 10, files=4, dirs=3)


async def test_du_takes_what_the_listing_says_is_allocated_without_opening_the_file() -> None:
    provider = TreeProvider(_dir(), {_dir().ref: [_leaf("a.txt", size=100, allocated=4096)]}, {})

    assert await du(provider, provider.root()) == DiskUsage(bytes=100, allocated=4096, files=1)


async def test_du_reports_a_folder_that_cannot_be_listed_and_goes_on() -> None:
    damage = DataCorruptError("docs is damaged")
    damaged = _provider(_failing("docs", damage))

    usage = await du(damaged, damaged.root())

    assert usage == DiskUsage(
        bytes=100 + 5000,
        allocated=100 + 1096,
        files=2,
        dirs=2,
        unreadable=(UnreadableFolder("docs", _dir("docs"), damage),),
    )


async def test_du_raises_a_store_error_listing_a_folder() -> None:
    offline = _provider(_failing("docs", StorageBackendError("the store is offline")))

    with pytest.raises(StorageBackendError, match="offline"):
        await du(offline, offline.root())


async def test_du_of_an_empty_folder_is_nothing() -> None:
    provider = _provider()

    assert await du(provider, _dir("empty")) == DiskUsage()
