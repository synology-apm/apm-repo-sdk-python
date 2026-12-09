"""Fakes of the repository side the hypervisor restore scripts share (apm_restore_common): a node tree, its
contents (read, or exported sparse), a version's views reading its disk images, a Repository and a Session over
them, and a RestorePlan of given disk sizes."""

from __future__ import annotations

import dataclasses
import sys
from collections.abc import AsyncIterator
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest

from support.content_fakes import ReadsThroughRead
from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk import (
    ApmRepoError,
    DiskReadOptions,
    Frame,
    GuestInfo,
    GuestOs,
    Located,
    Node,
    NodeRef,
    OpenedItem,
    Page,
    RestorableUnit,
    RootFrame,
    UnitKind,
    Unused,
    VersionFrame,
    VersionViews,
)
from synology_apm_repo.sdk.api import Repository, Session
from synology_apm_repo.sdk.export import ExportContext, ExportResult
from synology_apm_repo.sdk.units.base import ContentSource
from synology_apm_repo.sdk.units.unit_provider import UnitProvider

MIB = 1 << 20
GIB = 1 << 30


def node(name: str, *, leaf: bool, kind: UnitKind | None = None, size: int | None = None) -> Node:
    return Node(ref=browse_ref("repo", name), name=name, is_leaf=leaf, kind=kind, size=size)


@faithful_to(ContentSource)
class FakeContent(ReadsThroughRead):
    """A ``ContentSource`` over bytes that records its reads."""

    def __init__(self, data: bytes, size: int | None = None) -> None:
        self._data = data
        self.size = size if size is not None else len(data)
        self.reads: list[tuple[int, int]] = []

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        n = length if length is not None else self.size - offset
        self.reads.append((offset, n))
        return self._data[offset : offset + n].ljust(n, b"\0")

    async def stream(self, block: int = MIB) -> AsyncIterator[tuple[int, bytes]]:
        return
        yield  # unreachable: makes this an (empty) async generator

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: Any, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        raise NotImplementedError


@faithful_to(ContentSource)
class ExtentContent(ReadsThroughRead):
    """A ``ContentSource`` of ``size`` bytes, zero but for ``extents`` (offset -> bytes), whose export writes only
    the extents, as an export with ``Holes.LEAVE`` leaves holes unwritten; it fails instead at ``fail_at``, if given."""

    def __init__(self, size: int, extents: dict[int, bytes], *, fail_at: int | None = None) -> None:
        self.size = size
        self._extents = extents
        self._fail_at = fail_at

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("not used in this test")

    def stream(self, block: int = 0) -> Any:
        raise AssertionError("not used in this test")

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, writer: Any, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        if self._fail_at is not None and start <= self._fail_at < end:
            raise RuntimeError(f"synthetic failure at {self._fail_at}")
        for offset, data in self._extents.items():
            lo, hi = max(offset, start), min(offset + len(data), end)
            if lo < hi:
                await writer.write_at(lo - start, data[lo - offset : hi - offset])
        return ExportResult(bytes_written=end - start, logical_size=end - start, holes=0, zeros=0)


@faithful_to(UnitProvider)
class FakeProvider(UnitProvider):
    """A tree of ``children`` by folder name; ``open_for_export`` records each call's options in ``reads`` and,
    with ``fallback`` set, opens a disk image whole and says so."""

    def __init__(self, children: dict[str, list[Node]], *, content: ContentSource | None = None) -> None:
        self._children = children
        self._content = content
        self.fallback: ApmRepoError | None = None
        self.reads: list[tuple[str, DiskReadOptions | None]] = []

    async def open_for_export(self, node: Node, disk: DiskReadOptions | None = None) -> OpenedItem:
        self.reads.append((node.name, disk))
        unused = Unused.KEEP if self.fallback is not None else (disk or DiskReadOptions()).unused
        return OpenedItem(await self.unit(node), unused, self.fallback)

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        return Page(self._children.get(node.name, []))

    def root(self) -> Node:
        raise AssertionError("not used")

    async def _open(self, node: Node) -> RestorableUnit:
        return RestorableUnit(
            ref=node.ref,
            name=node.name,
            is_leaf=True,
            kind=node.kind,
            size=node.size,
            content=self._content if self._content is not None else FakeContent(b"", node.size),
        )


def vm_tree() -> tuple[FakeProvider, Node]:
    root = node("Devices", leaf=False)
    device = node("host-1", leaf=False)
    tree = {
        "Devices": [device],
        "host-1": [
            node("disk.img", leaf=True, kind=UnitKind.DISK_IMAGE, size=30 * GIB),
            node("notes.txt", leaf=True, kind=UnitKind.FILE, size=10),
        ],
    }
    return FakeProvider(tree), root


@faithful_to(VersionViews)
class FakeViews:
    """The ``VersionViews`` calls the examples make: every node is read by ``provider``; ``guest()`` returns ``guest``,
    or raises it when it is an exception; ``guest_calls`` counts the calls."""

    def __init__(self, provider: Any, *, guest: GuestInfo | Exception | None = None) -> None:
        self.provider = provider
        self._guest = guest
        self.guest_calls = 0

    def provider_for(self, ref: NodeRef) -> Any:
        return self.provider

    async def guest(self) -> GuestInfo | None:
        self.guest_calls += 1
        if isinstance(self._guest, Exception):
            raise self._guest
        return self._guest


def located(
    provider: Any, start: Node, *, fallback: ApmRepoError | None = None, guest: GuestInfo | Exception | None = None
) -> Located:
    """``start`` located in a version whose views read every node with ``provider`` (``FakeViews``); with
    ``fallback``, ``provider`` opens each disk image whole and says so."""
    if fallback is not None:
        provider.fallback = fallback
    return Located(cast(Any, FakeViews(provider, guest=guest)), start)


@faithful_to(Repository)
class FakeRepo:
    """The ``Repository`` calls the example makes; its version's disks hold ``guest``."""

    def __init__(
        self,
        provider: Any = None,
        node: Node | None = None,
        level: str = "node",
        guest: GuestInfo | Exception | None = None,
    ) -> None:
        self.provider, self.node, self.level, self.guest = provider, node, level, guest
        self.is_encrypted = False
        self.keys: list[str] = []
        self.key_ok = True
        self.located: list[NodeRef] = []
        self.views_made: list[FakeViews] = []

    async def locate(self, ref: NodeRef) -> Frame:
        self.located.append(ref)
        if self.level == "node":
            assert self.node is not None
            found = located(self.provider, self.node, guest=self.guest)
            self.views_made.append(cast(FakeViews, found.views))
            nothing = cast(Any, None)
            return VersionFrame(nothing, nothing, nothing, found.views, found)
        return RootFrame()

    async def set_key(self, key_string: str) -> SimpleNamespace:
        self.keys.append(key_string)
        return SimpleNamespace(verification=SimpleNamespace(ok=self.key_ok))


@faithful_to(Session)
class FakeSession:
    def __init__(self, repos: list[Any]) -> None:
        self.repos = repos
        self.calls: list[tuple[Any, ...]] = []

    async def open(
        self,
        source: Any,
        key: str | None = None,
        *,
        root: str = "",
        progress: object = None,
        trace: object = None,
    ) -> list[Any]:
        if isinstance(source, str):
            self.calls.append(("open", source))
        else:
            self.calls.append(("open_store", source, root))
        return self.repos


class SessionContext:
    """What ``Session()`` returns: an async context manager yielding the fake session."""

    def __init__(self, session: FakeSession) -> None:
        self._session = session

    async def __aenter__(self) -> FakeSession:
        return self._session

    async def __aexit__(self, *exc: object) -> None:
        return None


def patch_session(ex: ModuleType, monkeypatch: pytest.MonkeyPatch, repo: FakeRepo) -> FakeSession:
    session = FakeSession([repo])
    monkeypatch.setattr(ex, "Session", lambda: SessionContext(session))
    return session


def make_plan(ex: ModuleType, *sizes: int, firmware: str = "uefi", os: GuestOs | None = None) -> Any:
    """A ``RestorePlan`` of ``ex`` (apm_restore_common or a script importing it) with disks of ``sizes``, its
    disks holding ``os``."""
    common = sys.modules[ex.RestorePlan.__module__]
    disks = [
        common.SourceDisk(f"disk-{i}", node(f"disk-{i}", leaf=True, size=size), size, FakeProvider({}))
        for i, size in enumerate(sizes)
    ]
    return ex.RestorePlan(disks, firmware, os)


def source_disk(
    ex: ModuleType,
    label: str,
    content: Any,
    *,
    size: int | None = None,
    holes: Any = None,
    unused: Any = None,
) -> Any:
    """A ``SourceDisk`` of ``ex`` whose provider opens it as ``content``, written as ``holes`` and read as ``unused``
    say (the defaults when not given), its size ``size`` (default: the content's)."""
    common = sys.modules[ex.SourceDisk.__module__]
    size = size if size is not None else content.size
    assert size is not None
    image = node(label, leaf=True, kind=UnitKind.DISK_IMAGE, size=size)
    disk = common.SourceDisk(label, image, size, FakeProvider({}, content=cast(ContentSource, content)))
    changes = {k: v for k, v in (("holes", holes), ("unused", unused)) if v is not None}
    return dataclasses.replace(disk, **changes)
