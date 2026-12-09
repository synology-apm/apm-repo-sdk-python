"""Unit tests for ``synology_apm_repo.cli.commands.cat``.

The negative ``--offset``/``--length`` tests need no fake repository: Typer
rejects the value before one is opened. Every other test fakes
``opened_repo``/``resolve_restorable`` around a hand-built ``ContentSource``
exported through the real engine into ``cat``'s stdout sink.
"""

from __future__ import annotations

import contextlib
import io
from collections.abc import AsyncIterator, Buffer
from typing import Self, override

import pytest

import synology_apm_repo.cli.commands.cat as cat_module
from support.cli import invoke
from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk import BackupView, BrowseView, ObjectIndexView
from synology_apm_repo.sdk.export import (
    ExportContext,
    ExportOptions,
    ExportResult,
    ExportWriter,
    Holes,
    run_export,
)
from synology_apm_repo.sdk.units.base import ContentSource, RestorableUnit, UnitKind
from synology_apm_repo.sdk.units.node_ref import NodeRef


@pytest.mark.parametrize("option", ["--offset", "--length"])
def test_negative_offset_or_length_is_rejected_before_opening_a_repo(option: str) -> None:
    result = invoke(["cat", option, "-1", "/some/path#item"], exit_code=2)
    assert result.stdout == ""
    assert f"Invalid value for '{option}': -1 is not in the range x>=0." in result.stderr


def _serve_unit(
    monkeypatch: pytest.MonkeyPatch, unit: RestorableUnit, *, received_kwargs: dict[str, object] | None = None
) -> None:
    """Make ``cat`` resolve every ref to ``unit`` without opening a repository;
    ``received_kwargs`` collects ``resolve_restorable``'s keyword arguments, and its
    ``NodeRef`` as ``node_ref``."""

    @contextlib.asynccontextmanager
    async def fake_opened_repo(*args: object, **kwargs: object) -> AsyncIterator[object]:
        yield object()

    async def fake_resolve_restorable(*args: object, **kwargs: object) -> RestorableUnit:
        if received_kwargs is not None:
            received_kwargs.update(kwargs, node_ref=args[1])
        return unit

    monkeypatch.setattr(cat_module, "opened_repo", fake_opened_repo)
    monkeypatch.setattr(cat_module, "resolve_restorable", fake_resolve_restorable)


@faithful_to(ContentSource)
class _RecordingContent:
    """A ``ContentSource`` over ``data`` whose ``export_range()`` records each
    ``(start, end)`` it was asked for and writes the range 4096 bytes at a
    time, leaving ``hole`` (a ``(start, end)`` of the content) unwritten;
    ``read()``/``read_into()``/``views()``/``stream()`` raise, so ``cat``
    passes only through the export engine."""

    def __init__(self, data: bytes, *, hole: tuple[int, int] = (0, 0)) -> None:
        self._data = data
        self._hole = hole
        self.size = len(data)
        self.exports: list[tuple[int, int]] = []
        self.holes: list[Holes] = []

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        raise AssertionError("cat must go through the export engine")

    def once(self) -> Self:
        return self

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("cat must not bulk-read()")

    def views(self, block: int = 4) -> AsyncIterator[tuple[int, memoryview]]:
        raise AssertionError("cat must go through the export engine")

    def stream(self, block: int = 4) -> AsyncIterator[tuple[int, bytes]]:
        raise AssertionError("cat must not stream() copies")

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        self.exports.append((start, end))
        self.holes.append(ctx.options.holes)
        written = 0
        for pos in range(start, end, 4096):
            stop = min(pos + 4096, end)
            if self._hole[0] <= pos < self._hole[1]:
                continue
            await sink.write_at(pos - start, self._data[pos:stop])
            written += stop - pos
        return ExportResult(bytes_written=written, logical_size=end - start, holes=end - start - written, zeros=0)


def _serve_content(monkeypatch: pytest.MonkeyPatch, content: _RecordingContent) -> None:
    unit = RestorableUnit(
        ref=browse_ref("/some/path", "item"),
        name="item",
        is_leaf=True,
        kind=UnitKind.FILE,
        size=content.size,
        content=content,
    )
    _serve_unit(monkeypatch, unit)


_DATA = bytes(range(256)) * 40  # 10240 bytes: two full 4096-byte blocks and part of a third


def test_cat_on_a_genuinely_empty_file_writes_empty_output_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingContent(b"")
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "--length", "64", "/some/path#item"])
    assert result.stdout_bytes == b""
    assert content.exports == []


def test_cat_with_no_offset_or_length_exports_the_whole_content_with_holes_as_zeros(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    content = _RecordingContent(_DATA, hole=(4096, 8192))
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "/some/path#item"])
    assert result.stdout_bytes == _DATA[:4096] + bytes(4096) + _DATA[8192:]
    assert content.exports == [(0, len(_DATA))]
    assert content.holes == [Holes.ZERO]


def test_cat_with_a_small_explicit_offset_and_length_writes_the_requested_range(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    content = _RecordingContent(b"hello world")
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "--offset", "3", "--length", "5", "/some/path#item"])
    assert result.stdout_bytes == b"lo wo"
    assert content.exports == [(0, 8)]


def test_cat_exports_from_the_offset_rounded_down_to_4096_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingContent(_DATA)
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "--offset", "5000", "--length", "4000", "/some/path#item"])
    assert result.stdout_bytes == _DATA[5000:9000]
    assert content.exports == [(4096, 9000)]


def test_cat_with_offset_but_no_length_writes_to_the_end(monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingContent(_DATA)
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "--offset", "8200", "/some/path#item"])
    assert result.stdout_bytes == _DATA[8200:]
    assert content.exports == [(8192, len(_DATA))]


def test_cat_with_a_length_past_the_end_stops_at_the_end(monkeypatch: pytest.MonkeyPatch) -> None:
    content = _RecordingContent(b"hello world")
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "--length", str(1 << 40), "/some/path#item"])
    assert result.stdout_bytes == b"hello world"
    assert content.exports == [(0, 11)]


@pytest.mark.parametrize("offset", [11, 4096, 1 << 40])
def test_cat_with_an_offset_at_or_past_the_end_writes_nothing(monkeypatch: pytest.MonkeyPatch, offset: int) -> None:
    content = _RecordingContent(b"hello world")
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "--offset", str(offset), "/some/path#item"])
    assert result.stdout_bytes == b""
    assert content.exports == []


def test_cat_spanning_several_segments_writes_them_in_order(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cat_module, "_SEGMENT_SIZE", 4096)
    content = _RecordingContent(_DATA)
    _serve_content(monkeypatch, content)

    result = invoke(["cat", "--offset", "100", "/some/path#item"])
    assert result.stdout_bytes == _DATA[100:]
    assert content.exports == [(0, 4096), (4096, 8192), (8192, len(_DATA))]


class _KeepingOut(io.BytesIO):
    """A binary stream that keeps every object handed to ``write``, as a stream
    that queues its writes would."""

    def __init__(self) -> None:
        super().__init__()
        self.handed: list[Buffer] = []

    @override
    def write(self, data: Buffer, /) -> int:
        self.handed.append(data)
        return super().write(data)


def _released(view: memoryview) -> bool:
    try:
        view.nbytes  # noqa: B018 -- touching a released view raises
    except ValueError:
        return True
    return False


async def test_cat_s_sink_leaves_no_view_of_a_segment_with_the_stream() -> None:
    # A view left alive keeps the segment's shared memory from closing.
    out = _KeepingOut()
    sink = cat_module.StdoutSink(out, skip=100, segment_size=4096)
    await run_export(_RecordingContent(_DATA), sink, ExportOptions(holes=Holes.ZERO))

    assert out.getvalue() == _DATA[100:]
    views = [data for data in out.handed if isinstance(data, memoryview)]
    assert len(views) == len(out.handed) == 3
    assert all(_released(view) for view in views)


@pytest.mark.parametrize(
    ("args", "view"),
    [
        ([], BrowseView()),
        (["--no-browse"], BackupView()),
        (["--object-db-id", "obj-42"], ObjectIndexView("obj-42")),
    ],
    ids=["default", "no-browse", "object-db-id"],
)
def test_the_view_options_set_the_refs_view(monkeypatch: pytest.MonkeyPatch, args: list[str], view: object) -> None:
    unit = RestorableUnit(
        ref=browse_ref("/some/path", "item"),
        name="item",
        is_leaf=True,
        kind=UnitKind.FILE,
        size=0,
        content=_RecordingContent(b""),
    )
    received: dict[str, object] = {}

    _serve_unit(monkeypatch, unit, received_kwargs=received)

    invoke(["cat", *args, "--length", "0", "/some/path#item"])
    node_ref = received["node_ref"]
    assert isinstance(node_ref, NodeRef) and node_ref.view == view


def test_no_browse_with_an_object_db_id_is_a_usage_error() -> None:
    result = invoke(["cat", "--no-browse", "--object-db-id", "obj-42", "/some/path#item"], exit_code=2)
    # The usage box wraps the sentence; both its ends show.
    assert "the argument '--no-browse' cannot be used with" in result.output
    assert "<OBJECT_DB_ID>'" in result.output
