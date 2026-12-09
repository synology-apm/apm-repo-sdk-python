"""Unit tests for ``synology_apm_repo.browser.runtime.preview``, a leaf's
inline preview loading, driven by a fake provider."""

from __future__ import annotations

import asyncio
from typing import Self

import pytest

from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.browser.content_preview import render_html_preview
from synology_apm_repo.browser.core.unit.select import PreviewPlan
from synology_apm_repo.browser.runtime.preview import PreviewError, PreviewText, load_preview
from synology_apm_repo.sdk.errors import DataMissingError
from synology_apm_repo.sdk.export import ExportContext, ExportResult, ExportWriter
from synology_apm_repo.sdk.units.base import ContentSource, Node, Page, RestorableUnit, UnitKind
from synology_apm_repo.sdk.units.unit_provider import UnitProvider

_HTML = b"<html><body><p>hello</p></body></html>"


@faithful_to(ContentSource)
class _Content:
    """A content source with canned bytes; ``read`` records every call."""

    def __init__(self, data: bytes | BaseException, *, size: int | None = None) -> None:
        self._data = data
        self.size = size
        self.reads: list[tuple[int, int | None]] = []

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        self.reads.append((offset, length))
        if isinstance(self._data, BaseException):
            raise self._data
        return self._data

    def stream(self, block: int = 0) -> object:
        raise AssertionError("not used in this test")

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        raise AssertionError("not used in this test")

    def once(self) -> Self:
        return self


@faithful_to(UnitProvider)
class _Provider(UnitProvider):
    def __init__(self, content: _Content | None = None, *, unit_error: BaseException | None = None) -> None:
        self._content = content
        self._unit_error = unit_error

    def root(self) -> Node:
        raise AssertionError("not used")

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        raise AssertionError("not used")

    async def _open(self, node: Node) -> RestorableUnit:
        if self._unit_error is not None:
            raise self._unit_error
        return RestorableUnit(ref=node.ref, name=node.name, is_leaf=True, content=self._content)  # type: ignore[arg-type]


def _leaf(kind: UnitKind | None = None) -> Node:
    return Node(ref=browse_ref("repo", "f"), name="f", is_leaf=True, kind=kind)


_HTML_PLAN = PreviewPlan(render_html_preview)


async def test_a_renderable_leaf_yields_its_text_read_from_the_start() -> None:
    content = _Content(_HTML)

    result = await load_preview(_Provider(content), _leaf(), _HTML_PLAN, read_limit=100)

    assert isinstance(result, PreviewText)
    assert "hello" in result.text
    assert content.reads == [(0, 100)]


async def test_content_the_renderer_has_nothing_for_yields_none() -> None:
    result = await load_preview(_Provider(_Content(b"\x00\x01binary")), _leaf(), _HTML_PLAN, read_limit=100)

    assert result is None


@pytest.mark.parametrize(
    ("size", "expected_reads"),
    [
        # A zero-length read first builds the lazy content, then the tail is read.
        pytest.param(1000, [(0, 0), (900, 100)], id="over_the_limit_is_read_from_its_tail"),
        pytest.param(50, [(0, 0), (0, 100)], id="within_the_limit_is_read_from_the_start"),
    ],
)
async def test_a_from_end_plan_reads_the_tail(size: int, expected_reads: list[tuple[int, int]]) -> None:
    content = _Content(_HTML, size=size)
    plan = PreviewPlan(render_html_preview, from_end=True)

    await load_preview(_Provider(content), _leaf(UnitKind.TEAMS_CHAT_MESSAGE), plan, read_limit=100)

    assert content.reads == expected_reads


async def test_an_sdk_error_is_shown_by_its_message_alone() -> None:
    provider = _Provider(_Content(DataMissingError("the data at offset 0 is not on the volume", ref="/a/f")))

    result = await load_preview(provider, _leaf(), _HTML_PLAN, read_limit=100)

    assert result == PreviewError("the data at offset 0 is not on the volume")


@pytest.mark.parametrize("where", ["unit", "read"])
async def test_any_other_failure_is_an_error_result(where: str) -> None:
    boom = ValueError("parser exploded")
    provider = _Provider(unit_error=boom) if where == "unit" else _Provider(_Content(boom))

    result = await load_preview(provider, _leaf(), _HTML_PLAN, read_limit=100)

    assert result == PreviewError("parser exploded")


async def test_cancellation_propagates() -> None:
    provider = _Provider(_Content(asyncio.CancelledError()))

    with pytest.raises(asyncio.CancelledError):
        await load_preview(provider, _leaf(), _HTML_PLAN, read_limit=100)
