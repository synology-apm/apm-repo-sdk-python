"""``synology-apm-repo-cli du``: what the folder REF names holds below it, in one line or
under ``--json`` as its four counts."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

from support.cli import invoke
from support.content_fakes import TreeProvider
from support.refs import browse_ref
from synology_apm_repo.sdk.api import RawFrame
from synology_apm_repo.sdk.errors import DataCorruptError
from synology_apm_repo.sdk.units.base import Lack, Node, Page, Unavailable, UnitKind
from unit.cli.listing_fakes import patch_walked_frame


def _frame(at_leaf: bool = False) -> RawFrame:
    """A frame on folder ``ver``: ``ver/{d/{}, link}``, nothing of it readable, or on
    ``link``."""
    version = Node(ref=browse_ref("repo", "ver"), name="ver", is_leaf=False)
    folder = Node(ref=browse_ref("repo", "ver", "d"), name="d", is_leaf=False)
    link = Node(
        ref=browse_ref("repo", "ver", "link"),
        name="link",
        is_leaf=True,
        kind=UnitKind.SYMLINK,
        size=2048,
        access=Unavailable(Lack.NO_CONTENT),
    )
    provider = TreeProvider(
        Node(ref=browse_ref("repo"), name="Devices", is_leaf=False), {version.ref: [folder, link]}, {}
    )
    return RawFrame(cast(Any, provider), link if at_leaf else version)


def _invoke(monkeypatch: pytest.MonkeyPatch, args: list[str], *, exit_code: int = 0, at_leaf: bool = False) -> Any:
    patch_walked_frame(monkeypatch, _frame(at_leaf))
    return invoke(args, exit_code=exit_code)


def test_du_sums_up_the_folder_in_one_line(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _invoke(monkeypatch, ["du", "/p#ver"])

    # A link is no regular file.
    assert result.stdout == "0 B in 0 files and 1 folder, 0 B of it data\n"


def test_du_json_gives_the_four_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _invoke(monkeypatch, ["--json", "du", "/p#ver"])

    assert json.loads(result.stdout) == {"bytes": 0, "allocated": 0, "files": 0, "dirs": 1}


def test_du_warns_of_a_folder_that_cannot_be_listed_and_sums_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    frame = _frame()

    class _Damaged(TreeProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node.name == "d":
                raise DataCorruptError("d is damaged")
            return await super().children(node, offset, limit)

    provider = cast(TreeProvider, frame.provider)
    damaged = _Damaged(provider.root(), provider._children, {})
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, damaged), frame.node))

    result = invoke(["du", "/p#ver"])

    assert result.stdout == "0 B in 0 files and 1 folder, 0 B of it data (1 folder could not be read)\n"
    assert "warning: d: cannot be read: d is damaged" in result.stderr


def test_du_of_a_leaf_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _invoke(monkeypatch, ["du", "/p#ver/link"], exit_code=1, at_leaf=True)

    assert "is not a folder inside a version" in result.stderr
