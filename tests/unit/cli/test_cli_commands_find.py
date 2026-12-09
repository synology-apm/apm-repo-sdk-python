"""``synology-apm-repo-cli find``: the entries below a folder REF that match every
option given, as paths from REF, or under ``--json`` as ``ls``'s entries plus ``path``."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

from support.cli import invoke
from support.content_fakes import TreeProvider
from support.refs import browse_ref
from synology_apm_repo.sdk.api import RawFrame
from synology_apm_repo.sdk.errors import DataCorruptError
from synology_apm_repo.sdk.units.base import Node, Page, UnitKind
from unit.cli.listing_fakes import patch_walked_frame


def _frame(at_leaf: bool = False) -> RawFrame:
    """A frame on folder ``ver``: ``ver/{d/{f.txt}, g.txt, big.bin}``, or on ``g.txt``."""
    version = Node(ref=browse_ref("repo", "ver"), name="ver", is_leaf=False)
    folder = Node(ref=browse_ref("repo", "ver", "d"), name="d", is_leaf=False)
    nested = Node(ref=browse_ref("repo", "ver", "d", "f.txt"), name="f.txt", is_leaf=True, kind=UnitKind.FILE, size=5)
    top = Node(ref=browse_ref("repo", "ver", "g.txt"), name="g.txt", is_leaf=True, kind=UnitKind.FILE, size=1)
    big = Node(ref=browse_ref("repo", "ver", "big.bin"), name="big.bin", is_leaf=True, kind=UnitKind.FILE, size=4096)
    provider = TreeProvider(
        Node(ref=browse_ref("repo"), name="Devices", is_leaf=False),
        {version.ref: [folder, top, big], folder.ref: [nested]},
        {},
    )
    return RawFrame(cast(Any, provider), top if at_leaf else version)


def _invoke(monkeypatch: pytest.MonkeyPatch, args: list[str], *, exit_code: int = 0, at_leaf: bool = False) -> Any:
    patch_walked_frame(monkeypatch, _frame(at_leaf))
    return invoke(args, exit_code=exit_code)


def test_find_lists_every_entry_below_ref_as_its_path(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _invoke(monkeypatch, ["find", "/p#ver"])

    assert result.stdout == "d/\ng.txt (1 B)\nbig.bin (4.0 KiB)\nd/f.txt (5 B)\n"


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        (["--name", "*.txt"], "g.txt (1 B)\nd/f.txt (5 B)\n"),
        (["--name", "[!g]*.txt"], "d/f.txt (5 B)\n"),
        (["--type", "dir"], "d/\n"),
        (["--type", "file", "--max-depth", "1"], "g.txt (1 B)\nbig.bin (4.0 KiB)\n"),
        (["--size", "2..10"], "d/f.txt (5 B)\n"),
        (["--size", "100.."], "big.bin (4.0 KiB)\n"),
        (["--size", "..1"], "g.txt (1 B)\n"),
        (["--type", "symlink"], ""),
    ],
)
def test_find_lists_only_what_every_option_holds_for(
    monkeypatch: pytest.MonkeyPatch, options: list[str], expected: str
) -> None:
    result = _invoke(monkeypatch, ["find", "/p#ver", *options])

    assert result.stdout == expected


def test_find_json_adds_each_entrys_path_to_its_ls_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _invoke(monkeypatch, ["--json", "find", "/p#ver", "--name", "f.txt"])

    assert json.loads(result.stdout) == {
        "entries": [
            {
                "path": "d/f.txt",
                "name": "f.txt",
                "kind": "file",
                "size": 5,
                "access": {"state": "readable"},
            }
        ]
    }


@pytest.mark.parametrize("size", ["10", "a..b", "10..2", "-1..2"])
def test_a_malformed_size_is_a_usage_error(monkeypatch: pytest.MonkeyPatch, size: str) -> None:
    result = _invoke(monkeypatch, ["find", "/p#ver", "--size", size], exit_code=2)

    assert "MIN..MAX" in result.output


def test_find_warns_of_a_folder_that_cannot_be_listed_and_lists_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    frame = _frame()

    class _Damaged(TreeProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            if node.name == "d":
                raise DataCorruptError("d is damaged")
            return await super().children(node, offset, limit)

    provider = cast(TreeProvider, frame.provider)
    damaged = _Damaged(provider.root(), provider._children, {})
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, damaged), frame.node))

    result = invoke(["--json", "find", "/p#ver"])

    assert [e["path"] for e in json.loads(result.stdout)["entries"]] == ["d", "g.txt", "big.bin"]
    assert "warning: d: cannot be read: d is damaged" in result.stderr


def test_find_below_a_leaf_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _invoke(monkeypatch, ["find", "/p#ver/g.txt"], exit_code=1, at_leaf=True)

    assert "is not a folder inside a version" in result.stderr
