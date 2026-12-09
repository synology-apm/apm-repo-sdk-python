"""Unit tests for ``sdk/api/export_tree.py``: planning which items of a folder go where under
which names, checking the destinations before the first write, and exporting the items."""

from __future__ import annotations

import dataclasses
import importlib
import os
import threading
from collections.abc import AsyncIterator, Hashable
from pathlib import Path
from typing import Literal

import pytest

from support.content_fakes import ReadsThroughRead, TreeProvider
from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.sdk.errors import DataCorruptError, NotRestorableError
from synology_apm_repo.sdk.export import (
    ExportContext,
    ExportOptions,
    ExportResult,
    ExportWarning,
    ExportWriter,
    IncompleteItem,
    LocalFileSink,
    MetadataFacet,
    NameRule,
    Overwrite,
    Platform,
    ReadyTree,
    RenamedItem,
    SkippedItem,
    TreeExport,
    TreeItem,
    TreePlan,
    TreeProblem,
    TreeProblemKind,
    export_item,
    plan_tree_export,
    preflight_tree,
    run_tree_export,
)
from synology_apm_repo.sdk.presentation.export_report import size_summary
from synology_apm_repo.sdk.presentation.export_target import part_path_for
from synology_apm_repo.sdk.presentation.wording import unavailable_text
from synology_apm_repo.sdk.units.base import (
    ContentSource,
    DiskImage,
    DiskProblem,
    DiskUnreadable,
    FolderNote,
    Lack,
    MissingFragments,
    MissingObjects,
    Node,
    Page,
    RestorableUnit,
    SkippedMetadata,
    Unavailable,
    UnitKind,
    Unreadable,
)
from synology_apm_repo.sdk.units.disk_read import DiskReadOptions, OpenedItem, Unused
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.unit_provider import UnitProvider

_POSIX = NameRule.export(Platform.POSIX)
_CASELESS = NameRule.export(Platform.CASE_INSENSITIVE_POSIX)
_WINDOWS = NameRule.export(Platform.WINDOWS)


def _ref(*segments: str) -> NodeRef:
    return browse_ref("repo", "ver", *segments)


def _folder(*segments: str, kind: UnitKind | None = None, name: str | None = None) -> Node:
    shown = name if name is not None else segments[-1] if segments else "ver"
    return Node(ref=_ref(*segments), name=shown, is_leaf=False, kind=kind)


def _file(*segments: str, name: str | None = None, file_name: str | None = None) -> Node:
    return Node(
        ref=_ref(*segments),
        name=name if name is not None else segments[-1],
        is_leaf=True,
        size=1,
        file_name=file_name,
    )


@faithful_to(ContentSource)
class _Content(ReadsThroughRead):
    """A ``ContentSource`` that writes fixed bytes."""

    def __init__(self, data: bytes = b"data") -> None:
        self.size = len(data)
        self._data = data

    async def read(self, offset: int = 0, length: int | None = None) -> bytes:
        raise AssertionError("not used in this test")

    def stream(self, block: int = 0) -> AsyncIterator[tuple[int, bytes]]:
        raise AssertionError("not used in this test")

    async def planned_bytes(self, start: int, end: int) -> int:
        return end - start

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        await sink.write_at(0, self._data)
        return ExportResult(bytes_written=len(self._data), logical_size=len(self._data), holes=0, zeros=0)


def _provider(children: dict[NodeRef, list[Node]], contents: dict[str, _Content] | None = None) -> TreeProvider:
    by_ref = {_ref(*key.split("/")): value for key, value in (contents or {}).items()}
    return TreeProvider(_folder(), children, by_ref)


# -- plan_tree_export ----------------------------------------------------------


async def _plan(
    provider: TreeProvider, output: Path, rule: NameRule = _POSIX
) -> tuple[list[tuple[str, Path]], list[SkippedItem], list[RenamedItem]]:
    plan = await plan_tree_export(provider, provider.root(), output, rule=rule)
    return [(item.relative, item.path) for item in plan.items], plan.skipped, plan.renamed


async def test_the_plan_lists_a_folders_items_before_its_subfolders_at_their_path_below_the_folder(
    tmp_path: Path,
) -> None:
    folder_d = _folder("d")
    provider = _provider(
        {
            _ref(): [folder_d, _file("g.txt")],
            _ref("d"): [_file("d", "f.txt"), _folder("d", "e")],
            _ref("d", "e"): [_file("d", "e", "deep.bin")],
        }
    )

    items, skipped, renamed = await _plan(provider, tmp_path)

    assert items == [
        ("g.txt", tmp_path / "g.txt"),
        ("d/f.txt", tmp_path / "d" / "f.txt"),
        ("d/e/deep.bin", tmp_path / "d" / "e" / "deep.bin"),
    ]
    assert (skipped, renamed) == ([], [])


async def test_an_empty_folder_plans_nothing(tmp_path: Path) -> None:
    assert await _plan(_provider({}), tmp_path) == ([], [], [])


async def test_the_plan_names_this_hosts_rule_unless_given_one(tmp_path: Path) -> None:
    plan = await plan_tree_export(_provider({}), _folder(), tmp_path)

    assert (plan.output, plan.rule) == (tmp_path, NameRule.export())


async def test_a_volume_named_with_its_drive_exports_under_a_name_the_host_takes(tmp_path: Path) -> None:
    volume = Node(ref=_ref("p2"), name="Local Disk (C:)", is_leaf=False)
    provider = TreeProvider(_folder(), {_ref(): [volume], volume.ref: [_file("p2", "boot.ini")]}, {})

    items, skipped, renamed = await _plan(provider, tmp_path, NameRule.export(Platform.WINDOWS))

    assert [relative for relative, _ in items] == ["Local Disk (C_)/boot.ini"]
    assert (skipped, renamed) == ([], [RenamedItem("Local Disk (C:)", "Local Disk (C_)")])


async def test_a_guest_volume_exports_every_folder_below_it(tmp_path: Path) -> None:
    volume = ("Local Disk (C)",)
    provider = TreeProvider(
        Node(ref=_ref(*volume), name="Local Disk (C)", is_leaf=False),
        {
            _ref(*volume): [_folder(*volume, "Windows"), _file(*volume, "boot.ini")],
            _ref(*volume, "Windows"): [
                _folder(*volume, "Windows", "System32"),
                _file(*volume, "Windows", "win.ini"),
            ],
            _ref(*volume, "Windows", "System32"): [_file(*volume, "Windows", "System32", "notepad.exe")],
        },
        {},
    )

    items, skipped, _ = await _plan(provider, tmp_path)

    assert [relative for relative, _ in items] == [
        "boot.ini",
        "Windows/win.ini",
        "Windows/System32/notepad.exe",
    ]
    assert skipped == []


async def test_an_entry_exports_under_its_name_not_its_ref_segment(tmp_path: Path) -> None:
    shown = Node(ref=_ref("caf%E9.txt"), name="café.txt", is_leaf=True, size=1)
    unsafe = Node(ref=_ref("a%2Fb"), name="a/b", is_leaf=True, size=1)
    provider = _provider({_ref(): [shown, unsafe]})

    items, skipped, renamed = await _plan(provider, tmp_path)

    assert [relative for relative, _ in items] == ["café.txt", "a_b"]
    assert skipped == []
    assert renamed == [RenamedItem("a/b", "a_b")]


async def test_a_folders_notes_are_reported_incomplete_while_planning(tmp_path: Path) -> None:
    disk = DiskImage("Disk 1", _ref("disk1"))

    class _Noting(TreeProvider):
        async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
            page = await super().children(node, offset, limit)
            notes: dict[NodeRef, tuple[FolderNote, ...]] = {
                _ref(): (DiskUnreadable(disk, DiskProblem.DAMAGED),),
                _ref("d"): (MissingObjects(2),),
            }
            return Page(page.nodes, notes.get(node.ref, ()))

    provider = _Noting(_folder(), {_ref(): [_file("ok.txt"), _folder("d")], _ref("d"): [_file("d", "x")]}, {})

    plan = await plan_tree_export(provider, provider.root(), tmp_path)

    assert [item.relative for item in plan.items] == ["ok.txt", "d/x"]
    assert plan.incomplete == [
        IncompleteItem("", DiskUnreadable(disk, DiskProblem.DAMAGED)),
        IncompleteItem("d", MissingObjects(2)),
    ]
    assert all(item.left_out for item in plan.incomplete)


@pytest.mark.parametrize(
    ("name", "safe"),
    [("..", "_"), (".", "_"), ("a/b", "a_b"), ("a\\b", "a_b"), ("", "_"), ("bad\x00name", "bad_name")],
)
async def test_a_name_that_is_not_one_safe_path_component_is_made_safe_and_reported(
    tmp_path: Path, name: str, safe: str
) -> None:
    provider = _provider({_ref(): [_file("ok.txt"), _file("x", name=name)]})

    items, skipped, renamed = await _plan(provider, tmp_path)

    assert [relative for relative, _ in items] == ["ok.txt", safe]
    assert skipped == []
    assert renamed == [RenamedItem(name, safe)]


async def test_a_folder_named_dot_dot_is_written_inside_the_output(tmp_path: Path) -> None:
    provider = _provider({_ref(): [_folder("evil", name="..")], _ref("evil"): [_file("evil", "escaped.txt")]})

    items, skipped, _ = await _plan(provider, tmp_path)

    assert items == [("_/escaped.txt", tmp_path / "_" / "escaped.txt")]
    assert skipped == []


async def test_a_name_its_folder_has_already_is_numbered_and_reported(tmp_path: Path) -> None:
    provider = _provider(
        {
            _ref(): [_file("a1", name="a"), _file("a2", name="a"), _folder("b"), _file("b2", name="b")],
            _ref("b"): [_file("b", "inside.txt")],
        }
    )

    items, skipped, renamed = await _plan(provider, tmp_path)

    assert items == [
        ("a", tmp_path / "a"),
        ("a (2)", tmp_path / "a (2)"),
        ("b (2)", tmp_path / "b (2)"),
        ("b/inside.txt", tmp_path / "b" / "inside.txt"),
    ]
    assert skipped == []
    assert renamed == [RenamedItem("a", "a (2)"), RenamedItem("b", "b (2)")]


async def test_same_named_folders_are_kept_apart_not_merged(tmp_path: Path) -> None:
    provider = _provider(
        {
            _ref(): [_folder("d1", name="x"), _folder("d2", name="x")],
            _ref("d1"): [_file("d1", "same")],
            _ref("d2"): [_file("d2", "same")],
        }
    )

    items, _, renamed = await _plan(provider, tmp_path)

    assert [relative for relative, _ in items] == ["x/same", "x (2)/same"]
    assert renamed == [RenamedItem("x", "x (2)")]


async def test_names_differing_only_in_case_are_numbered_where_case_does_not_matter(tmp_path: Path) -> None:
    provider = _provider({_ref(): [_file("u", name="Docs"), _file("l", name="docs")]})

    posix, _, _ = await _plan(provider, tmp_path, _POSIX)
    caseless, _, renamed = await _plan(provider, tmp_path, _CASELESS)

    assert [relative for relative, _ in posix] == ["Docs", "docs"]
    assert [relative for relative, _ in caseless] == ["Docs", "docs (2)"]
    assert renamed == [RenamedItem("docs", "docs (2)")]


async def test_a_synthesized_export_name_is_numbered_when_it_repeats(tmp_path: Path) -> None:
    provider = _provider(
        {
            _ref(): [
                _file("m1", name="Re: hi", file_name="Re: hi.eml"),
                _file("m2", name="Re: hi", file_name="Re: hi.eml"),
                _file("m3", name="RE: HI", file_name="RE: HI.eml"),
            ]
        }
    )

    items, skipped, renamed = await _plan(provider, tmp_path, _CASELESS)

    assert [relative for relative, _path in items] == ["Re: hi.eml", "Re: hi (2).eml", "RE: HI (3).eml"]
    assert skipped == []
    assert renamed == [RenamedItem("Re: hi.eml", "Re: hi (2).eml"), RenamedItem("RE: HI.eml", "RE: HI (3).eml")]


async def test_a_synthesized_export_name_is_made_safe_rather_than_skipped(tmp_path: Path) -> None:
    provider = _provider({_ref(): [_file("m1", name="Q3: plan/review", file_name="Q3: plan/review.eml")]})

    items, skipped, _ = await _plan(provider, tmp_path, _WINDOWS)

    assert items == [("Q3_ plan_review.eml", tmp_path / "Q3_ plan_review.eml")]
    assert skipped == []


async def test_a_synthesized_name_is_named_by_the_same_rule_as_a_stored_one(tmp_path: Path) -> None:
    provider = _provider({_ref(): [_file("m1", name="a", file_name="a.eml"), _file("a.eml")]})

    items, _, renamed = await _plan(provider, tmp_path)

    assert [relative for relative, _path in items] == ["a.eml", "a (2).eml"]
    assert renamed == [RenamedItem("a.eml", "a (2).eml")]


async def test_an_unreadable_synthesized_item_is_reported_under_its_own_name(tmp_path: Path) -> None:
    unreadable = dataclasses.replace(
        _file("m1", name="Q3", file_name="Q3: plan.eml"), access=Unavailable(Lack.NO_CONTENT)
    )

    _, skipped, _ = await _plan(_provider({_ref(): [unreadable]}), tmp_path, _WINDOWS)

    assert skipped == [SkippedItem("Q3: plan.eml", Unavailable(Lack.NO_CONTENT))]


async def test_windows_only_rules_apply_under_the_windows_rule(tmp_path: Path) -> None:
    provider = _provider({_ref(): [_file("ok.txt"), _file("c", name="C:foo"), _file("n", name="NUL.txt")]})

    posix, _, _ = await _plan(provider, tmp_path, _POSIX)
    windows, skipped, _ = await _plan(provider, tmp_path, _WINDOWS)

    assert [relative for relative, _ in posix] == ["ok.txt", "C:foo", "NUL.txt"]
    assert [relative for relative, _ in windows] == ["ok.txt", "C_foo", "_NUL.txt"]
    assert skipped == []


# -- preflight_tree ----------------------------------------------------------------


def _plan_of(output: Path, *relatives: str) -> TreePlan:
    items = [TreeItem(_file(*r.split("/")), output / r, r) for r in relatives]
    return TreePlan(items, [], [], output, _POSIX, {})


def test_preflight_of_an_empty_destination_is_ready(tmp_path: Path) -> None:
    plan = _plan_of(tmp_path, "a", "d/b")

    assert preflight_tree(plan, overwrite=Overwrite.REFUSE) == ReadyTree(plan, frozenset())


def test_preflight_counts_existing_files_and_names_the_first(tmp_path: Path) -> None:
    (tmp_path / "a").write_bytes(b"x")
    (tmp_path / "b").write_bytes(b"x")

    problem = preflight_tree(_plan_of(tmp_path, "a", "b", "c"), overwrite=Overwrite.REFUSE)

    assert problem == TreeProblem(TreeProblemKind.EXISTS, tmp_path / "a", existing=2, total=3)


def test_replacing_accepts_existing_files_and_names_them_replaceable(tmp_path: Path) -> None:
    (tmp_path / "a").write_bytes(b"x")
    plan = _plan_of(tmp_path, "a", "c")

    assert preflight_tree(plan, overwrite=Overwrite.REPLACE) == ReadyTree(plan, frozenset({tmp_path / "a"}))


def test_a_file_the_destination_only_answers_to_is_not_its_own(tmp_path: Path) -> None:
    (tmp_path / "A").write_bytes(b"x")
    plan = _plan_of(tmp_path, "a")  # a rule that tells case apart: "A" is another name

    assert preflight_tree(plan, overwrite=Overwrite.REFUSE) == ReadyTree(plan, frozenset())
    assert preflight_tree(plan, overwrite=Overwrite.REPLACE) == ReadyTree(plan, frozenset())


def test_a_directory_where_an_item_goes_is_a_problem_even_when_replacing(tmp_path: Path) -> None:
    (tmp_path / "a").mkdir()

    problem = preflight_tree(_plan_of(tmp_path, "a"), overwrite=Overwrite.REPLACE)

    assert problem == TreeProblem(TreeProblemKind.DIRECTORY_IN_THE_WAY, tmp_path / "a")


def test_a_file_where_a_parent_folder_goes_is_a_problem_even_when_replacing(tmp_path: Path) -> None:
    (tmp_path / "d").write_bytes(b"x")

    problem = preflight_tree(_plan_of(tmp_path, "d/b"), overwrite=Overwrite.REPLACE)

    assert problem == TreeProblem(TreeProblemKind.FILE_IN_THE_WAY, tmp_path / "d" / "b", blocker=tmp_path / "d")


def test_a_hard_problem_wins_over_an_earlier_existing_file(tmp_path: Path) -> None:
    (tmp_path / "a").write_bytes(b"x")
    (tmp_path / "b").mkdir()

    problem = preflight_tree(_plan_of(tmp_path, "a", "b"), overwrite=Overwrite.REFUSE)

    assert isinstance(problem, TreeProblem)
    assert problem.kind is TreeProblemKind.DIRECTORY_IN_THE_WAY


def test_preflight_looks_at_each_parent_folder_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from synology_apm_repo.sdk.presentation import export_target

    module = importlib.import_module("synology_apm_repo.sdk.api.export_tree")
    (tmp_path / "d" / "e").mkdir(parents=True)
    looked_at: list[Path] = []
    real = export_target.destination_state

    def counting(path: Path) -> Literal["missing", "file", "directory"]:
        looked_at.append(path)
        return real(path)

    monkeypatch.setattr(module, "destination_state", counting)

    assert isinstance(
        preflight_tree(_plan_of(tmp_path, "d/e/a", "d/e/b", "d/e/c"), overwrite=Overwrite.REFUSE), ReadyTree
    )
    assert looked_at.count(tmp_path / "d" / "e") == 1  # three siblings, one stat of their folder
    assert tmp_path / "d" not in looked_at  # an existing folder's own parents are folders too


# -- run_tree_export -------------------------------------------------------------------


async def _ready(provider: TreeProvider, output: Path, overwrite: Overwrite = Overwrite.REFUSE) -> ReadyTree:
    plan = await plan_tree_export(provider, provider.root(), output, rule=_POSIX)
    ready = preflight_tree(plan, overwrite=overwrite)
    assert isinstance(ready, ReadyTree)
    return ready


async def _run(
    provider: TreeProvider, output: Path, *, overwrite: Overwrite = Overwrite.REFUSE, **kwargs: object
) -> TreeExport:
    return await run_tree_export(provider, await _ready(provider, output, overwrite), **kwargs)  # type: ignore[arg-type]


def _exported(done: TreeExport) -> list[str]:
    return [item.relative for item, _ in done.exported]


async def test_export_tree_writes_each_item_at_its_path(tmp_path: Path) -> None:
    provider = _provider(
        {_ref(): [_folder("d"), _file("g")], _ref("d"): [_file("d", "f")]},
        {"d/f": _Content(b"F"), "g": _Content(b"G")},
    )

    done = await _run(provider, tmp_path)

    assert (_exported(done), done.skipped, done.renamed) == (["g", "d/f"], [], [])
    assert (tmp_path / "d" / "f").read_bytes() == b"F"
    assert (tmp_path / "g").read_bytes() == b"G"


@faithful_to(UnitProvider)
class _MetadataProvider(TreeProvider):
    """Records each ``restore_metadata`` call as ``(node name, path name, what the path
    holds)`` and the facets each asked for; the destination refuses ``g``'s owner, has no
    ACL for any, and ``broken``'s metadata cannot be read. Leaves named in ``same`` share
    a ``link_key``."""

    restores_metadata = True

    def __init__(
        self, children: dict[NodeRef, list[Node]], contents: dict[str, _Content], same: dict[str, str] | None = None
    ) -> None:
        super().__init__(_folder(), children, {_ref(*key.split("/")): value for key, value in contents.items()})
        self.calls: list[tuple[str, str, list[str]]] = []
        self.facets: list[frozenset[MetadataFacet]] = []
        self._same = same or {}

    async def restore_metadata(self, node: Node, path: Path, facets: frozenset[MetadataFacet]) -> list[SkippedMetadata]:
        held = sorted(child.name for child in path.iterdir()) if path.is_dir() else []
        self.calls.append((node.name, path.name, held))
        self.facets.append(facets)
        if node.name == "broken":
            raise DataCorruptError("its record is damaged")
        if node.name.startswith("noacl"):
            return [SkippedMetadata(MetadataFacet.ACL, "no ACLs here", unsupported=True)]
        return [SkippedMetadata(MetadataFacet.OWNER, "refused")] if node.name == "g" else []

    def link_key(self, node: Node) -> Hashable | None:
        return self._same.get(node.name)


async def test_each_files_metadata_follows_it_and_each_folders_follows_what_it_holds(tmp_path: Path) -> None:
    provider = _MetadataProvider(
        {_ref(): [_folder("d"), _file("g")], _ref("d"): [_file("d", "f")]},
        {"d/f": _Content(b"F"), "g": _Content(b"G")},
    )

    done = await _run(provider, tmp_path / "out")

    # The output folder is made by the run, so its metadata is written too: on the staged
    # folder, before its rename.
    assert provider.calls == [("g", "g", []), ("f", "f", []), ("d", "d", ["f"]), ("ver", "out.part", ["d", "g"])]
    assert done.warnings == [ExportWarning("g", MetadataFacet.OWNER, None, "refused")]
    assert done.warnings[0].description == "its owner not written: refused"


async def test_metadata_that_cannot_be_read_is_a_warning_and_the_run_goes_on(tmp_path: Path) -> None:
    provider = _MetadataProvider(
        {_ref(): [_file("broken"), _file("g")]}, {"broken": _Content(b"B"), "g": _Content(b"G")}
    )

    done = await _run(provider, tmp_path / "out")

    assert _exported(done) == ["broken", "g"]
    assert done.warnings == [
        ExportWarning("broken", None, None, "its record is damaged"),
        ExportWarning("g", MetadataFacet.OWNER, None, "refused"),
    ]
    assert done.warnings[0].description == "its metadata not written: its record is damaged"


async def test_what_the_destination_has_no_such_thing_for_is_one_warning_per_facet(tmp_path: Path) -> None:
    provider = _MetadataProvider(
        {_ref(): [_file("noacl1"), _file("noacl2"), _file("noacl3")]},
        {"noacl1": _Content(b"1"), "noacl2": _Content(b"2"), "noacl3": _Content(b"3")},
    )

    done = await _run(provider, tmp_path)

    assert done.warnings == [ExportWarning("noacl1", MetadataFacet.ACL, None, "no ACLs here (and 2 more)")]


async def test_the_folders_metadata_comes_deepest_first_without_walking_them_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = _MetadataProvider(
        {_ref(): [_folder("a"), _folder("b")], _ref("a"): [_folder("a", "c")], _ref("a", "c"): [_file("a", "c", "f")]},
        {"a/c/f": _Content(b"F")},
    )
    ready = await _ready(provider, tmp_path)

    def walk(node: Node, *args: object) -> object:
        raise AssertionError("the folders are not walked again for their metadata")

    monkeypatch.setattr(provider, "walk", walk)

    done = await run_tree_export(provider, ready)

    assert _exported(done) == ["a/c/f"]
    # Each folder after the folders below it; the output folder was there, so it keeps its own.
    assert [call[0] for call in provider.calls] == ["f", "c", "a"]


async def test_an_output_folder_that_was_there_keeps_its_own_metadata(tmp_path: Path) -> None:
    provider = _MetadataProvider({_ref(): [_file("a")]}, {"a": _Content(b"A")})

    await _run(provider, tmp_path)

    assert provider.calls == [("a", "a", [])]


async def test_files_of_one_link_key_are_written_once_and_hard_linked(tmp_path: Path) -> None:
    provider = _MetadataProvider(
        {_ref(): [_file("a"), _file("b")]}, {"a": _Content(b"A"), "b": _Content(b"B")}, same={"a": "x", "b": "x"}
    )

    done = await _run(provider, tmp_path)

    assert os.path.samefile(tmp_path / "a", tmp_path / "b")
    assert (tmp_path / "b").read_bytes() == b"A"
    assert [(item.relative, result.bytes_written) for item, result in done.exported] == [("a", 1), ("b", 0)]
    assert [call[0] for call in provider.calls] == ["a"]  # one file, its metadata written once


async def test_a_link_that_cannot_be_made_is_written_as_a_copy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(src: object, dst: object) -> None:
        raise OSError("no hard links here")

    monkeypatch.setattr(os, "link", refuse)
    provider = _MetadataProvider(
        {_ref(): [_file("a"), _file("b")]}, {"a": _Content(b"A"), "b": _Content(b"B")}, same={"a": "x", "b": "x"}
    )

    await _run(provider, tmp_path)

    assert not os.path.samefile(tmp_path / "a", tmp_path / "b")
    assert (tmp_path / "b").read_bytes() == b"B"


async def test_numbered_items_are_written_under_their_numbered_names(tmp_path: Path) -> None:
    provider = _provider(
        {_ref(): [_file("a1", name="a"), _file("a2", name="a")]}, {"a1": _Content(b"1"), "a2": _Content(b"2")}
    )

    done = await _run(provider, tmp_path)

    assert _exported(done) == ["a", "a (2)"]
    assert done.renamed == [RenamedItem("a", "a (2)")]
    assert ((tmp_path / "a").read_bytes(), (tmp_path / "a (2)").read_bytes()) == (b"1", b"2")


async def test_a_new_output_folder_is_written_as_a_part_folder_and_renamed_once_complete(tmp_path: Path) -> None:
    output = tmp_path / "out"
    provider = _provider(
        {_ref(): [_folder("d"), _file("g")], _ref("d"): [_file("d", "f")]},
        {"d/f": _Content(b"F"), "g": _Content(b"G")},
    )
    seen: list[tuple[Path, bool, bool]] = []

    def on_start(_index: int, _item: TreeItem, sink: LocalFileSink) -> None:
        seen.append((sink.path, output.exists(), part_path_for(output).is_dir()))

    done = await _run(provider, output, on_item_start=on_start)

    part = part_path_for(output)
    assert seen == [(part / "g", False, True), (part / "d" / "f", False, True)]  # each file under its own name
    assert [item.path for item, _ in done.exported] == [output / "g", output / "d" / "f"]
    assert (output / "d" / "f").read_bytes() == b"F"
    assert not part.exists()


async def test_an_unfinished_part_folder_keeps_what_it_wrote_and_no_output_folder(tmp_path: Path) -> None:
    class _FailsOnB(TreeProvider):
        async def _open(self, node: Node) -> RestorableUnit:
            if node.name == "b":
                raise ValueError("b cannot be read")
            return await super()._open(node)

    output = tmp_path / "out"
    provider = _FailsOnB(_folder(), {_ref(): [_file("a"), _file("b")]}, {_ref("a"): _Content(b"A")})

    with pytest.raises(ValueError, match="b cannot be read"):
        await _run(provider, output)

    assert not output.exists()
    assert sorted(p.name for p in part_path_for(output).iterdir()) == ["a"]


async def test_a_part_folder_that_got_nothing_is_removed(tmp_path: Path) -> None:
    output = tmp_path / "out"
    provider = _provider({_ref(): [_file("a")]})  # no content: opening it fails below

    class _Fails(TreeProvider):
        async def _open(self, node: Node) -> RestorableUnit:
            raise ValueError("nothing")

    with pytest.raises(ValueError, match="nothing"):
        await _run(_Fails(provider.root(), provider._children, {}), output)

    assert not output.exists()
    assert not part_path_for(output).exists()


async def test_a_part_folder_already_there_is_left_alone_and_files_are_staged_one_by_one(tmp_path: Path) -> None:
    output = tmp_path / "out"
    part_path_for(output).mkdir()
    provider = _provider({_ref(): [_file("a")]}, {"a": _Content(b"A")})
    sinks: list[Path] = []

    await _run(provider, output, on_item_start=lambda _i, _item, sink: sinks.append(sink.path))

    assert sinks == [part_path_for(output / "a")]
    assert (output / "a").read_bytes() == b"A"
    assert list(part_path_for(output).iterdir()) == []


async def test_the_output_folder_is_checked_off_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    provider = _provider({_ref(): [_file("g")]}, {"g": _Content(b"G")})
    ready = await _ready(provider, tmp_path / "out")
    module = importlib.import_module("synology_apm_repo.sdk.api.export_tree")
    real_state = module.destination_state
    checked_on: set[int] = set()

    def recording_state(path: Path) -> object:
        checked_on.add(threading.get_ident())
        return real_state(path)

    monkeypatch.setattr(module, "destination_state", recording_state)

    await run_tree_export(provider, ready)

    assert checked_on
    assert threading.get_ident() not in checked_on


async def test_an_item_without_content_is_skipped_and_the_rest_continue(tmp_path: Path) -> None:
    provider = _provider(
        {_ref(): [dataclasses.replace(_file("a"), access=Unavailable(Lack.NO_CONTENT)), _file("b")]},
        {"b": _Content(b"B")},
    )

    done = await _run(provider, tmp_path)

    assert _exported(done) == ["b"]
    assert done.skipped == [SkippedItem("a", Unavailable(Lack.NO_CONTENT))]


@pytest.mark.parametrize("reason", [Unavailable(Lack.CLOUD_ONLY), Unavailable(Lack.ENCRYPTED)])
async def test_an_unreadable_guest_file_is_skipped_while_planning_without_being_opened(
    tmp_path: Path, reason: Unavailable
) -> None:
    class _Opening(TreeProvider):
        opened: list[str]

        async def _open(self, node: Node) -> RestorableUnit:
            self.opened.append(node.name)
            return await super()._open(node)

    unreadable = dataclasses.replace(_file("a"), access=reason)
    provider = _Opening(_folder(), {_ref(): [unreadable, _file("b")]}, {_ref("b"): _Content(b"B")})
    provider.opened = []
    ready = await _ready(provider, tmp_path)

    done = await run_tree_export(provider, ready)

    assert ready.plan.skipped == [SkippedItem("a", reason)]
    assert _exported(done) == ["b"]
    assert provider.opened == ["b"]


async def test_an_item_whose_unit_is_incomplete_is_written_and_reported_so(tmp_path: Path) -> None:
    class _Degraded(TreeProvider):
        async def _open(self, node: Node) -> RestorableUnit:
            unit = await super()._open(node)
            return dataclasses.replace(unit, incomplete=MissingFragments(1, 3)) if node.name == "a" else unit

    provider = _Degraded(
        _folder(), {_ref(): [_file("a"), _file("b")]}, {_ref("a"): _Content(b"A"), _ref("b"): _Content(b"B")}
    )

    done = await _run(provider, tmp_path)

    assert _exported(done) == ["a", "b"]
    assert done.incomplete == [IncompleteItem("a", MissingFragments(1, 3))]
    assert not done.incomplete[0].left_out
    assert (tmp_path / "a").read_bytes() == b"A"


class _ReportingContent(_Content):
    """Reports its one write to the export's progress."""

    async def export_range(self, sink: ExportWriter, start: int, end: int, ctx: ExportContext, /) -> ExportResult:
        result = await super().export_range(sink, start, end, ctx)
        await ctx.wrote(result.bytes_written)
        return result


async def test_hooks_see_each_item_with_its_sink(tmp_path: Path) -> None:
    provider = _provider(
        {_ref(): [_file("a"), _file("b")]}, {"a": _ReportingContent(b"A"), "b": _ReportingContent(b"BB")}
    )
    started: list[tuple[int, str, Path]] = []
    finished: list[str] = []
    seen: list[tuple[str, int, int]] = []

    def on_start(index: int, item: TreeItem, sink: LocalFileSink) -> object:
        started.append((index, item.relative, sink.path))

        async def progress(done: int, total: int) -> None:
            seen.append((item.relative, done, total))

        return progress

    await _run(
        provider, tmp_path, on_item_start=on_start, on_item_done=lambda item, _result: finished.append(item.relative)
    )

    assert started == [(0, "a", part_path_for(tmp_path / "a")), (1, "b", part_path_for(tmp_path / "b"))]
    assert finished == ["a", "b"]
    assert seen == [("a", 1, 1), ("b", 2, 2)]  # each item's own callback, with its own totals


@pytest.mark.parametrize("folder", [(), ("d",)])
async def test_a_name_found_taken_when_written_is_numbered_and_the_file_there_left_alone(
    tmp_path: Path, folder: tuple[str, ...]
) -> None:
    below = tmp_path.joinpath(*folder)
    below.mkdir(exist_ok=True)
    children = [_file(*folder, "a"), _file(*folder, "b")]
    provider = _provider(
        {_ref(*folder): children, _ref(): [_folder(*folder)]} if folder else {_ref(): children},
        {"/".join((*folder, "a")): _Content(b"A"), "/".join((*folder, "b")): _Content(b"B")},
    )
    ready = await _ready(provider, tmp_path)
    finished: list[str] = []

    def on_start(index: int, _item: TreeItem, _sink: LocalFileSink) -> None:
        if index == 0:
            (below / "b").write_bytes(b"theirs")  # what a case variant or a short name looks like

    done = await run_tree_export(
        provider, ready, on_item_start=on_start, on_item_done=lambda item, _r: finished.append(item.relative)
    )

    prefix = "".join(f"{f}/" for f in folder)
    assert _exported(done) == [f"{prefix}a", f"{prefix}b (2)"]
    assert done.renamed == [RenamedItem(f"{prefix}b", f"{prefix}b (2)")]
    assert finished == [f"{prefix}a", f"{prefix}b (2)"]
    assert (below / "b").read_bytes() == b"theirs"
    assert (below / "b (2)").read_bytes() == b"B"


async def test_two_existing_hard_links_are_replaced_as_two_files(tmp_path: Path) -> None:
    (tmp_path / "a").write_bytes(b"OLD")
    try:
        os.link(tmp_path / "a", tmp_path / "b")
    except (OSError, NotImplementedError):
        pytest.skip("this filesystem has no hard links")
    provider = _provider({_ref(): [_file("a"), _file("b")]}, {"a": _Content(b"AAA"), "b": _Content(b"BBB")})

    done = await _run(provider, tmp_path, overwrite=Overwrite.REPLACE)

    assert (_exported(done), done.skipped, done.renamed) == (["a", "b"], [], [])
    assert (tmp_path / "a").read_bytes() == b"AAA"
    assert (tmp_path / "b").read_bytes() == b"BBB"


async def test_a_plain_value_error_from_unit_is_a_failure_not_a_skip(tmp_path: Path) -> None:
    class _Broken(TreeProvider):
        async def _open(self, node: Node) -> RestorableUnit:
            raise ValueError("a parser bug, not a missing content")

    provider = _Broken(_folder(), {_ref(): [_file("a")]}, {})

    with pytest.raises(ValueError, match="parser bug"):
        await _run(provider, tmp_path)


async def test_a_unit_that_turns_out_to_have_no_content_is_skipped(tmp_path: Path) -> None:
    class _Contentless(TreeProvider):
        async def _open(self, node: Node) -> RestorableUnit:
            raise NotRestorableError(f"{node.name!r}'s object is not in the index")

    provider = _Contentless(_folder(), {_ref(): [_file("a")]}, {})

    done = await _run(provider, tmp_path)

    assert done.exported == []
    assert done.skipped == [SkippedItem("a", Unavailable(Lack.NO_CONTENT))]


async def test_a_destination_that_became_a_directory_since_the_preflight_fails_the_run(tmp_path: Path) -> None:
    (tmp_path / "a").write_bytes(b"old")
    provider = _provider({_ref(): [_file("a")]}, {"a": _Content(b"A")})
    ready = await _ready(provider, tmp_path, Overwrite.REPLACE)
    (tmp_path / "a").unlink()
    (tmp_path / "a").mkdir()

    with pytest.raises(OSError):
        await run_tree_export(provider, ready)

    assert (tmp_path / "a").is_dir()


def test_a_skipped_item_words_why_from_its_access() -> None:
    access = Unavailable(Unreadable.DAMAGED)
    assert SkippedItem("a", access).description == unavailable_text(access)


class TestTreeProblemMessage:
    def test_directory_in_the_way(self) -> None:
        a = Path("/out/a")
        problem = TreeProblem(TreeProblemKind.DIRECTORY_IN_THE_WAY, a)
        assert problem.message() == f"{a} is a directory — an item cannot replace it"

    def test_file_in_the_way_names_the_blocking_file(self) -> None:
        d = Path("/out/d")
        problem = TreeProblem(TreeProblemKind.FILE_IN_THE_WAY, d / "a", blocker=d)
        assert problem.message() == f"{d} is a file, so {d / 'a'} cannot be created under it"

    def test_exists_adds_the_force_advice_only_when_asked(self) -> None:
        a = Path("/out/a")
        problem = TreeProblem(TreeProblemKind.EXISTS, a, existing=2, total=5)
        plain = f"2 of 5 destination files already exist, starting with {a}"
        assert problem.message() == plain
        assert problem.message(force_hint=True) == f"{plain} — pass --force to overwrite them"


def test_totals_sums_every_exported_item_and_size_summary_words_them() -> None:
    item = TreeItem(node=Node(ref=browse_ref("", "x"), name="x", is_leaf=True), relative="x", path=Path("/out/x"))
    done = TreeExport(
        exported=[
            (item, ExportResult(bytes_written=1024, logical_size=4096, holes=2048, zeros=1024)),
            (item, ExportResult(bytes_written=1024, logical_size=1024, holes=0, zeros=0)),
        ],
        skipped=[],
    )
    assert done.totals == ExportResult(bytes_written=2048, logical_size=5120, holes=2048, zeros=1024)
    assert size_summary(done.totals) == "2.0 KiB written, 5.0 KiB logical, 2.0 KiB holes, 1.0 KiB zero-fill"


@faithful_to(UnitProvider)
class _DiskProvider(TreeProvider):
    """Its leaves are disk images: ``open_for_export`` records the options each is opened
    with and opens ``whole`` whole, saying why."""

    def __init__(self, children: dict[NodeRef, list[Node]], contents: dict[str, _Content], whole: str) -> None:
        super().__init__(_folder(), children, {_ref(*key.split("/")): value for key, value in contents.items()})
        self.opened: list[tuple[str, DiskReadOptions | None]] = []
        self._whole = whole
        self.why = DataCorruptError("the partition table is damaged")

    async def open_for_export(self, node: Node, disk: DiskReadOptions | None = None) -> OpenedItem:
        self.opened.append((node.name, disk))
        unit = await self.unit(node)
        if node.name == self._whole:
            return OpenedItem(unit, Unused.KEEP, self.why)
        return OpenedItem(unit, (disk or DiskReadOptions()).unused)


@pytest.mark.parametrize("unused", list(Unused))
async def test_a_folder_export_opens_each_disk_image_as_asked_and_lists_those_read_whole(
    tmp_path: Path, unused: Unused
) -> None:
    provider = _DiskProvider(
        {_ref(): [_file("a.img"), _file("b.img")]}, {"a.img": _Content(b"A"), "b.img": _Content(b"B")}, "b.img"
    )
    options = DiskReadOptions(unused=unused)

    done = await run_tree_export(provider, await _ready(provider, tmp_path / "out"), ExportOptions(), disk=options)

    assert provider.opened == [("a.img", options), ("b.img", options)]
    assert [(item.relative, item.reason) for item in done.fallbacks] == [("b.img", provider.why)]


async def test_a_single_item_export_writes_its_metadata_too_and_warns_instead_of_failing(tmp_path: Path) -> None:
    provider = _MetadataProvider(
        {_ref(): [_file("g"), _file("broken")]}, {"g": _Content(b"G"), "broken": _Content(b"B")}
    )

    done = await export_item(provider, _file("g"), LocalFileSink(tmp_path / "g.out"))
    broken = await export_item(provider, _file("broken"), LocalFileSink(tmp_path / "broken.out"))

    assert (tmp_path / "g.out").read_bytes() == b"G"
    assert provider.calls[0] == ("g", "g.out", [])
    assert done.warnings == [ExportWarning("", MetadataFacet.OWNER, None, "refused")]
    assert (done.opened.unused, done.opened.fallback) == (None, None)
    assert (tmp_path / "broken.out").read_bytes() == b"B"
    assert broken.warnings == [ExportWarning("", None, None, "its record is damaged")]


_ALL_FACETS = frozenset(MetadataFacet)


def test_an_export_writes_every_facet_but_the_acl_and_owner_by_default() -> None:
    assert ExportOptions().metadata == _ALL_FACETS - {MetadataFacet.ACL, MetadataFacet.OWNER}


async def test_each_item_and_folder_is_given_the_facets_the_options_name(tmp_path: Path) -> None:
    provider = _MetadataProvider({_ref(): [_folder("d")], _ref("d"): [_file("d", "f")]}, {"d/f": _Content(b"F")})

    await _run(provider, tmp_path / "default")
    await _run(provider, tmp_path / "all", options=ExportOptions(metadata=_ALL_FACETS))

    default = ExportOptions().metadata
    assert provider.facets == [default] * 3 + [_ALL_FACETS] * 3


async def test_a_single_item_export_is_given_the_facets_the_options_name(tmp_path: Path) -> None:
    provider = _MetadataProvider({_ref(): [_file("f")]}, {"f": _Content(b"F")})

    await export_item(provider, _file("f"), LocalFileSink(tmp_path / "default"))
    await export_item(provider, _file("f"), LocalFileSink(tmp_path / "all"), ExportOptions(metadata=_ALL_FACETS))

    assert provider.facets == [ExportOptions().metadata, _ALL_FACETS]


async def test_no_facets_writes_no_metadata(tmp_path: Path) -> None:
    provider = _MetadataProvider({_ref(): [_folder("d")], _ref("d"): [_file("d", "f")]}, {"d/f": _Content(b"F")})
    ready = await _ready(provider, tmp_path / "out")

    done = await run_tree_export(provider, ready, ExportOptions(metadata=frozenset()))
    single = await export_item(
        provider, _file("d", "f"), LocalFileSink(tmp_path / "f"), ExportOptions(metadata=frozenset())
    )

    assert (_exported(done), provider.calls, done.warnings, single.warnings) == (["d/f"], [], [], [])
