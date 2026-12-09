"""Unit tests for ``synology_apm_repo.cli.browse``'s REF parsing, and for
``Repository.locate`` landing on the frames the listing commands branch on, and what
``reached`` says of a ref that names something in the other view."""

from __future__ import annotations

import asyncio
import io
from contextlib import redirect_stderr
from typing import Any, cast

import pytest
import typer

from support.cli import invoke
from support.fakes import faithful_to
from support.model_factories import make_catalog, make_connection
from support.refs import browse_ref, human_ref
from synology_apm_repo.cli.browse import ParsedRef, parse_ref_argument, reached, resolve_restorable
from synology_apm_repo.sdk import (
    BackupItemMatch,
    BackupView,
    BrowseView,
    DiskImageMatch,
    Elsewhere,
    Lack,
    OtherViewMatch,
    Page,
    Unavailable,
    VersionFrame,
    View,
    VolumePathMatch,
)
from synology_apm_repo.sdk.api import Catalog, CatalogFrame, Frame, RawFrame, Repository
from synology_apm_repo.sdk.dedup.repository import DedupRepo
from synology_apm_repo.sdk.storage.base import ObjectStore
from synology_apm_repo.sdk.storage.layout import RepoKind, RepositoryLayout
from synology_apm_repo.sdk.units.base import Node, RestorableUnit, UnitKind
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.unit_provider import UnitProvider
from unit.cli.listing_fakes import (
    FakeDedupRepo,
)

# -- parse_ref_argument -------------------------------------------------


def test_parse_ref_argument_bare_path_has_empty_segments() -> None:
    parsed = parse_ref_argument("/some/path", BrowseView())
    assert parsed == ParsedRef(fs_path="/some/path", node_ref=browse_ref("/some/path"))


def test_parse_ref_argument_splits_on_first_hash() -> None:
    parsed = parse_ref_argument("/some/path#Test-Workload-02/my-vm", BrowseView())
    assert parsed.fs_path == "/some/path"
    assert parsed.node_ref.segments == ("Test-Workload-02", "my-vm")


def test_parse_ref_argument_reads_the_ref_in_the_view_given() -> None:
    parsed = parse_ref_argument("/some/path#Test-Workload-02/my-vm", BackupView())
    assert parsed.node_ref.view == BackupView()


@pytest.mark.parametrize(
    ("ref", "message"),
    [
        ("/repo#%FF", "error: invalid percent-encoding in segment '%FF'"),
        ("/repo#@ver:1", "error: not a NodeRef ('@' must start '@cat:' or '@raw'): '/repo#@ver:1'"),
    ],
)
@pytest.mark.parametrize("command", ["ls", "tree", "cat"])
def test_a_ref_that_does_not_parse_is_a_cli_error(command: str, ref: str, message: str) -> None:
    result = invoke([command, ref], exit_code=1)
    assert result.stdout == ""
    assert result.stderr == f"{message}\n"


# -- Repository.locate() as the listing commands call it -------------------
#
# The human-ref walk itself is tested in tests/unit/sdk/test_api_repository.py;
# these tests cover a human ref and a raw ref landing on the frame the
# listing commands branch on.


def _fake_object_store() -> ObjectStore:
    return cast(ObjectStore, object())


@faithful_to(UnitProvider)
class _FakeProvider(UnitProvider):
    def __init__(self, root: Node, children_by_ref: dict[str, list[Node]]) -> None:
        self._root = root
        self._children_by_ref = children_by_ref

    def root(self) -> Node:
        return self._root

    async def children(self, node: Node, offset: int = 0, limit: int | None = None) -> Page:
        return Page(self._children_by_ref.get(str(node.ref), []))

    async def _open(self, node: Node) -> RestorableUnit:
        return cast(RestorableUnit, node)  # the node stands in for its unit: never read


def _repo_with(monkeypatch: pytest.MonkeyPatch, *, catalogs: list[Catalog] | None = None) -> Repository:
    layout = RepositoryLayout(kind=RepoKind.VAULT, repo_root="")
    repo = Repository(_fake_object_store(), layout, keys=None, key_verification=None)

    async def fake_catalogs() -> list[Catalog]:
        return catalogs or []

    monkeypatch.setattr(repo, "catalogs", fake_catalogs)
    return repo


async def test_locate_human_ref_stops_at_the_catalog_it_names(monkeypatch: pytest.MonkeyPatch) -> None:
    catalog = make_catalog(make_connection(), dedup_repo=cast(DedupRepo, FakeDedupRepo()))
    repo = _repo_with(monkeypatch, catalogs=[catalog])
    node_ref = human_ref("", "Source")
    frame = await repo.locate(node_ref)
    assert isinstance(frame, CatalogFrame)
    assert frame.catalog is catalog


async def test_locate_raw_ref_reaches_its_file_map_node(monkeypatch: pytest.MonkeyPatch) -> None:
    leaf = Node(ref=NodeRef.raw("", "some/path"), name="path", is_leaf=True)
    layout = RepositoryLayout(kind=RepoKind.VAULT, repo_root="")
    repo = Repository(_fake_object_store(), layout, keys=None, key_verification=None)
    file_map_provider = _FakeProvider(leaf, {})

    async def fake_file_map_tree() -> _FakeProvider:
        return file_map_provider

    monkeypatch.setattr(repo, "file_map_tree", fake_file_map_tree)
    node_ref = NodeRef.raw("", "some/path")
    frame = await repo.locate(node_ref)
    assert isinstance(frame, RawFrame)
    assert frame.node is leaf
    assert cast(Any, frame.provider) is file_map_provider


# -- resolve_restorable -------------------------------------------------


@faithful_to(Repository)
class _ResolvingRepo:
    """Locates every ref on ``node``, in a version of ``target_type``."""

    def __init__(self, node: Node, target_type: str) -> None:
        del target_type  # the item alone decides
        self._frame = RawFrame(cast(Any, object()), node)

    async def locate(self, ref: NodeRef) -> Frame:
        return self._frame


def _refused(node: Node, target_type: str, view: View) -> str:
    """``resolve_restorable``'s error output for ``node``, read in ``view``."""
    buf = io.StringIO()
    repo = cast(Any, _ResolvingRepo(node, target_type))
    with redirect_stderr(buf), pytest.raises(typer.Exit):
        asyncio.run(resolve_restorable(repo, NodeRef("", ("x",), view=view), ref="#x/y", hint="use `ls`"))
    return " ".join(buf.getvalue().split())


@pytest.mark.parametrize(("kind", "label"), [(UnitKind.SYMLINK, "symlink"), (UnitKind.SPECIAL, "special")])
def test_a_guest_link_or_device_is_not_a_file(kind: UnitKind, label: str) -> None:
    node = Node(
        ref=browse_ref("", "x"),
        name="y",
        is_leaf=True,
        kind=kind,
        access=Unavailable(Lack.NO_CONTENT),
    )
    assert _refused(node, "VM", BrowseView()) == f'error: "#x/y" names a {label}, not a file — use `ls`'


@pytest.mark.parametrize(("target_type", "view"), [("VM", BrowseView()), ("VM", BackupView()), ("FS", BrowseView())])
def test_a_folder_in_any_view_is_not_a_single_item(target_type: str, view: View) -> None:
    folder = Node(ref=browse_ref("", "x"), name="y", is_leaf=False)
    assert _refused(folder, target_type, view) == 'error: "#x/y" names a folder, not a single item — use `ls`'


# -- reached: a ref in the other view -------------------------------------


_VERSION = human_ref("repo", "Source", "my-vm", "2026-08-07 09:00")


_IMAGE = _VERSION.child("vm-1", "disk.img").in_view(BackupView())


@pytest.mark.parametrize(
    ("match", "expected"),
    [
        pytest.param(
            DiskImageMatch(_IMAGE, _VERSION, (_VERSION.child("Local Disk (C)"), _VERSION.child("Data (D)"))),
            '"repo#Source/my-vm/2026-08-07 09:00/vm-1/disk.img" is a disk image, a backup item: its volumes are '
            '"repo#Source/my-vm/2026-08-07 09:00/Local Disk (C)", "repo#Source/my-vm/2026-08-07 09:00/Data (D)"; '
            "add --no-browse to read the image itself",
            id="a_disk_image_names_its_volumes",
        ),
        pytest.param(
            DiskImageMatch(_IMAGE, _VERSION),
            '"repo#Source/my-vm/2026-08-07 09:00/vm-1/disk.img" is a disk image, a backup item: '
            "it holds no volume to browse; add --no-browse to read the image itself",
            id="a_disk_image_without_a_volume_says_so",
        ),
        pytest.param(
            BackupItemMatch(_VERSION.child("vm-1", "vm.vmx").in_view(BackupView()), _VERSION),
            '"repo#Source/my-vm/2026-08-07 09:00/vm-1/vm.vmx" is a backup item, not a place in the version\'s '
            'volumes; add --no-browse to read the backup\'s items, or list "repo#Source/my-vm/2026-08-07 09:00" '
            "for its volumes",
            id="another_backup_item_names_its_version",
        ),
        pytest.param(
            VolumePathMatch(_VERSION.child("Local Disk (C)", "Users"), _VERSION.in_view(BackupView())),
            '"repo#Source/my-vm/2026-08-07 09:00/Local Disk (C)/Users" names a place in the version\'s volumes, '
            "not a backup item; drop --no-browse",
            id="a_place_in_the_volumes_says_to_drop_no_browse",
        ),
    ],
)
def test_a_ref_in_the_other_view_says_which_option_reads_it(match: OtherViewMatch, expected: str) -> None:
    frame = VersionFrame(cast(Any, None), cast(Any, None), cast(Any, None), cast(Any, None), Elsewhere(match))
    buf = io.StringIO()
    with redirect_stderr(buf), pytest.raises(typer.Exit):
        reached(frame)
    assert " ".join(buf.getvalue().split()) == f"error: {expected}"
