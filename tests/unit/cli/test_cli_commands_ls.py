"""Unit tests for ``synology_apm_repo.cli.commands.ls``: the rows for each
frame ``Repository.locate`` can land on, the ids and refs ``--ref``/``--verbose``
add, each row's ``Node.access`` and a folder's notes.
The replay tests in ``tests/integration/cli/test_cli_commands_ls.py`` reach neither
the catalog/workload levels nor a cloud-sync placeholder file."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest
from inline_snapshot import snapshot

from support.cli import invoke
from support.model_factories import (
    make_connection,
    make_version,
    make_workload,
)
from support.refs import browse_ref
from synology_apm_repo.sdk.api import CatalogFrame, RawFrame, RootFrame, WorkloadFrame
from synology_apm_repo.sdk.units.base import (
    DiskImage,
    DiskProblem,
    DiskUnreadable,
    Firmware,
    GuestInfo,
    GuestOs,
    Lack,
    Link,
    MissingObjects,
    Node,
    NoFileSystems,
    Readability,
    Unavailable,
    UnitKind,
    Unreadable,
    VolumeContainer,
    VolumeFacts,
    VolumeReadable,
)
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.views import BackupView
from unit.cli.listing_fakes import (
    DiskVersionViews,
    FakeCatalog,
    FakeRepo,
    FlatProvider,
    located_in,
    patch_walked_frame,
)


def _stdout(result: Any) -> str:
    """The command's stdout, after checking it succeeded and printed nothing on stderr."""
    assert result.exit_code == 0, result.output
    assert result.stderr == ""
    return str(result.stdout)


def test_ls_at_root_level_lists_the_catalogs(monkeypatch: pytest.MonkeyPatch) -> None:
    repo = FakeRepo(catalogs=[FakeCatalog(make_connection(connection_config_id=3))])
    patch_walked_frame(monkeypatch, RootFrame(), repo)

    assert _stdout(invoke(["ls", "/some/path"], exit_code=None)) == "Source\n"


def test_ls_at_connection_level_lists_workloads(monkeypatch: pytest.MonkeyPatch) -> None:
    workloads = [make_workload(workload_id=1, display_name="alpha"), make_workload(workload_id=2, display_name="beta")]
    catalog = FakeCatalog(make_connection(), workloads=workloads)
    patch_walked_frame(monkeypatch, CatalogFrame(catalog))

    assert _stdout(invoke(["ls", "/some/path#Source"], exit_code=None)) == "alpha\nbeta\n"


def test_ls_at_workload_level_lists_versions(monkeypatch: pytest.MonkeyPatch) -> None:
    versions = [
        make_version(version_id=1, display_name="2026-01-01 00:00"),
        make_version(version_id=2, display_name="2026-01-02 00:00"),
    ]
    catalog = FakeCatalog(make_connection(), versions=versions)
    patch_walked_frame(monkeypatch, WorkloadFrame(catalog, make_workload()))

    assert (
        _stdout(invoke(["ls", "/some/path#Source/Workload"], exit_code=None)) == "2026-01-01 00:00\n2026-01-02 00:00\n"
    )


def test_ls_renders_a_bracketed_display_name_literally_not_as_rich_markup(monkeypatch: pytest.MonkeyPatch) -> None:
    # A workload name Rich would otherwise parse as a markup tag and
    # silently drop must render in full, byte-for-byte.
    workloads = [make_workload(workload_id=1, display_name="[limitation] deep_hierarchy")]
    catalog = FakeCatalog(make_connection(), workloads=workloads)
    patch_walked_frame(monkeypatch, CatalogFrame(catalog))

    assert _stdout(invoke(["ls", "/some/path#Source"], exit_code=None)) == "[limitation] deep_hierarchy\n"


def test_ls_without_verbose_or_ref_omits_stable_id(monkeypatch: pytest.MonkeyPatch) -> None:
    versions = [make_version(version_id=7, display_name="2026-01-01 00:00")]
    catalog = FakeCatalog(make_connection(), versions=versions)
    patch_walked_frame(monkeypatch, WorkloadFrame(catalog, make_workload()))

    assert _stdout(invoke(["ls", "/some/path#Source/Workload"], exit_code=None)) == "2026-01-01 00:00\n"


# -- ls --ref / --verbose: the stable ids and canonical refs they add ----------


@pytest.mark.parametrize("flags", [["--verbose", "ls"], ["ls", "--ref"]], ids=["verbose", "ref"])
class TestStableIds:
    """``--verbose`` and ``ls --ref`` both add the internal id (``catalog_id``/``workload_id``/``version_id``)."""

    def test_at_root_and_connection_level(self, monkeypatch: pytest.MonkeyPatch, flags: list[str]) -> None:
        catalog = FakeCatalog(
            make_connection(connection_config_id=3),
            workloads=[
                make_workload(workload_id=5, display_name="alpha"),
                make_workload(workload_id=2, display_name="beta"),
            ],
        )
        repo = FakeRepo(catalogs=[catalog])

        patch_walked_frame(monkeypatch, RootFrame(), repo)
        # catalog_id falls back to connection_config_id (no repo_id on the fake)
        assert _stdout(invoke([*flags, "/some/path"], exit_code=None)) == "Source  id=3\n"

        patch_walked_frame(monkeypatch, CatalogFrame(catalog), repo)
        assert _stdout(invoke([*flags, "/some/path#Source"], exit_code=None)) == "alpha  id=5\nbeta  id=2\n"

    def test_at_workload_level(self, monkeypatch: pytest.MonkeyPatch, flags: list[str]) -> None:
        catalog = FakeCatalog(make_connection(), versions=[make_version(version_id=7, display_name="2026-01-01 00:00")])
        patch_walked_frame(monkeypatch, WorkloadFrame(catalog, make_workload()))

        assert _stdout(invoke([*flags, "/some/path#Source/Workload"], exit_code=None)) == "2026-01-01 00:00  id=7\n"


def test_ls_json_carries_the_id_only_with_ref_or_verbose(monkeypatch: pytest.MonkeyPatch) -> None:
    catalog = FakeCatalog(make_connection(), versions=[make_version(version_id=7, display_name="2026-01-01 00:00")])
    patch_walked_frame(monkeypatch, WorkloadFrame(catalog, make_workload()))
    row = {"name": "2026-01-01 00:00", "kind": "version", "size": None}

    assert json.loads(_stdout(invoke(["--json", "ls", "/p#Source/Workload"], exit_code=None)))["entries"] == [row]
    assert json.loads(_stdout(invoke(["--json", "ls", "/p#Source/Workload", "--ref"], exit_code=None)))["entries"] == [
        {**row, "id": 7}
    ]


def test_ls_ref_adds_each_items_canonical_ref_in_human_and_json_output(monkeypatch: pytest.MonkeyPatch) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    children = [
        Node(ref=browse_ref("repo", "ver", "a.txt"), name="a.txt", is_leaf=True, size=1),
        Node(ref=browse_ref("repo", "ver", "d"), name="d", is_leaf=False),
    ]
    provider = FlatProvider(root_node, children)
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), root_node))

    assert _stdout(invoke(["ls", "/p#ver", "--ref"], exit_code=None)) == "a.txt (1 B)  /p#ver/a.txt\nd  /p#ver/d\n"
    assert json.loads(_stdout(invoke(["--json", "ls", "/p#ver", "--ref"], exit_code=None)))["entries"] == [
        {"name": "a.txt", "kind": "item", "size": 1, "ref": "/p#ver/a.txt", "access": {"state": "readable"}},
        {"name": "d", "kind": "folder", "size": None, "ref": "/p#ver/d", "access": {"state": "readable"}},
    ]
    assert _stdout(invoke(["ls", "/p#ver"], exit_code=None)) == "a.txt (1 B)\nd\n"


def test_ls_ref_on_a_single_item_shows_just_that_item(monkeypatch: pytest.MonkeyPatch) -> None:
    item = Node(ref=browse_ref("repo", "ver", "a.txt"), name="a.txt", is_leaf=True, size=1)
    provider = FlatProvider(item, [])
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), item))

    assert _stdout(invoke(["ls", "/p#ver/a.txt", "--ref"], exit_code=None)) == "a.txt (1 B)  /p#ver/a.txt\n"


@pytest.mark.parametrize("flag", ["-q", "--quiet"])
def test_quiet_leaves_a_listing_alone(monkeypatch: pytest.MonkeyPatch, flag: str) -> None:
    """``--quiet`` only drops success confirmations; a command's primary report stays."""
    catalog = FakeCatalog(make_connection(), workloads=[make_workload(workload_id=1, display_name="alpha")])
    patch_walked_frame(monkeypatch, CatalogFrame(catalog))

    assert _stdout(invoke([flag, "ls", "/some/path#Source"], exit_code=None)) == "alpha\n"


def test_ls_of_an_empty_folder_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    provider = FlatProvider(root_node, [])
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), root_node))

    assert _stdout(invoke(["ls", "/p#ver"], exit_code=None)) == "(empty)\n"


# -- per-row markers: Node.access, and a folder's notes ------------------------


def test_ls_shows_the_cloud_file_icon_in_human_and_json_output(monkeypatch: pytest.MonkeyPatch) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    normal_child = Node(ref=browse_ref("repo", "ver", "normal.txt"), name="normal.txt", is_leaf=True, size=1)
    cloud_child = Node(
        ref=browse_ref("repo", "ver", "cloud.txt"),
        name="cloud.txt",
        is_leaf=True,
        size=1,
        access=Unavailable(Lack.CLOUD_ONLY),
    )
    provider = FlatProvider(root_node, [normal_child, cloud_child])
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), root_node))

    assert _stdout(invoke(["ls", "/some/path#ver"], exit_code=None)) == "normal.txt (1 B)\ncloud.txt (1 B) ☁\n"

    json_result = invoke(["--json", "ls", "/some/path#ver"])
    rows_by_name = {row["name"]: row for row in json.loads(json_result.output)["entries"]}
    assert rows_by_name["normal.txt"]["access"] == {"state": "readable"}
    assert rows_by_name["cloud.txt"]["access"] == {"state": "unavailable", "why": "cloud_only"}


def test_ls_shows_the_encrypted_icon_in_human_and_json_output(monkeypatch: pytest.MonkeyPatch) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    encrypted_child = Node(
        ref=browse_ref("repo", "ver", "secret.docx"),
        name="secret.docx",
        is_leaf=True,
        size=1,
        access=Unavailable(Lack.ENCRYPTED),
    )
    provider = FlatProvider(root_node, [encrypted_child])
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), root_node))

    assert _stdout(invoke(["ls", "/some/path#ver"], exit_code=None)) == "secret.docx (1 B) 🔒\n"

    json_result = invoke(["--json", "ls", "/some/path#ver"])
    rows_by_name = {row["name"]: row for row in json.loads(json_result.output)["entries"]}
    assert rows_by_name["secret.docx"]["access"] == {"state": "unavailable", "why": "encrypted"}


_DISK_1 = DiskImage("Disk 1", NodeRef("repo", ("ver", "pcps-disk:1"), view=BackupView()))
_DISK_2 = DiskImage("Disk 2", NodeRef("repo", ("ver", "pcps-disk:2"), view=BackupView()))


def test_ls_shows_a_volumes_file_system_and_whether_it_reads_and_a_links_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    volume = Node(
        ref=browse_ref("repo", "ver", "p2"),
        name="System",
        is_leaf=False,
        of=VolumeFacts(key="p2", fs="ntfs", disks=(_DISK_1,)),
    )
    recovery = Node(
        ref=browse_ref("repo", "ver", "p3"),
        name="Recovery",
        is_leaf=False,
        of=VolumeFacts(key="p3", fs="ntfs", disks=(_DISK_1,)),
    )
    degraded = Node(
        ref=browse_ref("repo", "ver", "md0"),
        name="md0",
        is_leaf=False,
        of=VolumeFacts(
            key="md0",
            state=VolumeReadable(Readability.DEGRADED),
            fs="ext4",
            disks=(_DISK_1, _DISK_2),
            container=VolumeContainer("md", "md0"),
        ),
    )
    unreadable = Node(
        ref=browse_ref("repo", "ver", "p5"),
        name="Data",
        is_leaf=True,
        access=Unavailable(Unreadable.ENCRYPTED),
        of=VolumeFacts(key="p5", state=Unreadable.ENCRYPTED, fs="ntfs", disks=(_DISK_2,)),
    )
    link = Node(
        ref=browse_ref("repo", "ver", "latest"),
        name="latest",
        is_leaf=True,
        kind=UnitKind.SYMLINK,
        of=Link("v2/app"),
    )
    notes = (DiskUnreadable(_DISK_2, DiskProblem.DAMAGED),)
    provider = FlatProvider(root_node, [volume, recovery, degraded, unreadable, link], notes)
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), root_node))

    assert _stdout(invoke(["ls", "/some/path#ver"], exit_code=None)) == snapshot("""\
System  ntfs
Recovery  ntfs
md0  ext4, degraded (a member disk is missing; no redundancy left)
Data  ntfs, cannot be read: it is encrypted (BitLocker, LUKS, FileVault) and is \n\
not decrypted
latest  -> v2/app
⚠ Disk 2: its volumes cannot be listed: its stored structures are damaged
""")

    verbose = invoke(["--verbose", "ls", "/some/path#ver"]).stdout
    assert verbose == snapshot("""\
System  ntfs, on Disk 1  /some/path#ver/p2
Recovery  ntfs, on Disk 1  /some/path#ver/p3
md0  ext4, degraded (a member disk is missing; no redundancy left), on Disk 1, \n\
Disk 2, in md0 (md)  /some/path#ver/md0
Data  ntfs, cannot be read: it is encrypted (BitLocker, LUKS, FileVault) and is \n\
not decrypted, on Disk 2  /some/path#ver/p5
latest  -> v2/app  /some/path#ver/latest
⚠ Disk 2: its volumes cannot be listed: its stored structures are damaged
""")

    assert json.loads(invoke(["--json", "ls", "/some/path#ver"]).output) == snapshot(
        {
            "entries": [
                {
                    "name": "System",
                    "kind": "folder",
                    "size": None,
                    "access": {"state": "readable"},
                    "volume": {
                        "key": "p2",
                        "state": {"state": "readable", "readability": "full"},
                        "fs": "ntfs",
                        "disks": [{"name": "Disk 1"}],
                    },
                },
                {
                    "name": "Recovery",
                    "kind": "folder",
                    "size": None,
                    "access": {"state": "readable"},
                    "volume": {
                        "key": "p3",
                        "state": {"state": "readable", "readability": "full"},
                        "fs": "ntfs",
                        "disks": [{"name": "Disk 1"}],
                    },
                },
                {
                    "name": "md0",
                    "kind": "folder",
                    "size": None,
                    "access": {"state": "readable"},
                    "volume": {
                        "key": "md0",
                        "state": {"state": "readable", "readability": "degraded"},
                        "fs": "ext4",
                        "disks": [{"name": "Disk 1"}, {"name": "Disk 2"}],
                        "container": {"kind": "md", "name": "md0"},
                    },
                },
                {
                    "name": "Data",
                    "kind": "item",
                    "size": None,
                    "access": {"state": "unavailable", "why": "encrypted"},
                    "volume": {
                        "key": "p5",
                        "state": {"state": "unreadable", "why": "encrypted"},
                        "fs": "ntfs",
                        "disks": [{"name": "Disk 2"}],
                    },
                },
                {
                    "name": "latest",
                    "kind": "symlink",
                    "size": None,
                    "access": {"state": "readable"},
                    "link_target": "v2/app",
                },
            ],
            "notes": [{"kind": "disk_unreadable", "disk": {"name": "Disk 2"}, "problem": "damaged"}],
        }
    )


def test_ls_json_of_a_versions_volumes_asks_nothing_of_its_disks_or_volumes(monkeypatch: pytest.MonkeyPatch) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    volume = Node(
        ref=browse_ref("repo", "ver", "p2"),
        name="System",
        is_leaf=False,
        of=VolumeFacts(key="p2", fs="ntfs", disks=(_DISK_1,)),
    )
    provider = FlatProvider(root_node, [volume])
    views = DiskVersionViews(provider, GuestInfo((GuestOs.WINDOWS,), Firmware.UEFI, (), {}, None))
    patch_walked_frame(monkeypatch, located_in(views, root_node))

    assert json.loads(invoke(["--json", "ls", "/some/path#ver"]).output) == snapshot(
        {
            "entries": [
                {
                    "name": "System",
                    "kind": "folder",
                    "size": None,
                    "access": {"state": "readable"},
                    "volume": {
                        "key": "p2",
                        "state": {"state": "readable", "readability": "full"},
                        "fs": "ntfs",
                        "disks": [{"name": "Disk 1"}],
                    },
                }
            ],
            "notes": [],
        }
    )
    assert views.guest_calls == 0


def test_ls_lists_a_folders_notes_after_its_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    normal_child = Node(ref=browse_ref("repo", "ver", "normal.txt"), name="normal.txt", is_leaf=True, size=1)
    provider = FlatProvider(root_node, [normal_child], (MissingObjects(2),))
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), root_node))

    assert _stdout(invoke(["ls", "/some/path#ver"], exit_code=None)) == snapshot("""\
normal.txt (1 B)
⚠ 2 registered objects of this version are not in the current data and not \n\
listed
""")
    assert json.loads(invoke(["--json", "ls", "/some/path#ver"]).output)["notes"] == snapshot(
        [{"kind": "missing_objects", "count": 2}]
    )


def test_ls_of_a_folder_with_only_notes_lists_them(monkeypatch: pytest.MonkeyPatch) -> None:
    root_node = Node(ref=browse_ref("repo", "ver"), name="root", is_leaf=False)
    provider = FlatProvider(root_node, [], (NoFileSystems(),))
    patch_walked_frame(monkeypatch, RawFrame(cast(Any, provider), root_node))

    assert _stdout(invoke(["ls", "/some/path#ver"], exit_code=None)) == snapshot("""\
⚠ no file system was found on this version's disks; each disk image is still in \n\
the version's backup items as a whole
""")
