"""Unit tests for ``core/unit/detail.py`` -- what the detail pane shows,
derived purely from ``UnitModel``."""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime

import pytest

from support.refs import browse_ref
from synology_apm_repo.browser.core.unit.detail import DetailView, detail_view, header_text
from synology_apm_repo.browser.core.unit.model import (
    DetailError,
    DetailIdle,
    DetailLoading,
    DetailState,
    GuestMounts,
    UnitModel,
)
from synology_apm_repo.sdk import BackupView
from synology_apm_repo.sdk.units.base import (
    DiskImage,
    GuestMount,
    Lack,
    Link,
    MissingFragments,
    MountBy,
    Node,
    NodeRole,
    Readability,
    Unavailable,
    UnitKind,
    Unreadable,
    VolumeContainer,
    VolumeFacts,
    VolumeReadable,
)
from synology_apm_repo.sdk.units.node_ref import NodeRef


def _leaf(name: str = "item", **kwargs: object) -> Node:
    return Node(ref=browse_ref("repo", "root", name), name=name, is_leaf=True, **kwargs)  # type: ignore[arg-type]


def test_header_text_includes_kind_size_and_modified() -> None:
    node = _leaf("report.pdf", kind=UnitKind.FILE, size=1024, mtime=datetime(2024, 1, 1, tzinfo=UTC))

    text = header_text(node, verbose=False)

    assert "report.pdf" in text
    assert "kind: file" in text
    assert "size: 1.0 KiB" in text
    assert "modified: 2024-01-01" in text
    assert "ref:" not in text


def test_header_text_shows_the_fallback_label_for_a_kindless_node() -> None:
    assert "kind: item" in header_text(_leaf("item"), verbose=False)


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        (
            {"access": Unavailable(Lack.CLOUD_ONLY)},
            "a cloud file not downloaded when it was backed up; its content is not in this backup",
        ),
        ({"access": Unavailable(Lack.ENCRYPTED)}, "encrypted by the guest system; its content cannot be read"),
        ({"access": Unavailable(Lack.NO_CONTENT)}, "it has no content"),
    ],
)
def test_header_text_says_why_a_files_content_cannot_be_read(changes: dict[str, object], reason: str) -> None:
    node = _leaf("placeholder.docx", size=2048, **changes)

    assert f"size: 2.0 KiB — {reason}" in header_text(node, verbose=False)


def test_header_text_keeps_a_readable_files_size_line_plain() -> None:
    assert "size: 2.0 KiB" in header_text(_leaf("a.docx", size=2048), verbose=False).splitlines()


def test_header_text_escapes_markup_in_a_backed_up_name() -> None:
    assert "[b]\\[x][/b]" in header_text(_leaf("[x]"), verbose=False)


def test_header_text_says_what_a_node_is_missing_outside_verbose_too() -> None:
    node = _leaf("disk.img", incomplete=MissingFragments(1, 2))

    assert (
        "incomplete: 1 of 2 parts of this disk are missing from the backup; they read as zeros"
        in header_text(node, verbose=False).splitlines()
    )


def test_header_text_shows_a_name_with_control_characters_visibly() -> None:
    assert "[b]a\\u{1b}b[/b]" in header_text(_leaf("a\x1bb"), verbose=False)


def test_header_text_shows_a_guest_volumes_file_system_mount_and_that_it_is_degraded() -> None:
    node = Node(
        ref=browse_ref("repo", "ver", "p2"),
        name="System",
        is_leaf=False,
        of=VolumeFacts(
            key="p2",
            state=VolumeReadable(Readability.DEGRADED),
            fs="ntfs",
            label="[sys]",
        ),
    )

    assert header_text(node, verbose=False, mount=("mounted at", "C:")).splitlines() == [
        "[b]System[/b]",
        "kind: folder",
        "file system: ntfs",
        "label: \\[sys]",
        "mounted at: C:",
        "state: degraded (a member disk is missing; no redundancy left)",
    ]


def test_header_text_shows_the_disk_images_and_container_a_volume_is_on() -> None:
    disks = tuple(DiskImage(f"Disk {n}", NodeRef("repo", ("ver", f"disk:{n}"), view=BackupView())) for n in (1, 2))
    node = Node(
        ref=browse_ref("repo", "ver", "home"),
        name="home",
        is_leaf=False,
        of=VolumeFacts(key="home", fs="ext4", disks=disks, container=VolumeContainer("lvm", "[vg0]")),
    )

    assert header_text(node, verbose=False).splitlines()[1:] == [
        "kind: folder",
        "file system: ext4",
        "on: Disk 1, Disk 2",
        "in: \\[vg0] (lvm)",
    ]


def test_header_text_shows_why_a_guest_volume_cannot_be_read() -> None:
    node = Node(
        ref=browse_ref("repo", "ver", "p3"),
        name="Data",
        is_leaf=True,
        access=Unavailable(Unreadable.ENCRYPTED),
        of=VolumeFacts(key="p3", state=Unreadable.ENCRYPTED, fs="ntfs"),
    )

    assert header_text(node, verbose=False).splitlines()[1:] == [
        "kind: item",
        "file system: ntfs",
        "state: cannot be read: it is encrypted (BitLocker, LUKS, FileVault) and is not decrypted",
    ]


def test_header_text_shows_a_symlinks_target_but_nothing_of_a_readable_volume() -> None:
    link = _leaf("latest", kind=UnitKind.SYMLINK, of=Link("v2/app"))
    volume = Node(ref=browse_ref("repo", "v"), name="v", is_leaf=False, of=VolumeFacts(key="v"))

    assert "target: v2/app" in header_text(link, verbose=False)
    assert header_text(volume, verbose=False).splitlines()[1:] == ["kind: folder"]


def test_header_text_appends_ref_and_attrs_only_in_verbose_mode() -> None:
    node = _leaf("item", details={"custom": "value"})

    text = header_text(node, verbose=True)

    assert f"ref: {node.ref}" in text
    assert "custom: value" in text
    assert "custom" not in header_text(node, verbose=False)


def test_header_text_is_empty_for_a_content_only_node_outside_verbose() -> None:
    assert header_text(_leaf("mail-1", kind=UnitKind.MAIL), verbose=False) == ""


def test_header_text_shows_only_ref_and_attrs_for_a_content_only_node_in_verbose() -> None:
    node = _leaf("mail-1", kind=UnitKind.MAIL, details={"sender": "a@example.com"})

    text = header_text(node, verbose=True)

    assert text == f"ref: {node.ref}\nsender: a@example.com"


def test_detail_view_of_a_fresh_model_is_empty() -> None:
    assert detail_view(UnitModel()) == DetailView(node=None, body=DetailIdle(), verbose=False)


def test_detail_view_carries_the_selected_node_body_and_verbose_flag() -> None:
    node = _leaf("a")
    model = UnitModel(detail=DetailState(node=node, body=DetailLoading()), verbose=True)

    assert detail_view(model) == DetailView(node=node, body=DetailLoading(), verbose=True)


def test_a_root_load_error_takes_the_pane_over() -> None:
    model = UnitModel(root_error="boom", detail=DetailState(node=_leaf("a"), body=DetailIdle()))

    assert detail_view(model) == DetailView(node=None, body=DetailError("boom"), verbose=False)


def test_only_a_list_overview_group_is_wide() -> None:
    overview = Node(ref=browse_ref("repo", "list"), name="L", is_leaf=False, role=NodeRole.LIST_OVERVIEW)
    folder = Node(ref=browse_ref("repo", "dir"), name="d", is_leaf=False)

    assert DetailView(node=overview, body=DetailIdle(), verbose=False).wide
    assert not DetailView(node=folder, body=DetailIdle(), verbose=False).wide
    assert not DetailView(node=_leaf("a"), body=DetailIdle(), verbose=False).wide
    assert not DetailView(node=None, body=DetailIdle(), verbose=False).wide


def test_verbose_details_show_a_tuple_as_a_comma_separated_list() -> None:
    node = _leaf("mail", details={"labels": ("Inbox", "Projects"), "nested": (1, ("a", "b"))})

    lines = header_text(node, verbose=True).splitlines()

    assert "labels: Inbox, Projects" in lines
    assert "nested: 1, a, b" in lines


def test_detail_view_says_where_the_guest_mounts_a_volume_once_read() -> None:
    volume = Node(ref=browse_ref("repo", "ver", "p2"), name="System", is_leaf=False, of=VolumeFacts(key="p2"))
    other = Node(ref=browse_ref("repo", "ver", "p3"), name="Data", is_leaf=False, of=VolumeFacts(key="p3"))
    selected = UnitModel(detail=DetailState(node=volume, body=DetailIdle()))
    assert detail_view(selected).mount is None, "not read yet"
    mounts = {"p2": GuestMount("/tank", MountBy.UNCLAIMED)}
    model = dataclasses.replace(selected, guest=GuestMounts(mounts))
    assert detail_view(model).mount == ("mounted at", "/tank (no system claims it)")
    model = dataclasses.replace(model, detail=DetailState(node=other, body=DetailIdle()))
    assert detail_view(model).mount is None, "a volume no system mounts"
    model = dataclasses.replace(model, guest=GuestMounts({}, "the guest system is not known"))
    assert detail_view(model).mount == ("mount", "the guest system is not known")
    leaf = dataclasses.replace(model, detail=DetailState(node=_leaf(), body=DetailIdle()))
    assert detail_view(leaf).mount is None, "not a volume"
