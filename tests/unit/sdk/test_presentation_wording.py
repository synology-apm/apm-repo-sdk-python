"""Unit tests for ``synology_apm_repo.sdk.presentation.wording``."""

from __future__ import annotations

import pytest

from support.refs import browse_ref
from synology_apm_repo.sdk.export import MetadataFacet
from synology_apm_repo.sdk.presentation.wording import (
    access_suffix,
    disk_problem_text,
    disk_usage_text,
    guest_unknown_text,
    incomplete_text,
    mount_text,
    note_text,
    skipped_metadata_text,
    unavailable_text,
    unreadable_text,
    volume_lines,
    volume_state_text,
)
from synology_apm_repo.sdk.units.base import (
    READABLE,
    ChatNaming,
    DiskImage,
    DiskProblem,
    DiskUnreadable,
    FolderNote,
    GuestMount,
    IndexUnreadable,
    Lack,
    MissingFragments,
    MissingObjects,
    MountBy,
    NoFileSystems,
    RawChatId,
    Readability,
    SkippedMetadata,
    Unavailable,
    Unreadable,
    VolumeContainer,
    VolumeFacts,
    VolumeReadable,
)
from synology_apm_repo.sdk.units.tree_query import DiskUsage


def test_every_reason_has_its_own_text() -> None:
    assert len({unreadable_text(why) for why in Unreadable}) == len(Unreadable)
    assert len({disk_problem_text(problem) for problem in DiskProblem}) == len(DiskProblem)
    assert len({unavailable_text(Unavailable(lack)) for lack in Lack}) == len(Lack)


def test_an_unreadable_volume_says_its_file_system_cannot_be_read_and_why() -> None:
    text = unavailable_text(Unavailable(Unreadable.ENCRYPTED))
    assert text == f"its file system cannot be read: {unreadable_text(Unreadable.ENCRYPTED)}"


def test_incomplete_text_says_what_is_missing() -> None:
    assert incomplete_text(MissingFragments(missing=2, total=5)).startswith("2 of 5 parts")
    assert "raw chat ids" in incomplete_text(RawChatId(ChatNaming.NO_NAMES))
    assert "no topic" in incomplete_text(RawChatId(ChatNaming.NO_TOPIC))


_DISK = DiskImage("disk0.vmdk", browse_ref("repo", "disk0.vmdk"))


@pytest.mark.parametrize(
    ("note", "expected"),
    [
        pytest.param(
            DiskUnreadable(_DISK, DiskProblem.DAMAGED),
            "disk0.vmdk: its volumes cannot be listed: its stored structures are damaged",
            id="disk_unreadable",
        ),
        pytest.param(NoFileSystems(), "no file system was found", id="no_file_systems"),
        pytest.param(MissingObjects(1), "1 registered object of this version is not", id="missing_object"),
        pytest.param(MissingObjects(3), "3 registered objects of this version are not", id="missing_objects"),
        pytest.param(IndexUnreadable(), "index of backed-up objects could not be read", id="index_unreadable"),
    ],
)
def test_note_text_says_what_a_folder_leaves_out(note: FolderNote, expected: str) -> None:
    assert expected in note_text(note)


def test_a_volume_states_only_what_is_worth_saying() -> None:
    assert volume_state_text(VolumeFacts(key="p1")) is None
    assert volume_state_text(VolumeFacts(key="p1", state=VolumeReadable(Readability.DEGRADED))) == (
        "degraded (a member disk is missing; no redundancy left)"
    )
    assert volume_state_text(VolumeFacts(key="p1", state=Unreadable.ENCRYPTED)) == (
        f"cannot be read: {unreadable_text(Unreadable.ENCRYPTED)}"
    )


def test_volume_lines_list_the_facts_that_apply_in_order() -> None:
    facts = VolumeFacts(
        key="p1",
        state=Unreadable.DAMAGED,
        fs="ntfs",
        label="System",
        disks=(_DISK,),
        container=VolumeContainer("lvm", "vg0"),
    )
    assert volume_lines(facts) == [
        ("file system", "ntfs"),
        ("label", "System"),
        ("state", f"cannot be read: {unreadable_text(Unreadable.DAMAGED)}"),
        ("on", "disk0.vmdk"),
        ("in", "vg0 (lvm)"),
    ]
    assert volume_lines(VolumeFacts(key="p1")) == []


def test_a_mount_says_where_and_whether_a_system_claims_it() -> None:
    assert mount_text(GuestMount("C:")) == "C:"
    assert mount_text(GuestMount("/tank", MountBy.UNCLAIMED)) == "/tank (no system claims it)"
    assert guest_unknown_text(Unreadable.DATA_MISSING) == (
        "the guest system is not known (data it needs is not in this repository copy); no mount point is shown"
    )


def test_access_suffix_shows_the_icon_of_what_a_leaf_lacks() -> None:
    assert access_suffix(READABLE) == ""
    assert access_suffix(Unavailable(Lack.CLOUD_ONLY)) == " ☁"
    assert access_suffix(Unavailable(Lack.ENCRYPTED)) == " 🔒"
    assert access_suffix(Unavailable(Lack.NO_CONTENT)) == ""


@pytest.mark.parametrize(
    ("usage", "text"),
    [
        (DiskUsage(), "0 B in 0 files and 0 folders, 0 B of it data"),
        (DiskUsage(bytes=1536, allocated=512, files=1, dirs=1), "1.5 KiB in 1 file and 1 folder, 512 B of it data"),
    ],
)
def test_disk_usage_text_says_what_a_folder_holds(usage: DiskUsage, text: str) -> None:
    assert disk_usage_text(usage) == text


@pytest.mark.parametrize(
    ("skipped", "text"),
    [
        (SkippedMetadata(MetadataFacet.MODE, "refused"), "its permissions not written: refused"),
        (
            SkippedMetadata(MetadataFacet.STREAMS, "unsupported", "Zone.Identifier"),
            ('its stream "Zone.Identifier" not written: unsupported'),
        ),
        (SkippedMetadata(None, "the volume is gone"), "its metadata not written: the volume is gone"),
    ],
)
def test_skipped_metadata_text_says_what_was_not_written_and_why(skipped: SkippedMetadata, text: str) -> None:
    assert skipped_metadata_text(skipped.facet, skipped.stream, skipped.reason) == text
