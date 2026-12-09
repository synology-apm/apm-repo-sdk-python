"""Guest verification (``units/content/guestfs/_verify.py``) through ``VolumeTree.verify``
over the committed ``tiny_*`` disk images: fs-inspect's disk-set and volume reports, and
the disks and volumes that cannot be read, as ``Stage.DISK``/``VOLUME``/``GUEST_FILE``
findings."""

from __future__ import annotations

from collections.abc import Sequence
from types import SimpleNamespace
from typing import cast

import fs_inspect
import pytest

from support.disk_images import MemoryContent, image
from synology_apm_repo.sdk.errors import (
    DataCorruptError,
    DataMissingError,
    StorageBackendError,
    UnsupportedDataFormatError,
)
from synology_apm_repo.sdk.findings import Finding, Stage, Symptom
from synology_apm_repo.sdk.units.base import ContentSource, DiskProblem
from synology_apm_repo.sdk.units.content.guestfs._verify import _Labels, error_symptom, finding_symptom
from synology_apm_repo.sdk.units.device import DiskSlot
from synology_apm_repo.sdk.units.node_ref import NodeRef, RefKind
from synology_apm_repo.sdk.units.views import BrowseView
from synology_apm_repo.sdk.units.volumes_tree import VolumeTree

_VERSION = NodeRef("repo", ("cat:1", "wl:2", "ver:v1"), RefKind.CANONICAL, view=BrowseView())

#: What a finding of damage looks like.
_PROBLEMS = {Symptom.CORRUPTION, Symptom.MISMATCH, Symptom.DATA_MISSING}
#: Where a guest finding can be.
_GUEST_STAGES = {Stage.DISK, Stage.VOLUME, Stage.GUEST_FILE}


def test_a_finding_without_a_site_is_the_disks_or_its_volumes() -> None:
    assert _Labels.stage(None, None) is Stage.DISK
    assert _Labels.stage(None, 3) is Stage.VOLUME


async def _verify(*contents: ContentSource | DiskProblem, data: bool = False) -> list[Finding]:
    async def slots() -> Sequence[DiskSlot]:
        return []

    async def disks() -> Sequence[ContentSource | DiskProblem]:
        return contents

    tree = VolumeTree(_VERSION, slots, disks)
    try:
        return await tree.verify(where="vm/v1", data=data)
    finally:
        await tree.close()


@pytest.mark.parametrize("data", [False, True])
async def test_an_intact_volume_has_no_damage_found(data: bool) -> None:
    findings = await _verify(MemoryContent(image("tiny_ext4.raw.tar.gz")), data=data)

    assert all(f.stage in _GUEST_STAGES and f.symptom not in _PROBLEMS for f in findings)
    assert all(f.path.startswith("vm/v1") for f in findings)


async def test_a_disk_whose_data_is_missing_is_a_finding_of_its_own() -> None:
    findings = await _verify(DiskProblem.DATA_MISSING)

    assert findings == [Finding(Stage.DISK, Symptom.DATA_MISSING, "vm/v1/disk 0", "disk unreadable: data_missing")]


def _finding(outcome: fs_inspect.Outcome, kind: fs_inspect.FindingKind) -> fs_inspect.Finding:
    return cast(fs_inspect.Finding, SimpleNamespace(outcome=outcome, kind=kind))


@pytest.mark.parametrize(
    ("outcome", "kind", "symptom"),
    [
        (fs_inspect.Outcome.DAMAGED, fs_inspect.FindingKind.MISMATCH, Symptom.MISMATCH),
        (fs_inspect.Outcome.DAMAGED, fs_inspect.FindingKind.UNREADABLE, Symptom.CORRUPTION),
        (fs_inspect.Outcome.DAMAGED, fs_inspect.FindingKind.COPIES_DIFFER, Symptom.CORRUPTION),
        (fs_inspect.Outcome.RECOVERED, fs_inspect.FindingKind.MISMATCH, Symptom.RECOVERED),
        (fs_inspect.Outcome.UNKNOWN, fs_inspect.FindingKind.UNSUPPORTED, Symptom.UNVERIFIED),
    ],
)
def test_a_findings_outcome_says_whether_anything_is_lost(
    outcome: fs_inspect.Outcome, kind: fs_inspect.FindingKind, symptom: Symptom
) -> None:
    assert finding_symptom(_finding(outcome, kind)) is symptom


@pytest.mark.parametrize(
    ("error", "symptom"),
    [
        (DataMissingError("gone"), Symptom.DATA_MISSING),
        (DataCorruptError("bad"), Symptom.CORRUPTION),
        (UnsupportedDataFormatError("odd"), Symptom.UNVERIFIED),
    ],
)
def test_an_error_reading_a_structure_is_a_symptom(error: Exception, symptom: Symptom) -> None:
    assert error_symptom(error) is symptom


def test_a_storage_failure_says_nothing_about_the_guest_and_is_raised() -> None:
    with pytest.raises(StorageBackendError, match="timeout"):
        error_symptom(StorageBackendError("timeout"))
