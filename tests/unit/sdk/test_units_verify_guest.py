"""Unit tests for ``synology_apm_repo.sdk.units.verify_guest``: every disk version's
guest verified in turn, its findings given the version's ref, an error opening its
disks a finding of its own unless the repository failed to serve them, and progress
ending at ``done == total``."""

from __future__ import annotations

from collections.abc import Sequence
from types import SimpleNamespace, TracebackType
from typing import Any, Self, cast

import pytest

from support.model_factories import make_version, make_workload
from synology_apm_repo.sdk.catalog.version import Version
from synology_apm_repo.sdk.catalog.workload import Workload
from synology_apm_repo.sdk.dedup.repository import DedupRepo
from synology_apm_repo.sdk.errors import DataCorruptError, StorageBackendError
from synology_apm_repo.sdk.findings import Finding, Stage, Symptom
from synology_apm_repo.sdk.presentation.progress import Progress
from synology_apm_repo.sdk.units import verify_guest as verify_guest_module
from synology_apm_repo.sdk.units.verify_guest import verify_guests

_REPO = cast(DedupRepo, object())


class _Views:
    """A version's ``DiskViews``: its guest verifies to ``found``, or raises it."""

    def __init__(self, found: list[Finding] | Exception) -> None:
        self._found = found
        self.data: list[bool] = []

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        return None

    async def verify_guest(self, *, where: str, data: bool) -> list[Finding]:
        self.data.append(data)
        if isinstance(self._found, Exception):
            raise self._found
        return self._found


def _serve(
    monkeypatch: pytest.MonkeyPatch, pairs: Sequence[tuple[Workload, Version]], views: dict[int, _Views]
) -> None:
    """Make ``verify_guests`` see ``pairs`` as the disk versions, each opened as
    ``views[version_id]``."""

    async def disk_versions(repo: DedupRepo, findings: list[Finding]) -> list[tuple[Workload, Version]]:
        return list(pairs)

    async def create(repo: DedupRepo, version: Version) -> _Views:
        return views[version.version_id]

    monkeypatch.setattr(verify_guest_module, "_disk_versions", disk_versions)
    monkeypatch.setattr(verify_guest_module, "DiskViews", SimpleNamespace(create=create))
    monkeypatch.setattr(
        verify_guest_module, "canonical_ref_for", lambda repo, version, view: f"ref:{version.version_id}"
    )


def _pair(version_id: int) -> tuple[Workload, Version]:
    return make_workload(display_name="vm"), make_version(version_id=version_id, display_name=f"v{version_id}")


async def test_each_versions_findings_carry_its_ref(monkeypatch: pytest.MonkeyPatch) -> None:
    damaged = Finding(Stage.VOLUME, Symptom.CORRUPTION, "vm/v1/C:", "ntfs_mft damaged")
    views = {1: _Views([damaged]), 2: _Views([])}
    _serve(monkeypatch, [_pair(1), _pair(2)], views)

    findings = await verify_guests(_REPO, data=True)

    assert findings == [Finding(Stage.VOLUME, Symptom.CORRUPTION, "vm/v1/C:", "ntfs_mft damaged", ref="ref:1")]
    assert (views[1].data, views[2].data) == ([True], [True])


async def test_disks_that_cannot_be_opened_are_a_finding_and_the_rest_go_on(monkeypatch: pytest.MonkeyPatch) -> None:
    views = {1: _Views(DataCorruptError("the disks are damaged")), 2: _Views([])}
    _serve(monkeypatch, [_pair(1), _pair(2)], views)

    findings = await verify_guests(_REPO)

    assert findings == [Finding(Stage.VERSION, Symptom.CORRUPTION, "vm/v1", "the disks are damaged", ref="ref:1")]
    assert views[2].data == [False]


async def test_a_store_error_is_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, [_pair(1)], {1: _Views(StorageBackendError("the store is offline"))})

    with pytest.raises(StorageBackendError, match="offline"):
        await verify_guests(_REPO)


async def test_progress_ticks_each_version_and_ends_done(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, [_pair(1), _pair(2)], {1: _Views([]), 2: _Views([])})
    seen: list[Progress] = []

    async def progress(snapshot: Progress) -> None:
        seen.append(snapshot)

    await verify_guests(_REPO, progress=progress)

    assert [(p.done, p.total, p.detail) for p in seen] == [(0, 2, "vm/v1"), (1, 2, "vm/v2"), (2, 2, "")]


async def test_no_disk_version_still_ends_done(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, [], {})
    seen: list[Any] = []

    async def progress(snapshot: Progress) -> None:
        seen.append((snapshot.done, snapshot.total))

    assert await verify_guests(_REPO, progress=progress) == []
    assert seen == [(0, 0)]
