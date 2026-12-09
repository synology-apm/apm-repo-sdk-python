"""Guest verification: fs-inspect's disk-set and volume verify over one version's disks,
each report turned into ``Finding``\\ s of ``Stage.DISK``, ``Stage.VOLUME`` or
``Stage.GUEST_FILE``, by where each is."""

from __future__ import annotations

from typing import assert_never

import fs_inspect as fi
from fs_inspect.aio import AsyncDiskSet

from ....asynccache import Admit
from ....errors import (
    ApmRepoError,
    DataMissingError,
    PermissionDeniedError,
    ResourceLimitExceededError,
    StorageBackendError,
    UnsupportedDataFormatError,
)
from ....findings import Finding, Stage, Symptom
from ...base import DiskProblem, Unreadable
from ._errors import sdk_error
from ._volumes import VersionCatalog, VersionVolumes, unreadable


def finding_symptom(finding: fi.Finding) -> Symptom:
    """What one fs-inspect finding says: lost (a checksum mismatch, or damage), recovered
    from another copy, or not checked."""
    match finding.outcome:
        case fi.Outcome.DAMAGED:
            return Symptom.MISMATCH if finding.kind is fi.FindingKind.MISMATCH else Symptom.CORRUPTION
        case fi.Outcome.RECOVERED:
            return Symptom.RECOVERED
        case fi.Outcome.UNKNOWN:
            return Symptom.UNVERIFIED
        case unknown:
            assert_never(unknown)


def error_symptom(error: BaseException) -> Symptom:
    """What an error reading a guest structure says about it.

    Raises:
        BaseException: ``error`` itself when it says nothing about the data: the
            repository failing to serve it, or a cancellation.
    """
    if isinstance(error, StorageBackendError) or not isinstance(error, ApmRepoError):
        raise error
    match error:
        case DataMissingError():
            return Symptom.DATA_MISSING
        case UnsupportedDataFormatError() | ResourceLimitExceededError() | PermissionDeniedError():
            return Symptom.UNVERIFIED
        case _:
            return Symptom.CORRUPTION


def _disk_problem_symptom(problem: DiskProblem) -> Symptom:
    match problem:
        case DiskProblem.DAMAGED:
            return Symptom.CORRUPTION
        case DiskProblem.DATA_MISSING | DiskProblem.MEMBERS_MISSING:
            return Symptom.DATA_MISSING
        case DiskProblem.UNSUPPORTED:
            return Symptom.UNVERIFIED
        case unknown:
            assert_never(unknown)


def _unreadable_symptom(why: Unreadable) -> Symptom:
    match why:
        case Unreadable.DAMAGED:
            return Symptom.CORRUPTION
        case Unreadable.DATA_MISSING | Unreadable.MEMBERS_MISSING:
            return Symptom.DATA_MISSING
        case _:
            return Symptom.UNVERIFIED


def _device(device: fi.DeviceRef) -> str:
    match device:
        case fi.DeviceRef.Disk(disk=disk):
            return f"disk {disk}"
        case fi.DeviceRef.Logical(container=container, lv=lv):
            return f"logical volume {lv} of container {container}"
        case _:
            return f"device {device!r}"


class _Labels:
    """Where a finding is, as words: the version, then a disk, a volume or a node."""

    def __init__(self, where: str, catalog: VersionCatalog) -> None:
        self._where = where
        self._names = {volume.volume: volume.name for volume in catalog.volumes}

    def version(self) -> str:
        return self._where

    def disk(self, place: int) -> str:
        return f"{self._where}/disk {place}"

    def volume(self, index: int) -> str:
        return f"{self._where}/{self._names.get(index, f'volume {index}')}"

    @staticmethod
    def stage(site: fi.FindingSite | None, volume: int | None) -> Stage:
        """Which ``Stage`` a finding at ``site`` is, in the set (``volume`` ``None``) or in
        volume ``volume``: a device's is the disks', a node's a guest file's, any other the
        volume's, or the disks' when it is the set's own."""
        match site:
            case fi.FindingSite.Device():
                return Stage.DISK
            case fi.FindingSite.Volume():
                return Stage.VOLUME
            case fi.FindingSite.Node():
                return Stage.GUEST_FILE
            case _:
                return Stage.DISK if volume is None else Stage.VOLUME

    def site(self, site: fi.FindingSite | None, volume: int | None) -> str:
        """``site``, in the set (``volume`` ``None``) or in volume ``volume``."""
        match site:
            case None:
                return self.version() if volume is None else self.volume(volume)
            case fi.FindingSite.Device(device=device):
                return f"{self._where}/{_device(device)}"
            case fi.FindingSite.Volume(volume=index):
                return self.volume(index)
            case fi.FindingSite.Node(node=node):
                base = self.version() if volume is None else self.volume(volume)
                return f"{base}/node {node.root}:{node.id}"
            case _:
                return self.version() if volume is None else self.volume(volume)


def _detail(finding: fi.Finding) -> str:
    where = [f"{finding.structure.value} {finding.kind.value}"]
    if finding.id is not None:
        where.append(f"id {finding.id}")
    if finding.offset is not None:
        where.append(f"at offset {finding.offset}")
    return f"{', '.join(where)}: {finding.message}" if finding.message else ", ".join(where)


def _report_findings(report: fi.VerifyReport, labels: _Labels, volume: int | None, path: str) -> list[Finding]:
    """``report`` of the set (``volume`` ``None``) or of volume ``volume`` as findings: each
    of its own, those it dropped past its limit, what it did not cover, and the error it
    stopped at."""
    findings = [
        Finding(labels.stage(f.site, volume), finding_symptom(f), labels.site(f.site, volume), _detail(f))
        for f in report.findings
    ]
    own = labels.stage(None, volume)
    if report.dropped:
        findings.append(Finding(own, Symptom.CORRUPTION, labels.site(None, volume), f"{report.dropped} more findings"))
    if report.not_covered:
        kinds = ", ".join(sorted(f"{kind.value} ({which})" for kind, which in report.not_covered.items()))
        findings.append(Finding(own, Symptom.UNVERIFIED, labels.site(None, volume), f"not checked: {kinds}"))
    if report.stopped is not None:
        error = sdk_error(report.stopped.error, path)
        findings.append(
            Finding(
                own,
                error_symptom(error),
                labels.site(None, volume),
                f"verification stopped: {report.stopped.error}",
            )
        )
    return findings


async def verify_guest(volumes: VersionVolumes, *, where: str, data: bool) -> list[Finding]:
    """Verifies the guest inside one version's disks: the disks that cannot be read, the
    set's containers and partition tables, then each distinct readable volume (its file
    contents too when ``data``); a volume that cannot be read is a finding of its own, as
    are disks that cannot be opened at all.

    Args:
        volumes: The version's disks; opened here if not yet.
        where: The version's label, the start of every finding's path.
        data: Whether to verify every file's content as well.

    Raises:
        StorageBackendError: The repository failed to serve the disks.
    """

    async def verify(disk_set: AsyncDiskSet | None, catalog: VersionCatalog) -> list[Finding]:
        return await _verify_set(disk_set, catalog, where=where, data=data)

    found = await volumes.use_disks(verify)
    if isinstance(found, ApmRepoError):
        return [Finding(Stage.DISK, error_symptom(found), where, f"disks unreadable: {found}")]
    return found


async def _verify_set(
    disk_set: AsyncDiskSet | None, catalog: VersionCatalog, *, where: str, data: bool
) -> list[Finding]:
    labels = _Labels(where, catalog)
    findings = [
        Finding(Stage.DISK, _disk_problem_symptom(problem), labels.disk(place), f"disk unreadable: {problem.value}")
        for place, problem in catalog.disks
    ]
    if disk_set is None:
        return findings
    try:
        findings += _report_findings(await disk_set.verify(), labels, None, where)
    except fi.FsInspectError as exc:
        error = sdk_error(exc, where)
        findings.append(Finding(Stage.DISK, error_symptom(error), labels.version(), f"disks not verified: {exc}"))
    options = fi.VerifyOptions(data=data, read_context=Admit.PASS)
    seen: set[int] = set()
    for info in catalog.volumes:
        if info.volume in seen:
            continue
        seen.add(info.volume)
        if isinstance(state := info.state, fi.CatalogState.Unreadable):
            why = unreadable(state.why)
            findings.append(
                Finding(
                    Stage.VOLUME,
                    _unreadable_symptom(why),
                    labels.volume(info.volume),
                    f"volume unreadable: {why.value}",
                )
            )
            continue
        try:
            async with await disk_set.open_volume(info.volume) as volume:
                report = await volume.verify(options)
        except fi.FsInspectError as exc:
            error = sdk_error(exc, where)
            findings.append(
                Finding(Stage.VOLUME, error_symptom(error), labels.volume(info.volume), f"volume not verified: {exc}")
            )
            continue
        findings += _report_findings(report, labels, info.volume, where)
    return findings
