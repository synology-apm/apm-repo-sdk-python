"""``verify_guests()``: the guest half of ``Repository.verify()``/``Catalog.verify()``
(``VerifyScope.GUEST``): the file systems inside every disk version, checked with
fs-inspect's own disk-set and volume verification (``DiskViews.verify_guest``).

Each version's disks are opened, verified and closed in turn, so one version's disks
are open at a time.
"""

from __future__ import annotations

import dataclasses

from ..catalog.connection import connections
from ..catalog.version import Version, versions
from ..catalog.workload import Workload, workloads
from ..dedup.repository import DedupRepo
from ..errors import ApmRepoError, StorageBackendError
from ..findings import Finding
from ..presentation.progress import Progress, ProgressCallback
from .node_ref import canonical_ref_for
from .verify_extents import unresolvable_finding
from .verify_reachable import listed
from .views import BrowseView
from .volumes import DiskViews


async def _disk_versions(repo: DedupRepo, findings: list[Finding]) -> list[tuple[Workload, Version]]:
    """Every live disk version, a failure listing an item a finding (``listed``)."""
    pairs: list[tuple[Workload, Version]] = []
    for connection in await listed(connections(repo), repo.layout.repo_root, findings):
        for workload in await listed(workloads(repo, connection), connection.display_name, findings):
            vers = await listed(versions(repo, workload, include_deleted=False), workload.display_name, findings)
            pairs.extend((workload, version) for version in vers if version.holds_disks)
    return pairs


async def verify_guests(
    repo: DedupRepo, *, data: bool = False, progress: ProgressCallback | None = None
) -> list[Finding]:
    """Verifies the guest file systems of every live disk version (VM/PC/PS) in ``repo``.

    Args:
        repo: The repository.
        data: Whether to verify every file's content too (``VerifyScope.GUEST_DATA``),
            which reads every file of every volume.
        progress: Receives ``phase="verifying"``, one tick per version, unit ``"items"``,
            ``Progress.detail`` naming the ``"workload/version"``, and a last one when every
            version is done (``done == total``).

    Returns:
        Every ``Stage.DISK``/``VOLUME``/``GUEST_FILE`` finding, each with its version's
        ``ref``, plus a
        ``Stage.VERSION`` one for each connection, workload or version list, or version's
        disks, that could not be read.

    Raises:
        StorageBackendError: A store call failed.
    """
    findings: list[Finding] = []
    pairs = await _disk_versions(repo, findings)
    for index, (workload, version) in enumerate(pairs):
        label = f"{workload.display_name}/{version.display_name}"
        if progress is not None:
            await progress(
                Progress(phase="verifying", determinate=True, done=index, total=len(pairs), unit="items", detail=label)
            )
        ref = str(canonical_ref_for(repo, version, view=BrowseView()))
        try:
            async with await DiskViews.create(repo, version) as views:
                found = await views.verify_guest(where=label, data=data)
        except StorageBackendError:
            raise
        except ApmRepoError as exc:
            findings.append(unresolvable_finding(label, exc, ref=ref))
            continue
        findings += [dataclasses.replace(finding, ref=ref) for finding in found]
    if progress is not None:
        await progress(Progress(phase="verifying", determinate=True, done=len(pairs), total=len(pairs), unit="items"))
    return findings
