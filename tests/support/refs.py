"""``NodeRef``\\ s read in ``BrowseView``, the view nearly every test's refs read in: one
call instead of repeating the view at each ref."""

from __future__ import annotations

from synology_apm_repo.sdk.identifiers import CatalogId, VersionUid, WorkloadId
from synology_apm_repo.sdk.units.node_ref import NodeRef
from synology_apm_repo.sdk.units.views import BrowseView


def browse_ref(repo_path: str, *segments: str) -> NodeRef:
    """``NodeRef(repo_path, segments)``, its kind left ``HUMAN``."""
    return NodeRef(repo_path, segments, view=BrowseView())


def human_ref(repo_path: str, *names: str) -> NodeRef:
    """``NodeRef.human``: a human ref of ``names``."""
    return NodeRef.human(repo_path, *names, view=BrowseView())


def parse_ref(text: str) -> NodeRef:
    """``NodeRef.parse``: ``text`` as a ref.

    Raises:
        ValueError: ``text`` is not one.
    """
    return NodeRef.parse(text, view=BrowseView())


def version_ref(repo_path: str, *, catalog_id: CatalogId, workload_id: WorkloadId, version_uid: VersionUid) -> NodeRef:
    """``NodeRef.canonical``: the canonical ref of a version's root."""
    return NodeRef.canonical(
        repo_path, catalog_id=catalog_id, workload_id=workload_id, version_uid=version_uid, view=BrowseView()
    )
