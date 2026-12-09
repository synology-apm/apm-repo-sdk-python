"""``Catalog``: one catalog's workload/version operations, as
returned by ``Repository.catalogs()``/``Repository.catalog_by_id()``; and the
frames a ref lands on."""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence

from ..catalog.connection import Connection
from ..catalog.version import Version, version_by_uid, version_count, versions
from ..catalog.workload import Workload, workload_by_id, workloads
from ..dedup.repository import DedupRepo
from ..errors import InvalidArgumentError, NotFoundError, NotRestorableError
from ..findings import Finding, VerifyOptions, VerifyScope
from ..format.repo_info import RepoInfo
from ..identifiers import CatalogId, VersionUid, WorkloadId, resolve_catalog_id
from ..presentation.format import quote
from ..presentation.progress import ProgressCallback
from ..units.base import Node, RestorableUnit
from ..units.node_ref import NodeRef, ambiguous_matches, match_display_name, version_pairs, workload_pairs
from ..units.saas.stream import SaasStreamCache
from ..units.unit_provider import ClosableUnitProvider
from ..units.verify_guest import verify_guests
from ..units.verify_reachable import verify_reachable
from ..units.version_views import Located, Location, VersionViews
from .key_manager import KeyManager
from .provider_registry import ProviderRegistry


@dataclasses.dataclass(frozen=True, slots=True)
class RootFrame:
    """A ref with no segments: the repository's own top level."""


@dataclasses.dataclass(frozen=True, slots=True)
class CatalogFrame:
    """A ref that stopped at a catalog."""

    catalog: Catalog


@dataclasses.dataclass(frozen=True, slots=True)
class WorkloadFrame:
    """A ref that stopped at a workload."""

    catalog: Catalog
    workload: Workload


@dataclasses.dataclass(frozen=True, slots=True)
class VersionFrame:
    """A ref that went into a version: where it landed there (``location``: the node it
    names, what it names in the version's other view, or nothing), read through
    ``views``. The owning ``Repository`` tracks ``views`` until ``Repository.release``
    or the repository's close."""

    catalog: Catalog
    workload: Workload
    version: Version
    views: VersionViews
    location: Location


@dataclasses.dataclass(frozen=True, slots=True)
class RawFrame:
    """A raw ref's node in the diagnostic ``file_map`` tree, read by ``provider``, which
    the owning ``Repository`` tracks until ``Repository.release`` or its close."""

    provider: ClosableUnitProvider
    node: Node

    async def unit(self) -> RestorableUnit:
        """The restorable item ``node`` names (``UnitProvider.unit``).

        Raises:
            NotRestorableError: The node is a folder.
        """
        if not self.node.is_leaf:
            raise NotRestorableError(f"{quote(self.node.name)} is not a single restorable item")
        return await self.provider.unit(self.node)


type Reached = Located | RawFrame
"""A node a ref reached (``Repository.resolve``), in a version or in the ``file_map``
tree."""


@dataclasses.dataclass(frozen=True, slots=True)
class VersionLocation:
    """A version with the catalog and workload it belongs to."""

    catalog: Catalog
    workload: Workload
    version: Version


# Where a ref lands (``Repository.locate``).
Frame = RootFrame | CatalogFrame | WorkloadFrame | VersionFrame | RawFrame


class Catalog:
    """One catalog within an opened ``Repository``: a single ``db/
    connection_config`` row (``connection``) plus the workload/version/
    provider operations scoped to it. Never constructed directly.

    A vault's sibling ``Catalog``s share one ``DedupRepo``; on object
    storage each has its own (FORMAT-SPEC.md: Repository root). ``workloads``,
    ``versions``, ``version_by_uid`` and ``verify`` raise
    ``KeyRequiredError``/``KeyMismatchError`` before any I/O while the
    owning repository is encrypted and not key-verified.
    The ``VersionViews`` it hands out are tracked and closed by the owning
    ``Repository``; ``Catalog`` itself has no ``close()``.
    """

    def __init__(
        self,
        dedup_repo: DedupRepo,
        connection: Connection,
        *,
        saas_streams: SaasStreamCache,
        providers: ProviderRegistry,
        keys: KeyManager,
    ) -> None:
        self._dedup_repo = dedup_repo
        self._connection = connection
        self._saas_streams = saas_streams
        self._providers = providers
        self._keys = keys

    @property
    def connection(self) -> Connection:
        """The ``db/connection_config`` row this catalog is."""
        return self._connection

    @property
    def display_name(self) -> str:
        """The connection's display name."""
        return self.connection.display_name

    @property
    def catalog_id(self) -> CatalogId:
        """This catalog's repo-id, or ``str(connection_config_id)`` for a
        vault (which has no repo-id), as canonical refs spell it."""
        return resolve_catalog_id(self._dedup_repo.layout.repo_id, self.connection.connection_config_id)

    @property
    def info(self) -> RepoInfo:
        """This catalog's own ``repo_info`` — per-catalog for object
        storage, vault-wide for a vault."""
        return self._dedup_repo.info

    async def workloads(self) -> list[Workload]:
        """This catalog's workloads."""
        self._keys.require_verified()
        return await workloads(self._dedup_repo, self.connection)

    async def versions(self, workload: Workload, *, include_deleted: bool = False) -> list[Version]:
        """``workload``'s browsable versions, newest backup first (ties by
        ``version_id`` descending), deleted ones only with
        ``include_deleted``. A version whose content can't be resolved
        fails only when opened."""
        self._keys.require_verified()
        return await versions(self._dedup_repo, workload, include_deleted=include_deleted)

    async def version_count(self) -> int:
        """This catalog's versions, deleted and unbrowsable ones included: its
        ``copy_target_version`` rows, counted without decrypting any."""
        self._keys.require_verified()
        return await version_count(self._dedup_repo, self.connection.connection_config_id)

    async def version_by_uid(self, workload_id: WorkloadId, version_uid: VersionUid) -> VersionLocation | None:
        """The version ``version_uid`` of workload ``workload_id``, deleted
        or not, looked up by id. ``None`` unless that
        version exists, is browsable, and belongs to ``workload_id`` and
        to this catalog."""
        self._keys.require_verified()
        version = await version_by_uid(self._dedup_repo, version_uid)
        if (
            version is None
            or version.workload_id != workload_id
            or version.connection_config_id != self.connection.connection_config_id
        ):
            return None
        workload = await workload_by_id(self._dedup_repo, workload_id)
        return VersionLocation(self, workload, version) if workload is not None else None

    async def open_version(self, version: Version) -> VersionViews:
        """Every view of ``version`` (``VersionViews``), opening nothing yet. The owning
        ``Repository`` tracks it until ``Repository.release`` or the repository's close."""
        return self._providers.track(VersionViews.of(self._dedup_repo, version, self._saas_streams))

    async def verify(
        self, options: VerifyOptions | None = None, *, progress: ProgressCallback | None = None
    ) -> list[Finding]:
        """Integrity check over this catalog's ``DedupRepo`` — on a vault,
        the same check as every sibling catalog's, not one scoped to this
        catalog's rows.

        Args:
            options: What to check and how (default ``VerifyOptions()``), as
                for ``Repository.verify``.
            progress: Receives a ``Progress`` snapshot as checking advances.

        Returns:
            Every ``Finding`` from the check.

        Raises:
            StorageBackendError: A store call failed mid-check.
        """
        options = options if options is not None else VerifyOptions()
        scope = options.scope
        self._keys.require_verified()
        findings: list[Finding] = []
        if VerifyScope.REPOSITORY in scope:
            findings += await verify_reachable(
                self._dedup_repo, options.level, progress=progress, tuning=options.tuning
            )
        if VerifyScope.GUEST in scope:
            data = VerifyScope.GUEST_DATA in scope
            findings += await verify_guests(self._dedup_repo, data=data, progress=progress)
        return findings

    async def locate(self, ref: NodeRef) -> WorkloadFrame | VersionFrame:
        """Walks human ref ``ref``, whose first segment names this catalog, down its
        display names: workload -> version -> item, as far as its segments go, reading
        the version in ``ref.view`` (``VersionViews.locate``).

        Args:
            ref: A human ref of at least a catalog and a workload segment.

        Returns:
            The frame the last segment reached.

        Raises:
            ValueError: ``ref`` names no workload.
            NotFoundError: A workload or version segment matches nothing.
            InvalidArgumentError: A segment matches ambiguously, or ``ref.view`` is an
                ``ObjectIndexView`` and its version is not a SaaS version.
            KeyRequiredError: The repository is encrypted and no key was
                supplied.
            KeyMismatchError: The last key supplied was rejected.
        """
        segments = ref.segments
        if len(segments) < 2:
            raise ValueError("Catalog.locate needs at least a workload segment")
        workload, version = await self.walk_version(segments[1:3])
        if version is None:
            return WorkloadFrame(self, workload)
        return await frame_in_version(self, workload, version, ref, providers=self._providers)

    async def walk_version(self, names: Sequence[str]) -> tuple[Workload, Version | None]:
        """The workload ``names[0]`` names and, when given, its version ``names[1]``
        names (display names, ``disambiguate`` suffixes included).

        Raises:
            NotFoundError: A name matches nothing.
            InvalidArgumentError: A name matches ambiguously.
            KeyRequiredError: The repository is encrypted and no key was supplied.
            KeyMismatchError: The last key supplied was rejected.
        """
        workloads_list = await self.workloads()
        pairs, hints = workload_pairs(workloads_list)
        workload = match_or_raise(names[0], pairs, workloads_list, kind="workload", hints=hints)
        if len(names) < 2:
            return workload, None
        versions_list = await self.versions(workload)
        return workload, match_or_raise(names[1], version_pairs(versions_list), versions_list, kind="version")


async def frame_in_version(
    catalog: Catalog,
    workload: Workload,
    version: Version,
    ref: NodeRef,
    *,
    providers: ProviderRegistry,
) -> VersionFrame:
    """Where ``ref`` lands in ``version`` read in ``ref.view``, through a new
    ``VersionViews``; ``providers`` is the registry ``catalog`` tracks with."""
    views = await catalog.open_version(version)
    try:
        location = await views.locate(ref.view, ref)
    except BaseException as exc:
        # The caller never sees these views, so it can't release them.
        await providers.release_after(exc, views)
        raise
    return VersionFrame(catalog, workload, version, views, location)


def match_or_raise[T](
    segment: str,
    pairs: Sequence[tuple[str, str]],
    objects: Sequence[T],
    *,
    kind: str,
    hints: Sequence[str | None] | None = None,
) -> T:
    """``match_display_name``, raising ``NotFoundError`` on a miss, or
    ``InvalidArgumentError`` naming the candidates when ``segment`` is the
    pre-suffix name of several (see ``ambiguous_matches``)."""
    matched = match_display_name(segment, pairs, objects, hints=hints)
    if matched is not None:
        return matched
    candidates = ambiguous_matches(segment, pairs, hints=hints)
    if candidates:
        raise InvalidArgumentError(
            f"{kind} named {quote(segment)} is ambiguous ({len(candidates)} matches) — "
            f"use one of: {', '.join(quote(c) for c in candidates)}",
            ref=segment,
        )
    raise NotFoundError(f"no {kind} named {quote(segment)}", ref=segment)
