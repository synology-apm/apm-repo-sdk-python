"""``CompositionRoot``s for tests that build a ``CompositionReader`` directly
rather than through a ``DedupRepo``."""

from __future__ import annotations

from synology_apm_repo.sdk.asynccache import AsyncKeyedCache
from synology_apm_repo.sdk.cachemanager import DEFAULT_LIMITS
from synology_apm_repo.sdk.dedup.composition_reader import PAGE_BYTES, CompositionRoot
from synology_apm_repo.sdk.storage.base import ObjectStore
from synology_apm_repo.sdk.storage.dircache import DirCache


def composition_root(
    store: ObjectStore,
    dir_cache: DirCache | None = None,
    path: str = "Composition",
    *,
    records: int = DEFAULT_LIMITS.composition_records,
    pages: int = DEFAULT_LIMITS.composition_page_bytes // PAGE_BYTES,
) -> CompositionRoot:
    """A root over ``store``'s ``path`` with caches of its own, bounded as a
    ``DedupRepo``'s are unless ``records``/``pages`` say otherwise."""
    return CompositionRoot(
        store,
        dir_cache if dir_cache is not None else DirCache(store),
        path,
        records=AsyncKeyedCache(maxsize=records),
        pages=AsyncKeyedCache(maxsize=pages),
    )
