"""Unit tests for ``synology_apm_repo.sdk.dedup.pool_descriptor``'s
``PoolDescriptor``: its repr, and the pools it can describe."""

from __future__ import annotations

from pathlib import Path

from synology_apm_repo.sdk.dedup.pool import Pool
from synology_apm_repo.sdk.dedup.pool_descriptor import PoolDescriptor, build_worker_pool
from synology_apm_repo.sdk.storage.block_cache import CachingStore, CachingStoreDescriptor, DiskCache
from synology_apm_repo.sdk.storage.dircache import DirCache
from synology_apm_repo.sdk.storage.local import LocalFsStoreDescriptor
from synology_apm_repo.sdk.storage.s3 import S3Store, S3StoreDescriptor


def test_repr_redacts_the_vault_key() -> None:
    descriptor = PoolDescriptor(LocalFsStoreDescriptor(root="/r"), pool_root="pool", vault_key=b"\x01" * 32)
    assert repr(b"\x01" * 32) not in repr(descriptor)
    assert "vault_key=<redacted>" in repr(descriptor)


def test_repr_shows_an_absent_vault_key_as_none() -> None:
    descriptor = PoolDescriptor(LocalFsStoreDescriptor(root="/r"), pool_root="pool", vault_key=None)
    assert "vault_key=None" in repr(descriptor)


async def test_a_pool_read_through_a_disk_cache_is_rebuilt_in_a_worker_through_it(tmp_path: Path) -> None:
    """An export with workers rebuilds the pool it reads in each worker; a
    disk-cached pool must stay describable, or the export runs in one
    process."""
    remote = S3Store("b", endpoint_url="https://s3.example.com")
    store = CachingStore(remote, await DiskCache.open(tmp_path, max_bytes=1 << 30), "s3 https://s3.example.com b")
    pool = Pool(store, "Pool", DirCache(store))

    descriptor = PoolDescriptor.from_pool(pool)

    assert descriptor is not None
    assert descriptor.store_descriptor == CachingStoreDescriptor(
        S3StoreDescriptor("b", {"endpoint_url": "https://s3.example.com"}), tmp_path, 1 << 30
    )
    worker_store, worker_pool = build_worker_pool(descriptor)
    assert isinstance(worker_store, CachingStore)
    assert isinstance(worker_store.backing, S3Store)
    assert worker_pool.store is worker_store
