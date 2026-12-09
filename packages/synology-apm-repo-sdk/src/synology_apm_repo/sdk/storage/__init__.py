"""Storage access abstraction.

Owns the "logical name -> physical file" rules (sequence-id suffixes,
S3/Azure generation selection, repository layout detection), so every layer
above (Dedup and up) deals only in logical names.
"""

from __future__ import annotations

from .azure import AzureStore, list_containers
from .base import Entry, ObjectStore, list_names
from .block_cache import (
    DEFAULT_DISK_CACHE_BYTES,
    DiskCache,
    DiskCacheClearing,
    DiskCacheUsage,
    clear_disk_cache,
    default_disk_cache_dir,
    disk_cache_usage,
)
from .dircache import DirCache, split_seq_suffix
from .generations import SUPPLEMENTAL_TABLES, Generations
from .layout import (
    RepoKind,
    RepoLayout,
    RepositoryLayout,
    catalog_repo_layouts,
    detect_repository_layout,
    iter_repository_layouts,
    key_probe_layout,
)
from .local import LocalFsStore
from .recording import TraceEvent, TracingStore
from .s3 import S3Store, list_buckets
from .seqid import resolve_seq_file
from .smb import SmbStore
from .sqlite import open_sqlite
from .sqlite_source import Envelope, SqliteSource, peel
from .table import Column, Table

__all__ = [
    "DEFAULT_DISK_CACHE_BYTES",
    "SUPPLEMENTAL_TABLES",
    "AzureStore",
    "Column",
    "DirCache",
    "DiskCache",
    "DiskCacheClearing",
    "DiskCacheUsage",
    "Entry",
    "Envelope",
    "Generations",
    "LocalFsStore",
    "ObjectStore",
    "RepoKind",
    "RepoLayout",
    "RepositoryLayout",
    "S3Store",
    "SmbStore",
    "SqliteSource",
    "Table",
    "TraceEvent",
    "TracingStore",
    "catalog_repo_layouts",
    "clear_disk_cache",
    "default_disk_cache_dir",
    "detect_repository_layout",
    "disk_cache_usage",
    "iter_repository_layouts",
    "key_probe_layout",
    "list_buckets",
    "list_containers",
    "list_names",
    "open_sqlite",
    "peel",
    "resolve_seq_file",
    "split_seq_suffix",
]
