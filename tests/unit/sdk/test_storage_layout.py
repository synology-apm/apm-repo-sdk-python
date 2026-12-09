"""Unit tests for ``synology_apm_repo.sdk.storage.layout`` against
synthetic directory trees shaped like real deployments.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from support.store_fakes import WrappingStore
from synology_apm_repo.sdk.errors import NotFoundError, PermissionDeniedError
from synology_apm_repo.sdk.storage.base import Entry, ObjectStore
from synology_apm_repo.sdk.storage.layout import (
    RepoKind,
    RepositoryLayout,
    catalog_repo_layouts,
    detect_repository_layout,
    iter_repository_layouts,
)
from synology_apm_repo.sdk.storage.local import LocalFsStore


def _make_vault(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "repo_info").write_bytes(b"RpiF...")
    (root / "link.key").write_bytes(b"lINk...")
    (root / ".fully_created").write_bytes(b"")
    (root / "db").mkdir()
    (root / "@data").mkdir()


def _make_vault_markers(root: Path, repo_info_name: str) -> None:
    """A vault's three markers alone, ``repo_info`` named ``repo_info_name``."""
    (root / repo_info_name).write_bytes(b"RpiF...")
    (root / "link.key").write_bytes(b"lINk...")
    (root / ".fully_created").write_bytes(b"")


def _make_object_store_repo(root: Path, *, repo_info_suffixed: bool = False) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "db").mkdir()
    (root / "@data").mkdir()
    name = "repo_info.321" if repo_info_suffixed else "repo_info"
    (root / name).write_bytes(b"RpiF...")


async def test_repository_layout_single_vault_at_root(tmp_path: Path) -> None:
    _make_vault(tmp_path)
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store)
    assert layout.kind is RepoKind.VAULT
    assert layout.repo_root == ""
    assert layout.key_root is None
    assert layout.catalog_ids is None  # vault catalogs come from a later db query, not directory listing

    (only,) = [found async for found in iter_repository_layouts(store)]
    assert only == layout


async def test_repository_layout_multiple_sibling_vaults(tmp_path: Path) -> None:
    _make_vault(tmp_path / "v1" / "@ActiveProtectVault")
    _make_vault(tmp_path / "v2" / "@ActiveProtectVault")
    store = LocalFsStore(tmp_path)

    layouts = sorted([found async for found in iter_repository_layouts(store)], key=lambda layout: layout.repo_root)
    assert [layout.repo_root for layout in layouts] == ["v1/@ActiveProtectVault", "v2/@ActiveProtectVault"]
    assert all(layout.kind is RepoKind.VAULT for layout in layouts)


async def test_repository_layout_bucket_with_single_catalog(tmp_path: Path) -> None:
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "abcdefghijkl")
    (tmp_path / "@ActiveProtectKey").mkdir()
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store)
    assert layout.kind is RepoKind.OBJECT_STORE
    assert layout.repo_root == ""
    assert layout.key_root == "@ActiveProtectKey"
    assert layout.catalog_ids == ["abcdefghijkl"]


async def test_repository_layout_bucket_with_multiple_catalogs_lists_them_all(tmp_path: Path) -> None:
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "repoAAAAAAAA")
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "repoBBBBBBBB")
    (tmp_path / "@ActiveProtectKey").mkdir()
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store)
    assert layout.kind is RepoKind.OBJECT_STORE
    assert layout.key_root == "@ActiveProtectKey"
    assert layout.catalog_ids == ["repoAAAAAAAA", "repoBBBBBBBB"]

    (only,) = [found async for found in iter_repository_layouts(store)]
    assert only == layout


async def test_repository_layout_bucket_with_no_valid_catalogs_yields_empty_list_not_none(tmp_path: Path) -> None:
    # A bucket with zero catalogs ([]), unlike a VAULT's None ("not
    # enumerable by listing").
    (tmp_path / "@ActiveProtectData" / "not-a-real-repo-id").mkdir(parents=True)
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store)
    assert layout.kind is RepoKind.OBJECT_STORE
    assert layout.catalog_ids == []


async def test_repository_layout_pointing_directly_at_an_unrelated_repo_dir(tmp_path: Path) -> None:
    # No @ActiveProtectData parent: no bucket root to derive.
    _make_object_store_repo(tmp_path)
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store)
    assert layout.kind is RepoKind.OBJECT_STORE
    assert layout.repo_root == ""
    assert layout.key_root is None
    assert layout.catalog_ids is None


async def test_repository_layout_narrowed_root_redirects_to_the_whole_bucket(tmp_path: Path) -> None:
    # A root of @ActiveProtectData/<repoId> redirects to the bucket root
    # and lists every sibling.
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "abcdefghijkl")
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "zzzzzzzzzzzz")
    (tmp_path / "@ActiveProtectKey").mkdir()
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store, root="@ActiveProtectData/abcdefghijkl")
    assert layout.kind is RepoKind.OBJECT_STORE
    assert layout.repo_root == ""
    assert layout.key_root == "@ActiveProtectKey"
    assert layout.catalog_ids == ["abcdefghijkl", "zzzzzzzzzzzz"]


async def test_repository_layout_unrelated_directory_tree_yields_nothing(tmp_path: Path) -> None:
    (tmp_path / "not_a_repo").mkdir()
    (tmp_path / "not_a_repo" / "readme.txt").write_bytes(b"hello")
    store = LocalFsStore(tmp_path)

    assert [found async for found in iter_repository_layouts(store)] == []
    with pytest.raises(NotFoundError, match="no repository layout detected"):
        await detect_repository_layout(store)


async def test_repository_layout_max_depth_bounds_the_walk(tmp_path: Path) -> None:
    deep = tmp_path
    for i in range(6):
        deep = deep / f"level{i}"
    _make_vault(deep / "@ActiveProtectVault")
    store = LocalFsStore(tmp_path)

    assert [found async for found in iter_repository_layouts(store, max_depth=2)] == []
    assert len([found async for found in iter_repository_layouts(store, max_depth=10)]) == 1


async def test_vault_found_one_level_below_a_shared_folder_root(tmp_path: Path) -> None:
    # ``tmp_path`` plays the shared folder itself here — a connection made
    # directly to it. A vault always sits exactly one level below the shared
    # folder root, under ``@ActiveProtectVault``.
    _make_vault(tmp_path / "@ActiveProtectVault")
    store = LocalFsStore(tmp_path)

    (layout,) = [found async for found in iter_repository_layouts(store)]
    assert layout.kind is RepoKind.VAULT
    assert layout.repo_root == "@ActiveProtectVault"


async def test_vault_nested_two_levels_down(tmp_path: Path) -> None:
    # ``tmp_path`` plays a volume here, ``myvault`` the shared folder an
    # admin actually picked — two levels below ``tmp_path``, still within
    # ``_DEFAULT_MAX_DEPTH``.
    _make_vault(tmp_path / "myvault" / "@ActiveProtectVault")
    store = LocalFsStore(tmp_path)

    (layout,) = [found async for found in iter_repository_layouts(store)]
    assert layout.kind is RepoKind.VAULT
    assert layout.repo_root == "myvault/@ActiveProtectVault"


async def test_object_store_repo_info_may_be_suffixed(tmp_path: Path) -> None:
    # A real repo can have only a suffixed repo_info.<n>, no bare
    # repo_info — db/ and @data are the markers instead.
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "abcdefghijkl", repo_info_suffixed=True)
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store)
    assert layout.kind is RepoKind.OBJECT_STORE
    assert layout.catalog_ids == ["abcdefghijkl"]


def _make_vault_with_repo_info(root: Path, repo_info_name: str) -> None:
    """A vault whose ``repo_info`` is named ``repo_info_name``."""
    _make_vault(root)
    (root / "repo_info").rename(root / repo_info_name)


async def test_vault_repo_info_may_be_suffixed(tmp_path: Path) -> None:
    _make_vault_with_repo_info(tmp_path, "repo_info.7")
    store = LocalFsStore(tmp_path)

    layout = await detect_repository_layout(store)
    assert (layout.kind, layout.repo_root) == (RepoKind.VAULT, "")


async def test_a_suffixed_repo_info_vault_is_found_by_the_walk(tmp_path: Path) -> None:
    _make_vault_with_repo_info(tmp_path / "share" / "@ActiveProtectVault", "repo_info.12")
    store = LocalFsStore(tmp_path)

    (layout,) = [found async for found in iter_repository_layouts(store)]
    assert (layout.kind, layout.repo_root) == (RepoKind.VAULT, "share/@ActiveProtectVault")


@pytest.mark.parametrize("missing", ["repo_info", "link.key", ".fully_created"])
@pytest.mark.parametrize("repo_info_name", ["repo_info", "repo_info.7"])
async def test_a_root_missing_any_vault_marker_is_not_a_vault(
    tmp_path: Path, missing: str, repo_info_name: str
) -> None:
    _make_vault_with_repo_info(tmp_path, repo_info_name)
    (tmp_path / (repo_info_name if missing == "repo_info" else missing)).unlink()

    # Its db/ and @data still make it an object-store catalog directory.
    layout = await detect_repository_layout(LocalFsStore(tmp_path))
    assert layout.kind is RepoKind.OBJECT_STORE


@pytest.mark.parametrize("name", ["repo_info.abc", "repo_info.-1", "repo_info.7.bak", "xrepo_info.7"])
async def test_a_non_numeric_repo_info_suffix_does_not_mark_a_vault(tmp_path: Path, name: str) -> None:
    _make_vault_with_repo_info(tmp_path, name)

    layout = await detect_repository_layout(LocalFsStore(tmp_path))
    assert layout.kind is RepoKind.OBJECT_STORE


async def test_a_root_is_classified_from_its_one_listing(tmp_path: Path) -> None:
    _make_vault_markers(tmp_path, "repo_info.7")
    store = _CallLog(LocalFsStore(tmp_path))

    with pytest.raises(NotFoundError, match="no repository layout detected"):
        await detect_repository_layout(store)
    assert store.calls == [("listdir", "")]


async def test_a_narrowed_catalog_finds_its_bucket_from_listings_alone(tmp_path: Path) -> None:
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "abcdefghijkl", repo_info_suffixed=True)
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "mnopqrstuvwx")
    store = _CallLog(LocalFsStore(tmp_path))

    layout = await detect_repository_layout(store, "@ActiveProtectData/abcdefghijkl")
    assert layout.catalog_ids == ["abcdefghijkl", "mnopqrstuvwx"]
    assert sorted(store.calls) == [
        ("listdir", path)
        for path in sorted(
            [
                "",
                "@ActiveProtectData",
                "@ActiveProtectData/abcdefghijkl",
                "@ActiveProtectData/abcdefghijkl",
                "@ActiveProtectData/mnopqrstuvwx",
            ]
        )
    ]


async def test_the_walk_lists_folders_only(tmp_path: Path) -> None:
    (tmp_path / "share" / "docs").mkdir(parents=True)
    (tmp_path / "share" / "notes.txt").write_bytes(b"x")
    (tmp_path / "readme.txt").write_bytes(b"x")
    store = _CallLog(LocalFsStore(tmp_path))

    assert [layout async for layout in iter_repository_layouts(store)] == []
    assert store.calls == [("listdir", ""), ("listdir", "share"), ("listdir", "share/docs")]


class _CallLog(WrappingStore):
    """Logs each ``listdir()``'s and ``exists()``'s path."""

    def __init__(self, backing: ObjectStore) -> None:
        super().__init__(backing)
        self.calls: list[tuple[str, str]] = []

    async def listdir(self, path: str) -> list[Entry]:
        self.calls.append(("listdir", path))
        return await super().listdir(path)

    async def exists(self, path: str) -> bool:
        self.calls.append(("exists", path))
        return await super().exists(path)


class _Denying(WrappingStore):
    """Lists every path but ``denied``, which it refuses as ``LocalFsStore``
    refuses a directory it may not read."""

    def __init__(self, backing: ObjectStore, *denied: str) -> None:
        super().__init__(backing)
        self.denied = set(denied)

    async def listdir(self, path: str) -> list[Entry]:
        if path in self.denied:
            raise PermissionDeniedError("permission denied", ref=path)
        return await super().listdir(path)


@pytest.mark.parametrize("depth", [1, 2])
async def test_a_folder_the_walk_may_not_list_holds_nothing(tmp_path: Path, depth: int) -> None:
    locked = "share/#recycle" if depth == 2 else "#recycle"
    (tmp_path / locked).mkdir(parents=True)
    _make_vault(tmp_path / "share" / "@ActiveProtectVault")
    store = _Denying(LocalFsStore(tmp_path), locked)

    (found,) = [layout async for layout in iter_repository_layouts(store)]
    assert (found.kind, found.repo_root) == (RepoKind.VAULT, "share/@ActiveProtectVault")


async def test_a_catalog_the_walk_may_not_list_is_no_catalog(tmp_path: Path) -> None:
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "aaaaaaaaaaaa")
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "bbbbbbbbbbbb")
    store = _Denying(LocalFsStore(tmp_path), "@ActiveProtectData/bbbbbbbbbbbb")

    layout = await detect_repository_layout(store)
    assert layout.catalog_ids == ["aaaaaaaaaaaa"]


async def test_a_narrowed_catalog_whose_bucket_may_not_be_listed_is_the_catalog_alone(tmp_path: Path) -> None:
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "aaaaaaaaaaaa")
    store = _Denying(LocalFsStore(tmp_path), "")

    layout = await detect_repository_layout(store, "@ActiveProtectData/aaaaaaaaaaaa")
    assert (layout.kind, layout.repo_root, layout.catalog_ids) == (
        RepoKind.OBJECT_STORE,
        "@ActiveProtectData/aaaaaaaaaaaa",
        None,
    )


async def test_a_bucket_whose_catalog_folder_may_not_be_listed_is_an_error(tmp_path: Path) -> None:
    _make_object_store_repo(tmp_path / "@ActiveProtectData" / "aaaaaaaaaaaa")
    store = _Denying(LocalFsStore(tmp_path), "@ActiveProtectData")

    with pytest.raises(PermissionDeniedError, match="permission denied"):
        await detect_repository_layout(store)
    with pytest.raises(PermissionDeniedError, match="permission denied"):
        [layout async for layout in iter_repository_layouts(store)]


class _Concurrency(WrappingStore):
    """Counts the listings in flight at once, each held until the event loop turns."""

    def __init__(self, backing: ObjectStore) -> None:
        super().__init__(backing)
        self.running = 0
        self.most = 0

    async def listdir(self, path: str) -> list[Entry]:
        self.running += 1
        self.most = max(self.most, self.running)
        try:
            await asyncio.sleep(0)
            return await super().listdir(path)
        finally:
            self.running -= 1


async def test_a_bucket_s_catalog_folders_are_listed_sixteen_at_once(tmp_path: Path) -> None:
    ids = [f"{i:012d}" for i in range(40)]
    for repo_id in ids:
        _make_object_store_repo(tmp_path / "@ActiveProtectData" / repo_id)
    (tmp_path / "@ActiveProtectData" / "notes.txt").write_bytes(b"x")
    store = _Concurrency(LocalFsStore(tmp_path))

    layout = await detect_repository_layout(store)
    assert layout.catalog_ids == ids
    assert store.most == 16


async def test_the_folder_a_scan_is_pointed_at_must_be_listable(tmp_path: Path) -> None:
    store = _Denying(LocalFsStore(tmp_path), "")
    with pytest.raises(PermissionDeniedError, match="permission denied"):
        [layout async for layout in iter_repository_layouts(store)]
    with pytest.raises(PermissionDeniedError, match="permission denied"):
        await detect_repository_layout(store)


async def test_active_protect_data_present_with_no_valid_repo_id_stops_the_walk_there(tmp_path: Path) -> None:
    # @ActiveProtectData with no valid repo-id is still a bucket root, so
    # the sibling vault is never reached.
    (tmp_path / "@ActiveProtectData" / "not-a-real-repo-id").mkdir(parents=True)
    _make_vault(tmp_path / "@ActiveProtectVault")
    store = LocalFsStore(tmp_path)

    (layout,) = [found async for found in iter_repository_layouts(store)]
    assert layout.kind is RepoKind.OBJECT_STORE
    assert layout.catalog_ids == []


async def test_walk_does_not_descend_into_a_found_vault(tmp_path: Path) -> None:
    # The walk stops at a vault root, so an object-store-shaped decoy under
    # its @data is never reported.
    vault_root = tmp_path / "@ActiveProtectVault"
    _make_vault(vault_root)
    _make_object_store_repo(vault_root / "@data" / "decoy")

    store = LocalFsStore(tmp_path)
    (layout,) = [found async for found in iter_repository_layouts(store)]
    assert layout.kind is RepoKind.VAULT


# -- catalog_repo_layouts ------------------------------------------------


def test_catalog_repo_layouts_of_a_vault_is_the_vault_root() -> None:
    (layout,) = catalog_repo_layouts(RepositoryLayout(kind=RepoKind.VAULT, repo_root="v/@ActiveProtectVault"))
    assert layout.kind is RepoKind.VAULT
    assert layout.repo_root == "v/@ActiveProtectVault"
    assert layout.repo_id is None


def test_catalog_repo_layouts_of_a_bucket_is_one_per_catalog_sharing_the_key_root() -> None:
    bucket = RepositoryLayout(
        kind=RepoKind.OBJECT_STORE,
        repo_root="b",
        key_root="b/@ActiveProtectKey",
        catalog_ids=["repoAAAAAAAA", "repoBBBBBBBB"],
    )
    layouts = catalog_repo_layouts(bucket)
    assert [(layout.repo_root, layout.repo_id) for layout in layouts] == [
        ("b/@ActiveProtectData/repoAAAAAAAA", "repoAAAAAAAA"),
        ("b/@ActiveProtectData/repoBBBBBBBB", "repoBBBBBBBB"),
    ]
    assert all(layout.key_root == "b/@ActiveProtectKey" for layout in layouts)


def test_catalog_repo_layouts_of_a_bare_catalog_dir_is_that_dir() -> None:
    (layout,) = catalog_repo_layouts(RepositoryLayout(kind=RepoKind.OBJECT_STORE, repo_root=""))
    assert layout.repo_root == ""
    assert layout.repo_id is None


def test_catalog_repo_layouts_of_a_bucket_with_no_catalogs_is_empty() -> None:
    assert catalog_repo_layouts(RepositoryLayout(kind=RepoKind.OBJECT_STORE, repo_root="", catalog_ids=[])) == []
