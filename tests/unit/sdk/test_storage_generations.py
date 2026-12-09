"""Unit tests for ``synology_apm_repo.sdk.storage.generations``'s
``Generations`` over real files under ``tmp_path`` (directory listing plus
generation-number arithmetic). ``tests/integration/sdk/test_storage_generations.py``
is the real-data counterpart."""

from __future__ import annotations

from pathlib import Path

import pytest

from support.format_builders import repo_transaction_bytes
from support.store_fakes import CountingStore
from synology_apm_repo.sdk.errors import NotFoundError
from synology_apm_repo.sdk.storage.base import Entry, ObjectStore
from synology_apm_repo.sdk.storage.dircache import DirCache
from synology_apm_repo.sdk.storage.generations import Generations
from synology_apm_repo.sdk.storage.layout import RepoKind, RepoLayout
from synology_apm_repo.sdk.storage.local import LocalFsStore

_OBJECT_STORE = RepoLayout(kind=RepoKind.OBJECT_STORE, repo_root="")


def _generations(store: ObjectStore, layout: RepoLayout = _OBJECT_STORE) -> Generations:
    return Generations(store, layout, DirCache(store))


async def _resolve(root: Path, name: str) -> str:
    return await _generations(LocalFsStore(root)).resolve("db", name)


def _write_transactions(root: Path, filename_to_txn_id: dict[int, int]) -> None:
    d = root / "repo_transactions"
    d.mkdir(parents=True, exist_ok=True)
    for filename_n, txn_id in filename_to_txn_id.items():
        (d / f"repo_transaction.{filename_n}").write_bytes(repo_transaction_bytes({"transaction_id": txn_id}))


class TestLatestTransactionId:
    async def test_reads_the_embedded_id_not_the_filename(self, tmp_path: Path) -> None:
        # A file's embedded transaction_id runs ahead of its filename's number.
        _write_transactions(tmp_path, {73: 75, 96: 98, 98: 100})
        store = LocalFsStore(tmp_path)
        assert await _generations(store).latest_transaction_id() == 100

    async def test_picks_the_largest_filename_not_the_largest_embedded_id(self, tmp_path: Path) -> None:
        # The latest file (by filename) holds the latest committed transaction,
        # whatever ids the other files embed.
        _write_transactions(tmp_path, {5: 999, 10: 50})
        store = LocalFsStore(tmp_path)
        assert await _generations(store).latest_transaction_id() == 50

    async def test_no_transaction_files_raises_not_found(self, tmp_path: Path) -> None:
        (tmp_path / "repo_transactions").mkdir()
        store = LocalFsStore(tmp_path)
        with pytest.raises(NotFoundError, match=r"no repo_transaction\.<N> files found"):
            await _generations(store).latest_transaction_id()

    async def test_missing_directory_raises_not_found(self, tmp_path: Path) -> None:
        store = LocalFsStore(tmp_path)
        with pytest.raises(NotFoundError, match="no such directory"):
            await _generations(store).latest_transaction_id()


class TestResolveGenerationPrimaryTables:
    async def test_no_suffixed_variant_falls_back_to_bare_name(self, tmp_path: Path) -> None:
        (tmp_path / "db").mkdir()
        (tmp_path / "db" / "file_map").write_bytes(b"")
        path = await _resolve(tmp_path, "file_map")
        assert path == "db/file_map"

    async def test_picks_the_largest_generation_strictly_less_than_latest_txn(self, tmp_path: Path) -> None:
        _write_transactions(tmp_path, {96: 98, 98: 100})
        db = tmp_path / "db"
        db.mkdir()
        for n in (73, 75, 78, 81, 84, 86, 89, 91, 93, 96, 98):
            (db / f"file_map.{n}").write_bytes(b"")
        # A generation >= latest_txn (100) also present — must be excluded.
        (db / "file_map.100").write_bytes(b"")
        path = await _resolve(tmp_path, "file_map")
        assert path == "db/file_map.98"

    async def test_no_generation_committed_yet_raises_not_found(self, tmp_path: Path) -> None:
        _write_transactions(tmp_path, {5: 10})
        db = tmp_path / "db"
        db.mkdir()
        (db / "file_map.10").write_bytes(b"")  # not strictly less than latest_txn=10
        (db / "file_map.15").write_bytes(b"")  # ahead of latest_txn entirely
        with pytest.raises(NotFoundError, match="no 'file_map' generation is committed"):
            await _resolve(tmp_path, "file_map")


class TestResolveGenerationSupplementalTables:
    async def test_picks_the_largest_generation_with_a_suppl_marker(self, tmp_path: Path) -> None:
        db = tmp_path / "db"
        db.mkdir()
        for n in range(11):
            (db / f"connection_config.{n}").write_bytes(b"")
        suppl = tmp_path / "suppl_transaction_ids"
        suppl.mkdir()
        for n in range(11):
            (suppl / str(n)).write_bytes(b"")
        path = await _resolve(tmp_path, "connection_config")
        assert path == "db/connection_config.10"

    async def test_a_name_with_non_ascii_digits_is_not_a_generation_or_marker(self, tmp_path: Path) -> None:
        db = tmp_path / "db"
        db.mkdir()
        for name in ("connection_config.1", "connection_config.\u00b2", "connection_config.\u0669"):
            (db / name).write_bytes(b"")
        suppl = tmp_path / "suppl_transaction_ids"
        suppl.mkdir()
        for name in ("1", "\u00b2", "\u0669"):
            (suppl / name).write_bytes(b"")
        path = await _resolve(tmp_path, "connection_config")
        assert path == "db/connection_config.1"

    async def test_unrelated_numbering_from_repo_transactions_is_ignored(self, tmp_path: Path) -> None:
        # A supplemental table's generations are a sequence independent of
        # repo_transactions/, which a supplemental lookup never consults.
        db = tmp_path / "db"
        db.mkdir()
        (db / "connection_config.0").write_bytes(b"")
        (db / "connection_config.3").write_bytes(b"")
        suppl = tmp_path / "suppl_transaction_ids"
        suppl.mkdir()
        (suppl / "0").write_bytes(b"")
        (suppl / "3").write_bytes(b"")
        # No repo_transactions/ directory exists at all — must not raise.
        path = await _resolve(tmp_path, "connection_config")
        assert path == "db/connection_config.3"

    async def test_generation_with_no_matching_marker_raises_not_found(self, tmp_path: Path) -> None:
        db = tmp_path / "db"
        db.mkdir()
        (db / "connection_config.5").write_bytes(b"")
        suppl = tmp_path / "suppl_transaction_ids"
        suppl.mkdir()
        (suppl / "0").write_bytes(b"")  # 5 has no marker
        with pytest.raises(NotFoundError, match="no 'connection_config' generation has a matching supplemental marker"):
            await _resolve(tmp_path, "connection_config")


class TestPathJoining:
    async def test_bare_repo_root_does_not_produce_a_leading_slash(self, tmp_path: Path) -> None:
        # Under a bare repo root (repo_root == "", an OBJECT_STORE repoId root) the
        # directory is plain "db": the result must be "db/file_map", never
        # "/db/file_map", which LocalFsStore's escape guard rejects.
        (tmp_path / "db").mkdir()
        (tmp_path / "db" / "file_map").write_bytes(b"")
        path = await _resolve(tmp_path, "file_map")
        assert not path.startswith("/")
        assert await LocalFsStore(tmp_path).exists(path)


class TestOneSnapshot:
    async def test_every_resolution_shares_one_transaction_read_and_one_listing_per_directory(
        self, tmp_path: Path
    ) -> None:
        _write_transactions(tmp_path, {1: 10})
        db = tmp_path / "db"
        db.mkdir()
        for name in ("file_map.3", "repo_info.4", "copy_target_version.2", "workload_config.2"):
            (db / name).write_bytes(b"")
        (tmp_path / "suppl_transaction_ids").mkdir()
        (tmp_path / "suppl_transaction_ids" / "2").write_bytes(b"")
        store = CountingStore(LocalFsStore(tmp_path))
        listed: list[str] = []
        real_listdir = LocalFsStore.listdir

        async def spying(self: LocalFsStore, path: str) -> list[Entry]:
            listed.append(path)
            return await real_listdir(self, path)

        generations = _generations(store)
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(LocalFsStore, "listdir", spying)
            paths = [
                await generations.resolve("db", name)
                for name in ("file_map", "repo_info", "copy_target_version", "workload_config")
            ]

        assert paths == ["db/file_map.3", "db/repo_info.4", "db/copy_target_version.2", "db/workload_config.2"]
        assert store.read_count == 1
        assert sorted(listed) == ["db", "repo_transactions", "suppl_transaction_ids"]

    async def test_a_commit_after_the_first_read_is_not_seen_until_invalidate(self, tmp_path: Path) -> None:
        _write_transactions(tmp_path, {1: 10})
        db = tmp_path / "db"
        db.mkdir()
        (db / "file_map.9").write_bytes(b"")
        (db / "file_map.11").write_bytes(b"")
        generations = _generations(LocalFsStore(tmp_path))
        assert await generations.resolve("db", "file_map") == "db/file_map.9"

        _write_transactions(tmp_path, {2: 12})
        assert await generations.resolve("db", "file_map") == "db/file_map.9"
        generations.invalidate()
        assert await generations.resolve("db", "file_map") == "db/file_map.11"


class TestVaultLayout:
    async def test_a_vault_resolves_by_the_largest_sequence_suffix(self, tmp_path: Path) -> None:
        # A vault has no transaction log: no repo_transactions/ exists here.
        (tmp_path / "repo_info.1").write_bytes(b"")
        (tmp_path / "repo_info.3").write_bytes(b"")
        vault = RepoLayout(kind=RepoKind.VAULT, repo_root="")
        assert await _generations(LocalFsStore(tmp_path), vault).resolve("", "repo_info") == "repo_info.3"
