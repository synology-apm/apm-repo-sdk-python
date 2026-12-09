"""``cache info|clear``, and the disk cache the global options give a
command reading a profile's store."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from inline_snapshot import snapshot

from support.cli import invoke
from synology_apm_repo.sdk import DiskCache
from synology_apm_repo.sdk.profiles import Profile, S3ProfileConfig
from synology_apm_repo.sdk.profiles.config_file import write_profiles
from synology_apm_repo.sdk.storage.block_cache import _block_path, _hash_hex
from unit.cli.session_fakes import install_fake_session

_CONFIG = S3ProfileConfig(bucket="example-bucket")


def _put_blocks(cache_dir: Path, identity: str, count: int) -> None:
    root = cache_dir / _hash_hex(identity)
    for i in range(count):
        path = _block_path(root, f"{'0' * 32}-100-76-{i}")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * 1024)


@pytest.fixture
def in_tmp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Runs in ``tmp_path``, with profile ``a`` saved for ``_CONFIG``'s bucket."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    write_profiles({"a": Profile("a", _CONFIG)}, config_dir=tmp_path / "config" / "synology-apm-repo")

    async def store_from_profile(name: str) -> object:
        return object()

    monkeypatch.setattr("synology_apm_repo.cli.repo_session.store_from_profile", store_from_profile)
    return tmp_path


def test_info_counts_every_store_s_blocks_or_one_profile_s(in_tmp: Path) -> None:
    _put_blocks(in_tmp / "cache", _CONFIG.descriptor().cache_identity, 2)
    _put_blocks(in_tmp / "cache", "another store", 1)

    assert invoke(["--disk-cache-dir", "cache", "cache", "info"]).stdout == snapshot(
        'Disk cache "cache": 3.0 KiB in 3 blocks of 10.0 GiB\n'
    )
    result = invoke(
        ["--json", "--disk-cache-dir", "cache", "--disk-cache-mib", "64", "cache", "info", "--profile", "a"]
    )
    assert json.loads(result.stdout) == snapshot(
        {"dir": "cache", "profile": "a", "blocks": 2, "bytes": 2048, "max_bytes": 67108864}
    )


def test_clear_deletes_one_profile_s_blocks_or_every_store_s(in_tmp: Path) -> None:
    _put_blocks(in_tmp / "cache", _CONFIG.descriptor().cache_identity, 2)
    _put_blocks(in_tmp / "cache", "another store", 1)

    assert invoke(["--disk-cache-dir", "cache", "cache", "clear", "--profile", "a"]).stdout == snapshot(
        'Cleared 2.0 KiB in 2 blocks from the disk cache "cache"\n'
    )
    assert json.loads(invoke(["--json", "--disk-cache-dir", "cache", "cache", "clear"]).stdout) == snapshot(
        {"dir": "cache", "profile": None, "blocks": 1, "bytes": 1024, "kept_blocks": 0}
    )
    assert list((in_tmp / "cache").rglob("*.blk")) == []


def test_a_profile_s_store_is_read_through_the_disk_cache_the_options_give(
    in_tmp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = install_fake_session(monkeypatch)

    invoke(["--disk-cache-dir", "cache", "--disk-cache-mib", "100", "ls", "--profile", "a", ""], exit_code=None)
    invoke(["--no-disk-cache", "ls", "--profile", "a", ""], exit_code=None)
    invoke(["ls", str(in_tmp)], exit_code=None)

    cached, unasked, local = (call["disk_cache"] for call in session.open_calls)
    assert isinstance(cached, DiskCache)
    assert (cached.dir, cached.max_bytes) == (Path("cache"), 100 << 20)
    assert (unasked, local) == (None, None)


def test_a_disk_cache_directory_that_cannot_be_used_fails_and_the_default_one_is_skipped(
    in_tmp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = install_fake_session(monkeypatch)
    (in_tmp / "file").write_bytes(b"")
    monkeypatch.setenv("SYNOLOGY_APM_REPO_DISK_CACHE_DIR", str(in_tmp / "file" / "cache"))

    named = invoke(["--disk-cache-dir", "file/cache", "ls", "--profile", "a", ""], exit_code=1)
    assert f"--disk-cache-dir {str(Path('file', 'cache'))!r} cannot be used" in named.output
    default = invoke(["ls", "--profile", "a", ""], exit_code=None)
    assert "warning: reading without the disk cache" in default.stderr
    assert [call["disk_cache"] for call in session.open_calls] == [None]


def test_a_disk_cache_directory_needs_a_profile(in_tmp: Path) -> None:
    result = invoke(["--disk-cache-dir", "cache", "ls", str(in_tmp)], exit_code=1)
    assert "--disk-cache-dir caches a remote store; it needs --profile" in result.output


def test_no_disk_cache_contradicts_a_directory(in_tmp: Path) -> None:
    result = invoke(["--no-disk-cache", "--disk-cache-dir", "cache", "cache", "info"], exit_code=2)
    assert "contradict" in result.output
