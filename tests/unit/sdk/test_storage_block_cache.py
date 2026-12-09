"""``DiskCache``: blocks of listed repository files of remote stores kept on
local disk, shared by every store and process using the directory."""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from support.fakes import unchecked_fake
from support.store_fakes import CloseCountingStore
from synology_apm_repo.sdk import Admit
from synology_apm_repo.sdk.api.session import Session
from synology_apm_repo.sdk.storage import (
    DiskCache,
    DiskCacheClearing,
    DiskCacheUsage,
    LocalFsStore,
    ObjectStore,
    S3Store,
    TraceEvent,
    TracingStore,
    clear_disk_cache,
    default_disk_cache_dir,
    disk_cache_usage,
)
from synology_apm_repo.sdk.storage.block_cache import (
    BLOCK_SIZE,
    EVICT_LOCK,
    CachingStore,
    CachingStoreDescriptor,
    _evict_lock,
    _kept_kind,
)
from synology_apm_repo.sdk.storage.s3 import S3StoreDescriptor
from synology_apm_repo.sdk.storage.store_descriptor import describe_store, rebuild_store
from unit.sdk.storage_fakes import FakeS3Client

BUCKET = "pool/0/7.buk"
DB = "db/file_meta.263"
OTHER = "repo_info"

#: Two and a half blocks.
DATA = bytes(i % 251 for i in range(BLOCK_SIZE * 5 // 2))
#: Five blocks.
BIG = bytes(i % 241 for i in range(BLOCK_SIZE * 5))
#: A block on disk: its bytes and their CRC.
ON_DISK = BLOCK_SIZE + 4
DAY = 24 * 3600.0


class _Remote:
    """A bucket of a fake S3 endpoint, counting and logging the reads that
    reach it; ``store`` opens it as a profile would, so it is describable."""

    def __init__(self, data: dict[str, bytes], bucket: str = "b") -> None:
        self.bucket = bucket
        self.client = FakeS3Client()
        for key, value in data.items():
            self.client.seed(bucket, key, value)
        self.ranges: list[str] = []
        get_object = self.client.get_object

        async def counting(**kwargs: Any) -> dict[str, Any]:
            self.ranges.append(kwargs["Range"])
            return await get_object(**kwargs)

        self.client.get_object = counting  # type: ignore[method-assign]
        self.descriptor = S3StoreDescriptor(bucket, {"endpoint_url": f"https://{bucket}.example.com"})
        self.store = self.descriptor.build()

    @property
    def reads(self) -> int:
        return len(self.ranges)


class _ClientContext:
    def __init__(self, client: FakeS3Client) -> None:
        self._client = client

    async def __aenter__(self) -> FakeS3Client:
        return self._client

    async def __aexit__(self, *exc_info: object) -> None:
        pass


@pytest.fixture
def remote(monkeypatch: pytest.MonkeyPatch) -> Callable[..., _Remote]:
    """Makes a ``_Remote``; its ``S3Store`` reaches the fake client through a
    patched ``aioboto3.Session``."""
    clients: dict[str, FakeS3Client] = {}

    @unchecked_fake("aioboto3's Session")
    class _FakeSession:
        def client(self, service_name: str, **kwargs: Any) -> _ClientContext:
            return _ClientContext(clients[kwargs["endpoint_url"]])

    monkeypatch.setattr("aioboto3.Session", _FakeSession)

    def make(data: dict[str, bytes], bucket: str = "b") -> _Remote:
        made = _Remote(data, bucket)
        clients[f"https://{bucket}.example.com"] = made.client
        return made

    return make


async def _cached(cache: DiskCache, remote: _Remote, store: ObjectStore | None = None) -> CachingStore:
    cached = CachingStore(remote.store if store is None else store, cache, remote.descriptor.cache_identity)
    await cached.listdir("pool/0")
    await cached.listdir("db")
    return cached


def _blocks(cache_dir: Path) -> list[Path]:
    return sorted(cache_dir.rglob("*.blk"))


def _age(paths: list[Path], seconds: float) -> None:
    then = time.time() - seconds
    for path in paths:
        os.utime(path, (then, then))


class TestKeptKind:
    @pytest.mark.parametrize(
        ("path", "kind"),
        [
            ("pool/0/7.buk", "bucket"),
            ("pool/0/7.buk.3", "bucket"),
            ("a/5.com/0/c3", "composition"),
            ("a/5.com/0/c3.2", "composition"),
            ("db/file_meta.263", "database"),
            ("x/copy_meta_file/9/target.db", "database"),
            ("repo_info", None),
            ("pool/0/x.buk", None),
            ("a/5/0/c3", None),
        ],
    )
    def test_names_bucket_composition_and_database_files(self, path: str, kind: str | None) -> None:
        assert _kept_kind(path) == kind


class TestWrapping:
    async def test_a_store_naming_no_identity_is_read_as_it_is(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        session = Session(disk_cache=await DiskCache.open(tmp_path / "cache"))
        local = LocalFsStore(tmp_path)
        injected = S3Store("b", client=FakeS3Client())
        assert session._wrapped(local, None) is local
        assert session._wrapped(injected, None) is injected

    async def test_a_session_without_a_cache_reads_a_remote_store_as_it_is(
        self, remote: Callable[..., _Remote]
    ) -> None:
        store = remote({BUCKET: DATA}).store
        assert Session()._wrapped(store, None) is store

    async def test_a_traced_remote_store_is_cached_and_its_trace_shows_only_store_reads(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        session = Session(disk_cache=await DiskCache.open(tmp_path / "cache"))
        events: list[TraceEvent] = []
        store = session._wrapped(remote({BUCKET: DATA}).store, events.append)
        assert isinstance(store, CachingStore)
        await store.listdir("pool/0")
        await store.read(BUCKET, 0, 100)
        await store.read(BUCKET, 0, 100)
        assert [e.method for e in events] == ["listdir", "read"]

    async def test_a_directory_that_cannot_be_made_fails_to_open(self, tmp_path: Path) -> None:
        (tmp_path / "file").write_bytes(b"")
        with pytest.raises(OSError):
            await DiskCache.open(tmp_path / "file" / "cache")

    async def test_a_session_closes_the_store_a_cached_discovery_read(self, tmp_path: Path) -> None:
        store = CloseCountingStore()
        async with Session(disk_cache=await DiskCache.open(tmp_path / "cache")) as session:
            assert await session.open(store) == []
        assert store.close_count == 1


class TestDescriptor:
    async def test_a_worker_rebuilds_the_store_through_the_same_cache(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        first = remote({BUCKET: DATA})
        cache = await DiskCache.open(tmp_path, max_bytes=1 << 30)
        store = await _cached(cache, first)
        await store.read(BUCKET, 0, BLOCK_SIZE)

        descriptor = describe_store(store)
        assert descriptor == CachingStoreDescriptor(first.descriptor, tmp_path, 1 << 30)
        assert descriptor.cache_identity is None
        rebuilt = rebuild_store(descriptor)
        assert isinstance(rebuilt, CachingStore)
        await rebuilt.listdir("pool/0")
        assert await rebuilt.read(BUCKET, 0, BLOCK_SIZE) == DATA[:BLOCK_SIZE]
        assert first.reads == 1

    async def test_a_cached_trace_is_not_describable(self, tmp_path: Path, remote: Callable[..., _Remote]) -> None:
        first = remote({BUCKET: DATA})
        traced = TracingStore(first.store, lambda _event: None)
        assert describe_store(await _cached(await DiskCache.open(tmp_path), first, traced)) is None


class TestReads:
    async def test_a_listed_file_s_blocks_serve_another_process_without_a_request(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        first = remote({BUCKET: DATA})
        store = await _cached(await DiskCache.open(tmp_path), first)
        assert await store.read(BUCKET, 10, BLOCK_SIZE) == DATA[10 : BLOCK_SIZE + 10]
        assert first.reads == 1

        second = remote({BUCKET: DATA}, "b")
        store = await _cached(await DiskCache.open(tmp_path), second)
        assert await store.read(BUCKET, 20, BLOCK_SIZE) == DATA[20 : BLOCK_SIZE + 20]
        assert second.reads == 0

    async def test_an_unlisted_file_or_one_not_kept_is_read_from_the_store(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        source = remote({BUCKET: DATA, OTHER: b"info"})
        store = CachingStore(source.store, await DiskCache.open(tmp_path), source.descriptor.cache_identity)
        assert await store.read(BUCKET, 0, 16) == DATA[:16]
        await store.listdir("")
        assert await store.read(OTHER) == b"info"
        assert _blocks(tmp_path) == []

    async def test_a_rewritten_file_is_fetched_again(self, tmp_path: Path, remote: Callable[..., _Remote]) -> None:
        source = remote({BUCKET: DATA})
        store = await _cached(await DiskCache.open(tmp_path), source)
        await store.read(BUCKET, 0, 16)
        source.client.seed("b", BUCKET, DATA[::-1])
        await store.listdir("pool/0")
        assert await store.read(BUCKET, 0, 16) == DATA[::-1][:16]
        assert source.reads == 2

    async def test_a_damaged_block_is_fetched_again(self, tmp_path: Path, remote: Callable[..., _Remote]) -> None:
        source = remote({BUCKET: DATA})
        store = await _cached(await DiskCache.open(tmp_path), source)
        await store.read(BUCKET, 0, 16)
        [block] = _blocks(tmp_path)
        block.write_bytes(b"x" + block.read_bytes()[1:])
        assert await store.read(BUCKET, 0, 16) == DATA[:16]
        assert source.reads == 2

    async def test_a_file_s_last_block_is_kept_but_one_shorter_than_listed_is_not(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        source = remote({BUCKET: DATA})
        store = await _cached(await DiskCache.open(tmp_path), source)
        assert await store.read(BUCKET, 2 * BLOCK_SIZE, BLOCK_SIZE) == DATA[2 * BLOCK_SIZE :]
        assert len(_blocks(tmp_path)) == 1
        source.client.seed("b", BUCKET, DATA[: BLOCK_SIZE + 10])
        assert await store.read(BUCKET, BLOCK_SIZE, 100) == DATA[BLOCK_SIZE : BLOCK_SIZE + 10]
        assert len(_blocks(tmp_path)) == 1

    async def test_a_long_read_is_kept(self, tmp_path: Path, remote: Callable[..., _Remote]) -> None:
        source = remote({BUCKET: BIG})
        store = await _cached(await DiskCache.open(tmp_path), source)
        assert await store.read(BUCKET, 0, len(BIG)) == BIG
        assert len(_blocks(tmp_path)) == 5
        assert await store.read(BUCKET, 0, len(BIG)) == BIG
        assert source.reads == 1

    async def test_a_read_not_to_keep_serves_the_blocks_kept_and_adds_none(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        source = remote({BUCKET: BIG})
        store = await _cached(await DiskCache.open(tmp_path), source)
        assert await store.read(BUCKET, 10, 2 * BLOCK_SIZE, admit=Admit.PASS) == BIG[10 : 2 * BLOCK_SIZE + 10]
        assert _blocks(tmp_path) == []
        assert source.ranges == [f"bytes=10-{2 * BLOCK_SIZE + 9}"]

        await store.read(BUCKET, 0, 2 * BLOCK_SIZE)
        assert len(_blocks(tmp_path)) == 2
        source.ranges.clear()
        assert await store.read(BUCKET, 10, 3 * BLOCK_SIZE, admit=Admit.PASS) == BIG[10 : 3 * BLOCK_SIZE + 10]
        # Only the bytes past the kept blocks, exactly, and nothing more kept.
        assert source.ranges == [f"bytes={2 * BLOCK_SIZE}-{3 * BLOCK_SIZE + 9}"]
        assert len(_blocks(tmp_path)) == 2

        source.ranges.clear()
        assert await store.read(BUCKET, 5, BLOCK_SIZE, admit=Admit.PASS) == BIG[5 : BLOCK_SIZE + 5]
        assert source.ranges == []

    async def test_a_listed_database_file_is_read_whole_through_blocks(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        source = remote({DB: DATA})
        store = await _cached(await DiskCache.open(tmp_path), source)
        assert await store.read(DB) == DATA
        assert await store.read(DB) == DATA
        assert source.reads == 1


class TestEviction:
    async def test_every_store_s_blocks_stay_within_the_size_together(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        # A cache evicts after each write past a sixty-fourth of its size.
        cache = await DiskCache.open(tmp_path, max_bytes=3 * ON_DISK)
        await (await _cached(cache, remote({BUCKET: DATA}, "one"))).read(BUCKET, 0, 2 * BLOCK_SIZE)
        _age(_blocks(tmp_path), 2 * 3600)
        await (await _cached(cache, remote({BUCKET: DATA}, "two"))).read(BUCKET, 0, 2 * BLOCK_SIZE)
        kept = _blocks(tmp_path)
        assert len(kept) == 3
        assert len({block.parents[1] for block in kept}) == 2

    async def test_opening_evicts_what_is_past_the_size(self, tmp_path: Path, remote: Callable[..., _Remote]) -> None:
        await (await _cached(await DiskCache.open(tmp_path), remote({BUCKET: DATA}))).read(BUCKET, 0, len(DATA))
        assert len(_blocks(tmp_path)) == 3
        await DiskCache.open(tmp_path, max_bytes=ON_DISK)
        assert len(_blocks(tmp_path)) == 1

    async def test_while_another_process_evicts_a_writer_leaves_the_round_to_it(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        cache = await DiskCache.open(tmp_path, max_bytes=ON_DISK)
        store = await _cached(cache, remote({BUCKET: DATA}))
        with _evict_lock(tmp_path) as held:
            assert held
            await store.read(BUCKET, 0, len(DATA))
        assert len(_blocks(tmp_path)) == 3

    async def test_opening_deletes_unused_blocks_and_crashed_writes_of_every_store(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        cache = await DiskCache.open(tmp_path)
        await (await _cached(cache, remote({BUCKET: DATA}, "one"))).read(BUCKET, 0, 2 * BLOCK_SIZE)
        await (await _cached(cache, remote({BUCKET: DATA}, "two"))).read(BUCKET, 0, BLOCK_SIZE)
        blocks = _blocks(tmp_path)
        temp = blocks[0].parent / ".tmpcrashed"
        temp.write_bytes(b"x")
        _age([*blocks[:2], temp], 31 * DAY)

        await DiskCache.open(tmp_path)
        assert _blocks(tmp_path) == blocks[2:]
        assert not temp.exists()
        assert (tmp_path / EVICT_LOCK).exists()


class TestUsageAndClear:
    async def test_count_and_delete_one_store_s_blocks_or_every_one_s(
        self, tmp_path: Path, remote: Callable[..., _Remote]
    ) -> None:
        cache = await DiskCache.open(tmp_path)
        one, two = remote({BUCKET: DATA}, "one"), remote({BUCKET: DATA}, "two")
        await (await _cached(cache, one)).read(BUCKET, 0, 2 * BLOCK_SIZE)
        await (await _cached(cache, two)).read(BUCKET, 0, BLOCK_SIZE)

        assert disk_cache_usage(tmp_path, one.descriptor.cache_identity) == DiskCacheUsage(2, 2 * ON_DISK)
        assert disk_cache_usage(tmp_path) == DiskCacheUsage(3, 3 * ON_DISK)
        assert clear_disk_cache(tmp_path, two.descriptor.cache_identity) == DiskCacheClearing(
            DiskCacheUsage(1, ON_DISK), DiskCacheUsage()
        )
        assert clear_disk_cache(tmp_path) == DiskCacheClearing(DiskCacheUsage(2, 2 * ON_DISK), DiskCacheUsage())
        assert disk_cache_usage(tmp_path / "none") == DiskCacheUsage()


# An absolute path on the host: a drive-less "/l" is relative on Windows.
ROOT = Path(Path.cwd().anchor)


class TestDefaultDir:
    @pytest.mark.parametrize(
        ("platform", "env", "expected"),
        [
            ("win32", {"LOCALAPPDATA": str(ROOT / "l")}, str(ROOT / "l")),
            ("darwin", {}, "/h/Library/Caches"),
            ("linux", {"XDG_CACHE_HOME": str(ROOT / "x")}, str(ROOT / "x")),
            ("linux", {"XDG_CACHE_HOME": "relative"}, "/h/.cache"),
        ],
    )
    def test_is_under_the_user_cache_folder(
        self, monkeypatch: pytest.MonkeyPatch, platform: str, env: dict[str, str], expected: str
    ) -> None:
        monkeypatch.setattr(sys, "platform", platform)
        monkeypatch.setattr(Path, "home", lambda: Path("/h"))
        for name in ["SYNOLOGY_APM_REPO_DISK_CACHE_DIR", "LOCALAPPDATA", "XDG_CACHE_HOME"]:
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        assert default_disk_cache_dir() == Path(expected) / "synology-apm-repo" / "disk-cache-python"

    def test_an_absolute_directory_in_the_environment_is_used_as_it_is(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SYNOLOGY_APM_REPO_DISK_CACHE_DIR", str(ROOT / "c"))
        assert default_disk_cache_dir() == ROOT / "c"
