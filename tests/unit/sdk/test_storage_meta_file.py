"""Unit tests for ``synology_apm_repo.sdk.storage.meta_file``."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from support.format_builders import ahlt_envelope_bytes
from support.store_fakes import WrappingStore
from synology_apm_repo.sdk import Admit
from synology_apm_repo.sdk.errors import DataCorruptError, FormatError
from synology_apm_repo.sdk.storage.base import ObjectStore
from synology_apm_repo.sdk.storage.local import LocalFsStore
from synology_apm_repo.sdk.storage.meta_file import MetaFile

_KEY = bytes(range(32))
#: Near the 128-bit wrap, so a read deep into the file carries the counter over.
_IV = b"\xff" * 15 + b"\xf0"
_PLAIN = os.urandom(1000)


def _write(tmp_path: Path, data: bytes) -> LocalFsStore:
    (tmp_path / "meta").mkdir()
    (tmp_path / "meta" / "disk.img.delta").write_bytes(data)
    return LocalFsStore(tmp_path)


@pytest.fixture
def enveloped(tmp_path: Path) -> LocalFsStore:
    return _write(tmp_path, ahlt_envelope_bytes(_PLAIN, vault_key=_KEY, iv=_IV))


class _RangeLog(WrappingStore):
    """Logs each ``read()``'s ``(path, offset, length)``."""

    def __init__(self, backing: ObjectStore) -> None:
        super().__init__(backing)
        self.reads: list[tuple[str, int, int | None]] = []

    async def read(self, path: str, offset: int = 0, length: int | None = None, *, admit: Admit = Admit.CACHE) -> bytes:
        self.reads.append((path, offset, length))
        return await super().read(path, offset, length, admit=admit)


class TestEnveloped:
    async def test_the_whole_file_reads_as_its_plaintext(self, enveloped: LocalFsStore) -> None:
        file = await MetaFile.open(enveloped, "meta/disk.img.delta", vault_key=_KEY)
        assert (file.enveloped, file.size) == (True, len(_PLAIN))
        assert await file.read(0, file.size) == _PLAIN

    @pytest.mark.parametrize(("offset", "length"), [(1, 15), (15, 2), (7, 41), (16, 16), (333, 500), (999, 1)])
    async def test_an_unaligned_range_reads_as_its_plaintext(
        self, enveloped: LocalFsStore, offset: int, length: int
    ) -> None:
        file = await MetaFile.open(enveloped, "meta/disk.img.delta", vault_key=_KEY)
        assert await file.read(offset, length) == _PLAIN[offset : offset + length]

    async def test_a_read_past_the_end_is_short(self, enveloped: LocalFsStore) -> None:
        file = await MetaFile.open(enveloped, "meta/disk.img.delta", vault_key=_KEY)
        assert await file.read(990, 100) == _PLAIN[990:]
        assert await file.read(1000, 10) == b""

    async def test_a_caller_size_is_kept(self, enveloped: LocalFsStore) -> None:
        file = await MetaFile.open(enveloped, "meta/disk.img.delta", vault_key=_KEY, size=64)
        assert file.size == 64

    async def test_a_read_fetches_only_its_own_range(self, enveloped: LocalFsStore) -> None:
        store = _RangeLog(enveloped)
        file = await MetaFile.open(store, "meta/disk.img.delta", vault_key=_KEY, size=len(_PLAIN))
        store.reads.clear()
        await file.read(500, 20)
        assert store.reads == [("meta/disk.img.delta", 564, 20)]

    async def test_without_a_vault_key_it_is_corrupt(self, enveloped: LocalFsStore) -> None:
        with pytest.raises(DataCorruptError, match="aHlT-enveloped but the repository has no vault key"):
            await MetaFile.open(enveloped, "meta/disk.img.delta", vault_key=None)

    async def test_a_bad_header_crc_is_corrupt(self, tmp_path: Path) -> None:
        data = bytearray(ahlt_envelope_bytes(_PLAIN, vault_key=_KEY, iv=_IV))
        data[30] ^= 1
        store = _write(tmp_path, bytes(data))
        with pytest.raises(DataCorruptError, match="CRC mismatch"):
            await MetaFile.open(store, "meta/disk.img.delta", vault_key=_KEY)

    async def test_a_magic_without_a_whole_header_is_a_format_error(self, tmp_path: Path) -> None:
        store = _write(tmp_path, b"aHlT" + bytes(20))
        with pytest.raises(FormatError, match="header too short"):
            await MetaFile.open(store, "meta/disk.img.delta", vault_key=_KEY)


class TestPlain:
    async def test_a_plain_file_reads_unchanged(self, tmp_path: Path) -> None:
        store = _write(tmp_path, b"CbTT" + _PLAIN)
        file = await MetaFile.open(store, "meta/disk.img.delta", vault_key=_KEY)
        assert (file.enveloped, file.size) == (False, 4 + len(_PLAIN))
        assert await file.read(0, 4) == b"CbTT"
        assert await file.read(5, 30) == _PLAIN[1:31]

    async def test_a_plain_file_needs_no_vault_key(self, tmp_path: Path) -> None:
        store = _write(tmp_path, b"CbTT")
        file = await MetaFile.open(store, "meta/disk.img.delta", vault_key=None)
        assert await file.read(0, 10) == b"CbTT"

    async def test_a_negative_offset_raises(self, tmp_path: Path) -> None:
        file = await MetaFile.open(_write(tmp_path, b"CbTT"), "meta/disk.img.delta", vault_key=None)
        with pytest.raises(ValueError, match="non-negative"):
            await file.read(-1, 1)
