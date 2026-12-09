"""``MetaFile``: one file under ``copy_meta_file/`` read by byte range, its
``aHlT`` envelope, if it has one, removed (FORMAT-SPEC.md: File-level
encryption).

``target.db`` and its sidecars are read whole through ``SqliteSource``'s
``peel()`` instead; this module serves the files read in ranges."""

from __future__ import annotations

from typing import Self

from ..errors import DataCorruptError
from ..format.crypto import ahlt_decrypt_at, ahlt_iv, is_ahlt
from ..format.headers import HEADER_LEN
from .base import ObjectStore


class MetaFile:
    """A ``copy_meta_file`` entry's plaintext, read by range. Build one with
    ``open``.

    An enveloped entry's plaintext starts at file offset 64, and each read
    decrypts only the bytes it fetches (AES-256-CTR, counter computed from
    the offset)."""

    def __init__(self, store: ObjectStore, path: str, size: int, *, iv: bytes | None, vault_key: bytes | None) -> None:
        self._store = store
        self.path = path
        self.size = size
        self._iv = iv
        self._vault_key = vault_key

    @classmethod
    async def open(cls, store: ObjectStore, path: str, *, vault_key: bytes | None, size: int | None = None) -> Self:
        """Open ``path``: its first 64 bytes say whether it is enveloped,
        and an envelope's header magic and CRC are checked here, once.

        Args:
            vault_key: The repository's VaultKey; ``None`` when it has none.
            size: The plaintext length, when the caller's records give it;
                else the store file's size, less the 64-byte header when
                enveloped.

        Raises:
            DataCorruptError: The file is enveloped and ``vault_key`` is
                ``None``, or its envelope header fails its magic or CRC
                check.
            FormatError: The file starts with the ``aHlT`` magic but is
                shorter than its 64-byte header.
        """
        head = await store.read(path, 0, HEADER_LEN)
        if not is_ahlt(head):
            return cls(store, path, size if size is not None else await store.size(path), iv=None, vault_key=None)
        if vault_key is None:
            raise DataCorruptError(f"{path} is aHlT-enveloped but the repository has no vault key", ref=path)
        iv = ahlt_iv(head)
        if size is None:
            size = max(await store.size(path) - HEADER_LEN, 0)
        return cls(store, path, size, iv=iv, vault_key=vault_key)

    @property
    def enveloped(self) -> bool:
        """Whether the file is ``aHlT``-enveloped."""
        return self._iv is not None

    async def read(self, offset: int, length: int) -> bytes:
        """Up to ``length`` plaintext bytes from ``offset``; fewer only where
        the store file ends.

        Raises:
            ValueError: ``offset`` is negative.
        """
        if offset < 0:
            raise ValueError(f"offset must be non-negative, got {offset}")
        if self._iv is None:
            return await self._store.read(self.path, offset, length)
        assert self._vault_key is not None
        data = await self._store.read(self.path, HEADER_LEN + offset, length)
        return ahlt_decrypt_at(self._vault_key, self._iv, offset, data)
