"""``LocalFileContentSource`` — a ``ContentSource`` over one store file under
``copy_meta_file/``, outside the dedup layer."""

from __future__ import annotations

from collections.abc import Buffer
from typing import Self, override

from ...dedup.dedup_file import (
    ReadIntoContent,
    read_into_length,
    writable_view,
)
from ...errors import FormatError
from ...storage.base import ObjectStore
from ...storage.meta_file import MetaFile


class LocalFileContentSource(ReadIntoContent):
    """A ``ContentSource`` reading a file directly from the store, not
    through the dedup layer — for the non-dedup descriptor files
    (``.vmx``/``.vmdk`` headers/``.delta``) under ``copy_meta_file/<dir>/``,
    whose plaintext it serves whether or not the file is ``aHlT``-enveloped
    (``storage.meta_file.MetaFile``).

    Build one with ``create``: a caller-unknown size is resolved there, since
    ``size`` must stay a sync property."""

    def __init__(self, file: MetaFile) -> None:
        self._file = file

    @classmethod
    async def create(cls, store: ObjectStore, path: str, size: int | None, *, vault_key: bytes | None = None) -> Self:
        """Open ``path`` (``MetaFile.open``); ``size`` is its plaintext length,
        or ``None`` to take it from the store.

        Raises:
            DataCorruptError: As ``MetaFile.open``.
            FormatError: As ``MetaFile.open``.
        """
        return cls(await MetaFile.open(store, path, vault_key=vault_key, size=size))

    @property
    @override
    def size(self) -> int | None:
        return self._file.size

    @override
    def once(self) -> Self:
        """See ``units.base.ContentSource.once``: this content itself."""
        return self

    @override
    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        """``ContentSource.read_into``: one store read, copied into ``buf``.

        Raises:
            FormatError: The store file is shorter than ``size``.
        """
        view = writable_view(buf)
        n = read_into_length(offset, view, self._file.size)
        if n == 0:
            return 0
        data = await self._file.read(offset, n)
        if len(data) < n:
            raise FormatError(
                f"store file holds {offset + len(data)} bytes, expected {self._file.size}", ref=self._file.path
            )
        view[:n] = data
        return n
