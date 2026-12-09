"""The committed ``tests/fixtures/tiny_*`` disk images, loaded once per test process, and
in-memory ``ContentSource``s over them.

Each image holds ``hello.txt`` and ``subdir/nested.txt`` (``nested file\\n``); the
``.raw.tar.gz`` ones are single-member sparse tars (``tar --format=gnu --sparse``), the
``.raw.gz`` ones plain gzip. Recipes:

- ``tiny_ext4.raw.tar.gz``: 8 MiB ext4 (``mke2fs -t ext4``, no journal).
- ``tiny_ntfs.raw.tar.gz``: 16 MiB NTFS (``mkntfs``, filled through ``ntfs-3g``).
- ``tiny_btrfs.raw.tar.gz``: 115 MiB Btrfs (``mkfs.btrfs -r <dir>``).
- ``tiny_btrfs_subvols.raw.tar.gz``: 115 MiB Btrfs with ``root`` and ``home`` subvolumes.
- ``tiny_xfs.raw.tar.gz``: 320 MiB XFS (``mkfs.xfs``).
- ``tiny_apfs_gpt.raw.gz``: 16 MiB GPT disk with one APFS partition (macOS ``hdiutil``).
- ``tiny_apfs_cloud_gpt.raw.gz``: 16 MiB GPT disk, APFS volume ``CloudFixture`` (macOS
  ``diskutil``) holding iCloud Drive's two file states: ``downloaded.txt`` (10000
  bytes) and ``cloud_only.txt`` (dataless, its ``SF_DATALESS`` flag written offline with
  the checksums recomputed; ``fsck_apfs -n`` passes); ``sparse.bin`` (8 KiB data, 16 KiB
  zeros, the first 8 KiB of them a sparse extent, 8 KiB data) and ``fragmented.bin``.
  Every file's content is ``pattern``'s.
- ``tiny_ext4_kinds.raw.gz``: 64 MiB ext4, fs-inspect's ``fixtures/ext/browse`` fixture
  (made by the Linux kernel; its ``manifest.txt`` lists the tree) as a plain image: fast,
  slow and dangling symbolic links, a hard link, ``dev/`` with a FIFO, a socket, a
  character and a block device. Holds no ``hello.txt``.

``two_volumes()`` is a disk made of the last: a GPT disk (``gpt_disk``) whose two partitions,
``alpha`` and ``beta``, each hold a copy of ``tiny_ext4_kinds.raw.gz``.
"""

from __future__ import annotations

import gzip
import struct
import tarfile
import uuid
import zlib
from collections.abc import Buffer, Sequence
from functools import cache
from pathlib import Path
from typing import Self

from support.fakes import faithful_to
from synology_apm_repo.sdk.dedup.dedup_file import (
    RandomAccessContent,
    ReadIntoContent,
    checked_reads,
    read_into_length,
    writable_view,
)
from synology_apm_repo.sdk.errors import ApmRepoError
from synology_apm_repo.sdk.units.base import ContentSource

_FIXTURES = Path(__file__).parent.parent / "fixtures"

HELLO = {
    "tiny_ext4.raw.tar.gz": b"hello from a real ext4 test fixture\n",
    "tiny_ntfs.raw.tar.gz": b"hello from a real ntfs test fixture\n",
    "tiny_btrfs.raw.tar.gz": b"hello from a real btrfs test fixture\n",
    "tiny_xfs.raw.tar.gz": b"hello from a real xfs test fixture\n",
}
NESTED = b"nested file\n"


@cache
def image(name: str) -> bytes:
    """``tests/fixtures/<name>``'s image bytes."""
    path = _FIXTURES / name
    if name.endswith(".tar.gz"):
        with tarfile.open(path, "r:gz") as tf:
            (member,) = tf.getmembers()
            extracted = tf.extractfile(member)
            assert extracted is not None
            return extracted.read()
    return gzip.decompress(path.read_bytes())


_SECTOR = 512

#: A GPT partition's type: Linux file system data.
LINUX_DATA = uuid.UUID("0fc63daf-8483-4772-8e79-3d69d8477de4")

#: A GPT partition's type: the EFI system partition.
EFI_SYSTEM = uuid.UUID("c12a7328-f81f-11d2-ba4b-00a0c93ec93b")

#: ``two_volumes()``'s disk and partition GUIDs, and each partition's volume key.
TWO_VOLUMES_DISK = uuid.UUID("6b6f5f00-0000-4000-8000-000000000000")
TWO_VOLUMES_PARTS = (
    uuid.UUID("6b6f5f00-0000-4000-8000-000000000001"),
    uuid.UUID("6b6f5f00-0000-4000-8000-000000000002"),
)
TWO_VOLUMES_KEYS = tuple(f"part-{guid}" for guid in TWO_VOLUMES_PARTS)

#: Where ``two_volumes()``'s partitions start, and how long each is (the ext4 image's size).
_FIRST_LBA = 2048
_VOLUME_BYTES = 64 << 20

#: ``two_volumes()``'s byte range of each volume, ``alpha`` then ``beta``.
TWO_VOLUMES_RANGES = tuple(
    range((_FIRST_LBA << 9) + i * _VOLUME_BYTES, (_FIRST_LBA << 9) + (i + 1) * _VOLUME_BYTES) for i in range(2)
)


def gpt_disk(
    disk_guid: uuid.UUID, partitions: Sequence[tuple[str, uuid.UUID, bytes]], *, types: Sequence[uuid.UUID] = ()
) -> bytes:
    """A GPT disk of 512-byte sectors: a protective MBR, the primary and backup headers and
    their 128 entries, and ``partitions`` (name, GUID, contents of whole sectors) one after
    another from 1 MiB on, 1 MiB free after the last; each of type ``types[i]``, else
    ``LINUX_DATA``."""
    entries = bytearray(128 * 128)
    lba = _FIRST_LBA
    placed: list[tuple[int, bytes]] = []
    for i, (name, guid, contents) in enumerate(partitions):
        assert len(contents) % _SECTOR == 0
        sectors = len(contents) // _SECTOR
        entries[i * 128 : (i + 1) * 128] = (
            (types[i] if i < len(types) else LINUX_DATA).bytes_le
            + guid.bytes_le
            + struct.pack("<QQQ", lba, lba + sectors - 1, 0)
            + name.encode("utf-16-le").ljust(72, b"\0")
        )
        placed.append((lba, contents))
        lba += sectors
    total = lba + _FIRST_LBA
    entries_crc = zlib.crc32(entries)

    def header(current: int, backup: int, entries_lba: int) -> bytes:
        fields = (b"EFI PART", 0x10000, 92, 0, 0, current, backup, 34, total - 34)
        head = struct.pack("<8sIIIIQQQQ16sQIII", *fields, disk_guid.bytes_le, entries_lba, 128, 128, entries_crc)
        return (head[:16] + struct.pack("<I", zlib.crc32(head)) + head[20:]).ljust(_SECTOR, b"\0")

    disk = bytearray(total * _SECTOR)
    disk[446:462] = struct.pack("<8BII", 0, 0, 2, 0, 0xEE, 0xFF, 0xFF, 0xFF, 1, min(total - 1, 0xFFFFFFFF))
    disk[510:512] = b"\x55\xaa"
    disk[_SECTOR : 2 * _SECTOR] = header(1, total - 1, 2)
    disk[2 * _SECTOR : 2 * _SECTOR + len(entries)] = entries
    for start, contents in placed:
        disk[start * _SECTOR : start * _SECTOR + len(contents)] = contents
    backup_entries = (total - 33) * _SECTOR
    disk[backup_entries : backup_entries + len(entries)] = entries
    disk[(total - 1) * _SECTOR :] = header(total - 1, 1, total - 33)
    return bytes(disk)


@cache
def two_volumes() -> bytes:
    """A GPT disk with two ext4 volumes, ``alpha`` and ``beta``, each a copy of
    ``tiny_ext4_kinds.raw.gz``: keys ``TWO_VOLUMES_KEYS``, bytes ``TWO_VOLUMES_RANGES``."""
    ext4 = image("tiny_ext4_kinds.raw.gz")
    assert len(ext4) == _VOLUME_BYTES
    names = ("alpha", "beta")
    return gpt_disk(TWO_VOLUMES_DISK, [(name, guid, ext4) for name, guid in zip(names, TWO_VOLUMES_PARTS, strict=True)])


def pattern(tag: bytes, size: int) -> bytes:
    """The APFS cloud fixture's file content: numbered lines, cut to ``size``."""
    return b"".join(b"%s %06d\n" % (tag, i) for i in range(size // 8 + 1))[:size]


@faithful_to(ContentSource)
class MemoryContent(ReadIntoContent):
    """A disk image held in memory, counting its reads; while ``failure`` is set, a read
    raises it; while ``fault`` (a byte range and an SDK error class) is set, a read reaching
    into the range raises that error; while ``ends_at`` is set, its bytes stop there though
    its size does not (a read past it comes back short)."""

    def __init__(self, data: bytes, *, fault: tuple[range, type[ApmRepoError]] | None = None) -> None:
        self._data = data
        self.reads = 0
        self.failure: BaseException | None = None
        self.fault = fault
        self.ends_at: int | None = None

    @property
    def size(self) -> int:
        return len(self._data)

    def once(self) -> Self:
        return self

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        self.reads += 1
        if self.failure is not None:
            raise self.failure
        view = writable_view(buf)
        n = read_into_length(offset, view, len(self._data))
        if self.fault is not None:
            where, error = self.fault
            if offset < where.stop and offset + n > where.start:
                raise error(f"bytes {offset}..{offset + n} fail as told")
        if self.ends_at is not None:
            n = max(0, min(n, self.ends_at - offset))
        view[:n] = self._data[offset : offset + n]
        return n


@faithful_to(RandomAccessContent)
class RandomAccessMemoryContent(RandomAccessContent):
    """``MemoryContent`` that says where its data is: every run of non-zero 4 KiB blocks."""

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._plain = MemoryContent(data)

    @property
    def size(self) -> int:
        return len(self._data)

    def once(self) -> Self:
        return self

    async def read_into(self, offset: int, buf: Buffer, /) -> int:
        return await self._plain.read_into(offset, buf)

    async def data_ranges(self, start: int, end: int, /) -> list[tuple[int, int]]:
        out: list[tuple[int, int]] = []
        for block in range(start - start % 4096, end, 4096):
            if any(self._data[block : block + 4096]):
                lo, hi = max(block, start), min(block + 4096, end)
                if out and out[-1][0] + out[-1][1] == lo:
                    out[-1] = (out[-1][0], hi - out[-1][0])
                else:
                    out.append((lo, hi - lo))
        return out

    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        for offset, view in checked_reads(reads, len(self._data)):
            view[:] = self._data[offset : offset + len(view)]
