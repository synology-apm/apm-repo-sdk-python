"""``disk_source`` (``units/content/guestfs/_source.py``): a disk's content read by
fs-inspect's threads, its SDK errors handed to fs-inspect by their nature."""

from __future__ import annotations

import asyncio
from collections.abc import Buffer, Sequence
from typing import Self, cast, override

import fs_inspect
import pytest

from support.disk_images import MemoryContent, RandomAccessMemoryContent
from support.fakes import faithful_to
from synology_apm_repo.sdk import Admit
from synology_apm_repo.sdk.errors import (
    ApmRepoError,
    DataCorruptError,
    DataMissingError,
    NotFoundError,
    PermissionDeniedError,
    StorageBackendError,
    UnsupportedDataFormatError,
)
from synology_apm_repo.sdk.units.base import ContentSource, RandomAccessContent
from synology_apm_repo.sdk.units.content.guestfs import disk_source
from synology_apm_repo.sdk.units.content.guestfs._source import QUEUE_DEPTH

_DATA = bytes(range(256)) * 32


async def _read(content: MemoryContent, offset: int = 0, length: int = 8) -> bytes:
    """``length`` bytes at ``offset`` read as fs-inspect reads them: from another thread."""
    source = disk_source(content, asyncio.get_running_loop())
    buf = bytearray(length)
    await asyncio.to_thread(source.read_into, offset, memoryview(buf), None)
    return bytes(buf)


async def test_a_read_fills_the_buffer_from_the_content() -> None:
    assert await _read(MemoryContent(_DATA), 256, 8) == _DATA[256:264]


@pytest.mark.parametrize(
    "content", [MemoryContent(_DATA), RandomAccessMemoryContent(_DATA)], ids=["plain", "random-access"]
)
async def test_the_source_tells_fs_inspect_its_queue_depth(content: ContentSource) -> None:
    assert disk_source(content, asyncio.get_running_loop()).queue_depth == QUEUE_DEPTH


@pytest.mark.parametrize(
    ("failure", "raised"),
    [
        (DataMissingError("chunk 7 is not in this copy"), "DataMissingError"),
        (DataCorruptError("bucket 7 fails its CRC"), "CorruptError"),
        (UnsupportedDataFormatError("a CBT chain"), "UnsupportedError"),
        (PermissionDeniedError("denied"), "PermissionDeniedError"),
        (NotFoundError("no such ref"), "IoError"),
    ],
    ids=["data-missing", "corrupt", "unsupported", "denied", "request"],
)
async def test_an_sdk_error_reaches_fs_inspect_by_its_nature_caused_by_it(failure: ApmRepoError, raised: str) -> None:
    content = MemoryContent(_DATA)
    content.failure = failure

    with pytest.raises(getattr(fs_inspect, raised)) as caught:
        await _read(content)

    assert str(failure) in str(caught.value)
    assert caught.value.__cause__ is failure


async def test_any_other_sdk_error_reaches_fs_inspect_as_a_failing_source_caused_by_it() -> None:
    content = MemoryContent(_DATA)
    failure = StorageBackendError("the store is offline")
    content.failure = failure

    with pytest.raises(fs_inspect.IoError, match="offline") as caught:
        await _read(content)

    assert caught.value.__cause__ is failure


async def test_a_short_read_is_missing_the_rest() -> None:
    with pytest.raises(fs_inspect.DataMissingError, match="ends at 8192, short of its size"):
        await _read(MemoryContent(_DATA), len(_DATA) - 4, 8)


@faithful_to(RandomAccessContent)
class _FailingRangesContent(RandomAccessMemoryContent):
    """Vectored reads that raise ``failure``."""

    def __init__(self, data: bytes, failure: BaseException) -> None:
        super().__init__(data)
        self.failure = failure

    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        raise self.failure


async def test_a_random_access_batch_s_error_is_mapped_alike() -> None:
    failure = DataMissingError("chunk 7 is not in this copy")
    content = _FailingRangesContent(_DATA, failure)
    source = disk_source(content, asyncio.get_running_loop())

    with pytest.raises(fs_inspect.DataMissingError) as caught:
        await asyncio.to_thread(source.read_batch, [(0, memoryview(bytearray(16)), [(0, 8)])], None)

    assert caught.value.__cause__ is failure


@faithful_to(RandomAccessContent)
class _OnceElsewhere(RandomAccessMemoryContent):
    """A disk whose ``once()`` holds other bytes, so a read shows which of the two it went
    through; records the ``(offset, length)`` reads of each ``read_ranges`` call through
    either (``calls``, shared)."""

    def __init__(self, data: bytes, calls: list[list[tuple[int, int]]] | None = None) -> None:
        super().__init__(data)
        self.calls: list[list[tuple[int, int]]] = [] if calls is None else calls

    @override
    async def read_ranges(self, reads: Sequence[tuple[int, Buffer]], /) -> None:
        self.calls.append([(offset, len(memoryview(buf))) for offset, buf in reads])
        await super().read_ranges(reads)

    @override
    def once(self) -> Self:
        return cast("Self", _OnceElsewhere(bytes(reversed(_DATA)), self.calls))


@pytest.mark.parametrize(
    ("context", "want"), [(Admit.PASS, bytes(reversed(_DATA))), (None, _DATA)], ids=["pass", "none"]
)
async def test_a_passing_read_goes_through_the_content_read_once_and_every_other_read_does_not(
    context: object, want: bytes
) -> None:
    content = _OnceElsewhere(_DATA)
    source = disk_source(content, asyncio.get_running_loop())
    whole = bytearray(64)
    first = bytearray(64)
    second = bytearray(8)

    await asyncio.to_thread(source.read_into, 100, memoryview(whole), context)
    batch = [(100, memoryview(first), [(0, 16), (32, 32)]), (300, memoryview(second), [(0, 8)])]
    await asyncio.to_thread(source.read_batch, batch, context)

    assert bytes(whole) == want[100:164]
    assert bytes(first[:16]) == want[100:116]
    assert bytes(first[32:]) == want[132:164]
    assert bytes(second) == want[300:308]
    assert content.calls == [[(100, 16), (132, 32), (300, 8)]]  # the whole batch as one vectored read
