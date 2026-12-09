"""``sdk_error`` (``units/content/guestfs/_errors.py``): fs-inspect's errors as the SDK's,
by their kind, every kind named."""

from __future__ import annotations

import asyncio
import errno

import fs_inspect
import pytest

from synology_apm_repo.sdk.errors import (
    DataCorruptError,
    DataMissingError,
    InvalidArgumentError,
    Nature,
    StorageBackendError,
)
from synology_apm_repo.sdk.presentation import is_out_of_space
from synology_apm_repo.sdk.units.content.guestfs import _errors as guestfs_errors
from synology_apm_repo.sdk.units.content.guestfs import sdk_error


class _Gone(fs_inspect.Source):
    """A disk none of whose bytes the source has."""

    @property
    def size(self) -> int:
        return 1 << 20

    def read_into(self, offset: int, buf: memoryview, context: object, /) -> int:
        raise fs_inspect.DataMissingError("gone")


class _Offline(_Gone):
    """A disk whose source fails."""

    def read_into(self, offset: int, buf: memoryview, context: object, /) -> int:
        raise fs_inspect.IoError("offline")


def _opening(source: fs_inspect.Source) -> fs_inspect.FsInspectError:
    with (
        fs_inspect.DiskSet.open([fs_inspect.DiskSpec.source(source).raw()]) as disks,
        pytest.raises(fs_inspect.FsInspectError) as raised,
    ):
        disks.open_volume_at(0, 0)
    return raised.value


def test_missing_data_is_missing_data_whatever_caused_it() -> None:
    error = sdk_error(_opening(_Gone()), "/a")
    assert isinstance(error, DataMissingError) and not isinstance(error, DataCorruptError)
    assert (error.nature, error.ref) == (Nature.DATA_MISSING, "/a")


def test_a_failing_source_is_a_store_failure_with_its_message() -> None:
    error = sdk_error(_opening(_Offline()), "/a")
    assert isinstance(error, StorageBackendError) and "offline" in str(error)
    assert not error.nature.definite


def test_every_kind_has_an_sdk_error_but_a_cancel_and_a_full_disk() -> None:
    errors = {kind: guestfs_errors.error_of(kind) for kind in fs_inspect.ErrorKind}
    assert {kind for kind, error in errors.items() if error is None} == {
        fs_inspect.ErrorKind.CANCELLED,
        fs_inspect.ErrorKind.NO_SPACE,
    }


def test_a_cancel_is_asyncio_s() -> None:
    assert isinstance(sdk_error(fs_inspect.CancelledError("stopped"), "/a"), asyncio.CancelledError)


def test_a_full_local_disk_is_told_as_any_full_disk() -> None:
    full = fs_inspect.NoSpaceError("writing a replay's file")
    error = sdk_error(full, "/a")
    assert isinstance(error, fs_inspect.NoSpaceError) and error is not full
    assert is_out_of_space(error) and error.errno == errno.ENOSPC
    assert "replay" in str(error)


def test_an_error_is_told_by_its_kind_message_and_place() -> None:
    at = fs_inspect.Location(fs_inspect.Space.VOLUME, "MFT", 4096)
    error = sdk_error(fs_inspect.CorruptError("bad record", location=at), "/a")
    assert isinstance(error, DataCorruptError) and f"corrupt structure: bad record ({at})" in str(error)
    error = sdk_error(fs_inspect.IsADirectoryError("node 0:13"), "/a")
    assert isinstance(error, InvalidArgumentError) and "is a directory: node 0:13" in str(error)
