"""fs-inspect's errors as the SDK's own."""

from __future__ import annotations

import asyncio
from typing import assert_never

import fs_inspect as fi

from ....errors import (
    ApmRepoError,
    DataCorruptError,
    DataMissingError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ResourceLimitExceededError,
    StorageBackendError,
    UnsupportedDataFormatError,
)


def error_of(kind: fi.ErrorKind) -> type[ApmRepoError] | None:
    """The SDK error of fs-inspect error ``kind``'s nature; ``None`` for a cancel and for a
    full local disk (``sdk_error``). Every kind is named: the SDK is built against one
    fs-inspect, and a kind it adds fails the type check here instead of being taken for
    another."""
    match kind:
        case fi.ErrorKind.IO:
            return StorageBackendError
        case fi.ErrorKind.PERMISSION_DENIED:
            return PermissionDeniedError
        case fi.ErrorKind.FORMAT | fi.ErrorKind.CORRUPT:
            return DataCorruptError
        case fi.ErrorKind.DATA_MISSING | fi.ErrorKind.CONTENT_UNAVAILABLE | fi.ErrorKind.UNAVAILABLE:
            return DataMissingError
        case fi.ErrorKind.UNSUPPORTED:
            return UnsupportedDataFormatError
        case fi.ErrorKind.LIMIT:
            return ResourceLimitExceededError
        case fi.ErrorKind.NOT_FOUND:
            return NotFoundError
        case fi.ErrorKind.INVALID_ARGUMENT | fi.ErrorKind.IS_A_DIRECTORY:
            return InvalidArgumentError
        case fi.ErrorKind.CANCELLED | fi.ErrorKind.NO_SPACE:
            return None
        case unknown:
            assert_never(unknown)


def sdk_error(exc: fi.FsInspectError, path: str) -> BaseException:
    """``exc`` as the SDK error of its kind to raise ``from exc`` for guest path ``path``
    (its ``ref``), with fs-inspect's text; ``CancelledError`` for a cancelled call. A
    local disk out of space (where fs-inspect keeps a replay's files) stays fs-inspect's
    ``NoSpaceError``, an ``OSError`` of ``ENOSPC``, as any full disk is told."""
    match exc:
        case fi.CancelledError():
            return asyncio.CancelledError()
        case fi.NoSpaceError():
            return fi.NoSpaceError(exc.message, location=exc.location)
    error = error_of(exc.kind)
    assert error is not None
    return error(str(exc), ref=path)
