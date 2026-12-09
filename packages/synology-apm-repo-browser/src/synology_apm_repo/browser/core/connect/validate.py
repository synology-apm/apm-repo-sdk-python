"""Validation for ``ConnectDialog``'s fields: a local path, or a remote
backend's fields through ``sdk.profiles``; a problem is a
``ConnectValidationError`` carrying the dialog's inline warning.
"""

from __future__ import annotations

import os
from collections.abc import Mapping

from synology_apm_repo.browser.strings import (
    CONNECT_NO_BUCKET_WARNING,
    CONNECT_NO_CONTAINER_WARNING,
    CONNECT_NO_PATH_WARNING,
    CONNECT_NO_SERVER_WARNING,
    CONNECT_NO_SHARE_WARNING,
    CONNECT_SMB_INVALID_PORT_WARNING,
)
from synology_apm_repo.sdk.profiles import BackendKind, ProfileConfig, ProfileFieldError, config_from_fields


class ConnectValidationError(Exception):
    """A field problem found before any scan, without network I/O."""


def local_path(raw_path: str) -> str | None:
    """The absolute path typed text names (``~`` expanded, a relative path
    taken from the current directory); ``None`` for blank text. No I/O:
    whether it exists is the caller's check."""
    text = raw_path.strip()
    return os.path.abspath(os.path.expanduser(text)) if text else None


def validate_local(raw_path: str) -> str:
    """``local_path(raw_path)``; raises ``ConnectValidationError`` for
    blank text."""
    path = local_path(raw_path)
    if path is None:
        raise ConnectValidationError(CONNECT_NO_PATH_WARNING)
    return path


_FIELD_WARNINGS = {
    "bucket": CONNECT_NO_BUCKET_WARNING,
    "container": CONNECT_NO_CONTAINER_WARNING,
    "server": CONNECT_NO_SERVER_WARNING,
    "share": CONNECT_NO_SHARE_WARNING,
    "port": CONNECT_SMB_INVALID_PORT_WARNING,
}


def remote_config(kind: BackendKind, fields: Mapping[str, str | bool]) -> ProfileConfig:
    """``sdk.profiles.config_from_fields``, with a field problem reported as
    this dialog's own inline warning."""
    try:
        return config_from_fields(kind, fields)
    except ProfileFieldError as exc:
        raise ConnectValidationError(_FIELD_WARNINGS.get(exc.field, str(exc))) from None
