"""Pure unit tests for ``core/connect/validate.py``, without an
``App``/``Pilot``; ``test_browser_screens_connect_dialog_remote_backends.py`` drives the same
checks through ``ConnectDialog``."""

from __future__ import annotations

from pathlib import Path

import pytest

from synology_apm_repo.browser.core.connect.validate import (
    ConnectValidationError,
    local_path,
    remote_config,
    validate_local,
)
from synology_apm_repo.browser.strings import (
    CONNECT_NO_BUCKET_WARNING,
    CONNECT_NO_CONTAINER_WARNING,
    CONNECT_NO_PATH_WARNING,
    CONNECT_NO_SERVER_WARNING,
    CONNECT_NO_SHARE_WARNING,
    CONNECT_SMB_INVALID_PORT_WARNING,
)
from synology_apm_repo.sdk.profiles import (
    DEFAULT_SMB_PORT,
    AzureProfileConfig,
    BackendKind,
    S3ProfileConfig,
    SmbProfileConfig,
)


@pytest.mark.parametrize("blank", ["", "   "])
def test_validate_local_rejects_blank_text(blank: str) -> None:
    with pytest.raises(ConnectValidationError, match=CONNECT_NO_PATH_WARNING):
        validate_local(blank)


def test_local_path_is_absolute_and_stripped(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    assert local_path("  sub  ") == str(tmp_path / "sub")
    assert local_path(" ") is None


def test_local_path_expands_the_home_folder(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # expanduser() reads HOME on POSIX and USERPROFILE on Windows.
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    assert validate_local("~/sub") == str(tmp_path / "sub")


def test_local_path_does_not_check_that_the_folder_exists(tmp_path: Path) -> None:
    assert local_path(str(tmp_path / "missing")) == str(tmp_path / "missing")


@pytest.mark.parametrize(
    ("kind", "fields", "warning"),
    [
        (BackendKind.S3, {"bucket": ""}, CONNECT_NO_BUCKET_WARNING),
        (BackendKind.AZURE, {"container": ""}, CONNECT_NO_CONTAINER_WARNING),
        (BackendKind.SMB, {"server": "", "share": "s"}, CONNECT_NO_SERVER_WARNING),
        (BackendKind.SMB, {"server": "nas", "share": ""}, CONNECT_NO_SHARE_WARNING),
        (BackendKind.SMB, {"server": "nas", "share": "s", "port": "abc"}, CONNECT_SMB_INVALID_PORT_WARNING),
    ],
)
def test_remote_config_reports_a_field_problem_as_the_dialogs_own_warning(
    kind: BackendKind, fields: dict[str, str], warning: str
) -> None:
    with pytest.raises(ConnectValidationError, match=warning):
        remote_config(kind, fields)


def test_remote_config_builds_each_backends_config_from_the_tab_fields() -> None:
    s3 = remote_config(
        BackendKind.S3,
        {"bucket": "b", "endpoint": "https://e", "region": "", "verify_tls": False, "access_key": "ak"},
    )
    assert s3 == S3ProfileConfig(bucket="b", endpoint="https://e", region=None, verify_tls=False)
    azure = remote_config(BackendKind.AZURE, {"container": "c", "account_url": "", "verify_tls": False})
    assert azure == AzureProfileConfig(container="c", account_url=None, verify_tls=False)
    smb = remote_config(BackendKind.SMB, {"server": "nas", "share": "s", "port": "", "username": "u"})
    assert smb == SmbProfileConfig(server="nas", share="s", port=DEFAULT_SMB_PORT, username="u")
