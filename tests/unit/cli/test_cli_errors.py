"""Unit tests for ``synology_apm_repo.cli.errors``'s ``friendly_message()``
and ``fail_from_apm_error()``."""

from __future__ import annotations

import io
from contextlib import redirect_stderr

import pytest
import typer

from synology_apm_repo.cli.errors import fail_from_apm_error, friendly_message
from synology_apm_repo.cli.state import CliState, ProgressMode
from synology_apm_repo.sdk import (
    StorageBackendError,
)
from synology_apm_repo.sdk.errors import ApmRepoError, KeyMismatchError, KeyRequiredError, NotFoundError


def test_key_required_with_no_ref_is_rephrased_for_the_cli() -> None:
    # The exact shape KeyManager.require_verified() raises: no ref,
    # since it's a whole-repository gate with no single file to point at.
    exc = KeyRequiredError("this repository is encrypted; call set_key() before browsing workloads/versions")
    message = friendly_message(exc)
    assert "this repository is encrypted" in message
    assert "--key" in message
    assert "synology-apm-repo-cli key" in message
    assert "set_key" not in message


def test_key_mismatch_with_no_ref_is_rephrased_for_the_cli() -> None:
    exc = KeyMismatchError(
        "the key previously supplied for this repository was rejected; "
        "call set_key() with a valid key before browsing workloads/versions"
    )
    message = friendly_message(exc)
    assert "the key given was rejected" in message
    assert "--key" in message
    assert "set_key" not in message


def test_key_required_with_a_ref_falls_through_to_the_general_case() -> None:
    # Only the ref-less whole-repository gate gets the CLI rephrasing.
    exc = KeyRequiredError(
        "data is aHlT-enveloped but no vault_key was given", ref="@ActiveProtectVault/@data/Pool/45/0"
    )
    assert friendly_message(exc) == exc.safe_message
    assert friendly_message(exc, verbose=True) == str(exc)


def test_key_mismatch_with_a_ref_falls_through_to_the_general_case() -> None:
    exc = KeyMismatchError("AES-256-GCM tag check failed", ref="@ActiveProtectVault/@data/Pool/0/0.buk")
    assert friendly_message(exc) == exc.safe_message
    assert friendly_message(exc, verbose=True) == str(exc)


def test_an_unrelated_apm_repo_error_strips_ref_by_default_and_restores_it_verbose() -> None:
    # safe_message strips only the structured "[ref=...]" tag
    # ApmRepoError.__str__ appends, not the value wherever it appears.
    exc = NotFoundError("something went wrong reading it", ref="/tmp/x")
    assert friendly_message(exc) == exc.safe_message
    assert "[ref=" not in friendly_message(exc)
    message = friendly_message(exc, verbose=True)
    assert message == str(exc)
    assert "[ref=/tmp/x]" in message


def test_returned_message_is_a_plain_str_not_the_exception_itself() -> None:
    exc: ApmRepoError = KeyRequiredError("this repository is encrypted; call set_key() before browsing")
    assert isinstance(friendly_message(exc), str)


# -- fail_from_apm_error() --


def test_fail_from_apm_error_raises_typer_exit_code_1() -> None:
    exc = NotFoundError("nothing readable at this location", ref="/some/internal/path")
    buf = io.StringIO()
    with redirect_stderr(buf), pytest.raises(typer.Exit) as excinfo:
        fail_from_apm_error(exc, CliState())
    assert excinfo.value.exit_code == 1
    assert excinfo.value.__cause__ is exc


def test_fail_from_apm_error_respects_the_same_verbose_gate_as_friendly_message() -> None:
    exc = NotFoundError("nothing readable at this location", ref="/some/internal/path")

    buf = io.StringIO()
    with redirect_stderr(buf), pytest.raises(typer.Exit):
        fail_from_apm_error(exc, CliState(verbose=False))
    assert "/some/internal/path" not in buf.getvalue()

    buf = io.StringIO()
    with redirect_stderr(buf), pytest.raises(typer.Exit):
        fail_from_apm_error(exc, CliState(verbose=True))
    assert "/some/internal/path" in buf.getvalue()


def test_fail_from_apm_error_puts_the_message_in_its_context() -> None:
    exc = StorageBackendError("connection refused")
    buf = io.StringIO()
    with redirect_stderr(buf), pytest.raises(typer.Exit):
        fail_from_apm_error(exc, CliState(), context=lambda message: f"check failed: {message} — try again")
    assert "check failed: connection refused — try again" in buf.getvalue()


def test_fail_from_apm_error_clears_a_live_progress_line_first() -> None:
    """The clear lands before the error print, so the message doesn't
    share a line with a dangling progress line."""
    exc = StorageBackendError("boom")
    buf = io.StringIO()
    with redirect_stderr(buf), pytest.raises(typer.Exit):
        fail_from_apm_error(exc, CliState(progress=ProgressMode.ALWAYS))
    output = buf.getvalue()
    assert "\x1b[2K" in output
    assert output.index("\x1b[2K") < output.index("error:")
