"""Unit tests for ``synology_apm_repo.sdk.presentation.format``: the
size/duration/count formatters the CLI and the TUI share."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from synology_apm_repo.sdk.presentation.format import (
    format_bytes,
    format_duration,
    format_rate,
    format_timestamp,
    pluralize,
    quote,
    visible,
)


@pytest.mark.parametrize(
    ("count", "args", "expected"),
    [
        pytest.param(1, ("item",), "item", id="singular_count_returns_the_singular_form"),
        pytest.param(0, ("item",), "items", id="zero_count_returns_the_default_plural_form"),
        pytest.param(3, ("item",), "items", id="plural_count_returns_the_default_plural_form"),
        pytest.param(
            3, ("repository", "repositories"), "repositories", id="plural_count_with_an_explicit_irregular_plural"
        ),
        pytest.param(
            1, ("repository", "repositories"), "repository", id="singular_count_ignores_an_explicit_plural_argument"
        ),
    ],
)
def test_pluralize(count: int, args: tuple[str, ...], expected: str) -> None:
    assert pluralize(count, *args) == expected


@pytest.mark.parametrize(
    ("n", "expected"),
    [
        (0, "0 B"),
        (512, "512 B"),
        (1024, "1.0 KiB"),
        (1536, "1.5 KiB"),
        (1024 * 1024, "1.0 MiB"),
        (1024**3, "1.0 GiB"),
        (1024**4, "1.0 TiB"),
        (int(1.5 * 1024**4), "1.5 TiB"),
    ],
)
def test_format_bytes(n: int, expected: str) -> None:
    assert format_bytes(n) == expected


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (0, "00:00"),
        (5, "00:05"),
        (65, "01:05"),
        (3600, "01:00:00"),
        (3725, "01:02:05"),
    ],
)
def test_format_duration(seconds: float, expected: str) -> None:
    assert format_duration(seconds) == expected


@pytest.mark.parametrize(
    ("rate", "unit", "expected"),
    [
        (1024 * 1024, "bytes", "1.0 MiB/s"),
        (512, "bytes", "512 B/s"),
        (4.0, "files", "4.0 files/s"),
        (12.34, "objects", "12.3 objects/s"),
    ],
)
def test_format_rate(rate: float, unit: str, expected: str) -> None:
    assert format_rate(rate, unit) == expected


def test_format_timestamp_renders_in_the_pinned_local_timezone() -> None:
    # tests/conftest.py's _fixed_timezone pins local time to Asia/Taipei (+08:00, no DST).
    dt = datetime.fromtimestamp(0, UTC)
    assert format_timestamp(dt) == "1970-01-01 08:00:00"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param("Local Disk (C)", '"Local Disk (C)"', id="plain_text_is_only_quoted"),
        pytest.param('say "hi"', r'"say \"hi\""', id="a_quote_is_escaped"),
        pytest.param("C:\\Users", r'"C:\\Users"', id="a_backslash_is_escaped"),
        pytest.param("it's", '"it\'s"', id="an_apostrophe_is_kept"),
        pytest.param("a\tb\nc\rd\0", r'"a\tb\nc\rd\0"', id="common_control_characters_use_their_short_escape"),
        pytest.param("\x1b[1m\x7f\x85", r'"\u{1b}[1m\u{7f}\u{85}"', id="other_control_characters_use_their_code"),
        pytest.param("報告.pdf", '"報告.pdf"', id="other_text_is_kept"),
    ],
)
def test_quote(text: str, expected: str) -> None:
    assert quote(text) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param("Local Disk (C:)", "Local Disk (C:)", id="plain_text_is_kept"),
        pytest.param("a\tb\nc\rd\0", r"a\tb\nc\rd\0", id="common_control_characters_use_their_short_escape"),
        pytest.param("\x1b\x7f\x85", r"\u{1b}\u{7f}\u{85}", id="c0_del_and_c1_use_their_code"),
        pytest.param("a\u202eb\u2066c\u200f", r"a\u{202e}b\u{2066}c\u{200f}", id="bidi_controls_use_their_code"),
        pytest.param('C:\\a "b"', 'C:\\a "b"', id="a_backslash_and_a_quote_are_kept"),
        pytest.param("שלום 報告", "שלום 報告", id="other_text_is_kept"),
    ],
)
def test_visible(text: str, expected: str) -> None:
    assert visible(text) == expected
