"""Size, duration, rate, timestamp and count formatting shared by every
frontend."""

from __future__ import annotations

from datetime import datetime

#: The bidirectional formatting characters (marks, embeddings, overrides and isolates).
BIDI_CONTROLS = frozenset("\u061c\u200e\u200f\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069")

#: The short escapes ``visible`` writes for the commonest control characters.
_SHORT_ESCAPES = {"\n": "\\n", "\r": "\\r", "\t": "\\t", "\0": "\\0"}


def invisible(ch: str) -> bool:
    """Whether ``ch`` changes how a terminal shows what follows rather than showing itself:
    a C0 control, DEL, a C1 control, or a bidirectional formatting character. ``visible``
    escapes these, and a ref's text form percent-encodes them."""
    code = ord(ch)
    return code < 0x20 or 0x7F <= code < 0xA0 or ch in BIDI_CONTROLS


def visible(text: str) -> str:
    """``text`` as a terminal can show it safely: each ``invisible`` character escaped
    (``\\n``, ``\\t``, ``\\r``, ``\\0``, any other as ``\\u{1b}``), everything else as it
    is. The one escape every frontend applies to a name before showing it."""
    if not any(invisible(ch) for ch in text):
        return text
    return "".join(_escape(ch) if invisible(ch) else ch for ch in text)


def _escape(ch: str) -> str:
    return _SHORT_ESCAPES.get(ch) or f"\\u{{{ord(ch):x}}}"


def quote(text: str) -> str:
    """``text`` in double quotes as a message names it: a backslash and a quote escaped,
    then made ``visible``."""
    return '"' + visible(text.replace("\\", "\\\\").replace('"', '\\"')) + '"'


def pluralize(count: int, singular: str, plural: str | None = None) -> str:
    """``singular`` for ``count == 1``, else ``plural`` (default:
    ``singular`` with an "s" appended)."""
    if count == 1:
        return singular
    return plural if plural is not None else f"{singular}s"


def format_bytes(n: int) -> str:
    """``n`` bytes in binary units: ``"512 B"``, ``"1.5 MiB"``, up to TiB."""
    value = float(n)
    unit = "B"
    for candidate in ("KiB", "MiB", "GiB", "TiB"):
        if value < 1024:
            break
        value /= 1024
        unit = candidate
    return f"{int(value)} {unit}" if unit == "B" else f"{value:.1f} {unit}"


def format_duration(seconds: float) -> str:
    """``seconds`` as ``MM:SS``, or ``HH:MM:SS`` from one hour up."""
    total = int(seconds)
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


def format_timestamp(dt: datetime) -> str:
    """A timezone-aware ``datetime`` as ``"YYYY-MM-DD HH:MM:SS"`` in the
    machine's local timezone; ``Version.display_name`` uses the same
    format."""
    # Through this module's ``datetime``, which tests/conftest.py patches
    # where ``time.tzset()`` is missing.
    return datetime.fromtimestamp(dt.timestamp()).strftime("%Y-%m-%d %H:%M:%S")


def format_rate(rate: float, unit: str) -> str:
    """A ``ProgressMeter.rate`` value for display: ``"12.3 MiB/s"`` for the
    ``"bytes"`` unit, ``"4.0 <unit>/s"`` for any other. Meaningful only
    for ``rate > 0``."""
    return f"{format_bytes(int(rate))}/s" if unit == "bytes" else f"{rate:.1f} {unit}/s"
