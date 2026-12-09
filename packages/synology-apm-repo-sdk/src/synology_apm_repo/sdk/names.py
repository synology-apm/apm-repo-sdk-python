"""One naming rule for every place the SDK turns a stored name into a file name: an
export into a local folder, a browsed tree. A ``NameRule`` makes one name safe for a
platform or checks that it is; a ``Namer`` names one folder's entries, each unique among
its siblings by the rule's case sense (a repeat numbered ``a (2).eml``); ``host_names``
names a whole folder at once. These are host file-name rules (reserved names, length,
case), apart from how a name is shown on a terminal (``presentation.visible``)."""

from __future__ import annotations

import dataclasses
import enum
import sys
import unicodedata
from collections.abc import Sequence

_WINDOWS_RESERVED_BASENAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
)

WINDOWS_FORBIDDEN_NAME_CHARS: frozenset[str] = frozenset('<>:"|?*') | frozenset(map(chr, range(0x20)))
"""Characters Windows rejects in a file name, besides the path separators."""

#: The longest extension a name cut to its byte cap keeps.
_MAX_KEPT_EXTENSION = 32


def windows_reserved_basename(name: str) -> bool:
    """Whether ``name`` is a Windows reserved device name (``CON``, ``NUL``,
    ``COM1``, ...), with or without an extension after it."""
    return name.split(".", 1)[0].upper() in _WINDOWS_RESERVED_BASENAMES


def unsafe_on_windows(name: str) -> bool:
    """Whether Windows refuses ``name`` as one plain file name: a forbidden character, a
    trailing ``.`` or space, or a reserved device name."""
    return (
        not WINDOWS_FORBIDDEN_NAME_CHARS.isdisjoint(name)
        or name.endswith((".", " "))
        or windows_reserved_basename(name)
    )


class Platform(enum.Enum):
    """Whose file-name rules apply."""

    #: Any character but ``/``, ``\\`` and NUL; names differing in case are different.
    POSIX = "posix"
    #: ``POSIX``, but names differing only in case are one (macOS).
    CASE_INSENSITIVE_POSIX = "case-insensitive-posix"
    #: Win32, with no ``<>:"|?*``, control characters or ``\\``, no trailing dot or space, no
    #: reserved device name; case-insensitive.
    WINDOWS = "windows"

    @classmethod
    def host(cls) -> Platform:
        """The platform this program runs on (macOS taken as case-insensitive)."""
        hosts = {"win32": cls.WINDOWS, "darwin": cls.CASE_INSENSITIVE_POSIX}
        return hosts.get(sys.platform, cls.POSIX)

    @property
    def case_insensitive(self) -> bool:
        """Whether names differing only in case are one."""
        return self is not Platform.POSIX


def _utf8_len(s: str) -> int:
    return len(s.encode("utf-8"))


def _cut_at_char(s: str, max_bytes: int) -> str:
    """The longest prefix of ``s`` of at most ``max_bytes`` UTF-8 bytes."""
    if _utf8_len(s) <= max_bytes:
        return s
    return s.encode("utf-8")[:max_bytes].decode("utf-8", errors="ignore")


def _split_extension(name: str) -> tuple[str, str]:
    """``name``'s stem and its extension with the dot (``""`` without one, or when longer
    than ``_MAX_KEPT_EXTENSION`` bytes); a leading dot is part of the stem."""
    i = name.rfind(".")
    if i > 0 and _utf8_len(name[i:]) <= _MAX_KEPT_EXTENSION:
        return name[:i], name[i:]
    return name, ""


def _simple_upcase(name: str) -> str:
    """``name`` with each character upper-cased where that gives one character."""
    upper = name.upper()
    if len(upper) == len(name):
        # No character upper-cases to more than one (none ever to fewer): the same.
        return upper
    return "".join(up if len(up := c.upper()) == 1 else c for c in name)


def _caseless(name: str) -> str:
    """Unicode's canonical caseless key: ``NFD(casefold(NFD(name)))``."""
    return unicodedata.normalize("NFD", unicodedata.normalize("NFD", name).casefold())


@dataclasses.dataclass(frozen=True, slots=True)
class NameRule:
    """How stored names become file names.

    Attributes:
        platform: Whose rules apply.
        max_bytes: The longest name, in UTF-8 bytes; longer ones are cut, keeping a short
            extension.
    """

    platform: Platform
    max_bytes: int

    @classmethod
    def export(cls, platform: Platform | None = None) -> NameRule:
        """Exporting into a local folder on ``platform`` (this host's by default): no
        length cap."""
        return cls(platform or Platform.host(), sys.maxsize)

    @classmethod
    def files(cls, platform: Platform | None = None) -> NameRule:
        """A browsed tree on ``platform`` (this host's by default): names of at most 255
        bytes."""
        return cls(platform or Platform.host(), 255)

    def valid(self, name: str) -> bool:
        """Whether ``name`` is one plain file name under this rule, as it is: not empty,
        ``.`` or ``..``, no separator or NUL, within the cap, nothing the platform refuses."""
        return not (
            name in ("", ".", "..")
            or not {"/", "\\", "\0"}.isdisjoint(name)
            or _utf8_len(name) > self.max_bytes
            or (self.platform is Platform.WINDOWS and unsafe_on_windows(name))
        )

    def safe(self, name: str) -> str:
        """``name`` made into one safe file name: a refused character becomes ``_``,
        Windows drops a trailing dot or space and puts ``_`` before a reserved device name,
        a name left empty, ``.`` or ``..`` is ``_``, and one over the cap is cut, keeping
        its extension."""
        if self.valid(name):
            return name
        windows = self.platform is Platform.WINDOWS
        s = "".join("_" if c in "/\\\0" or (windows and c in WINDOWS_FORBIDDEN_NAME_CHARS) else c for c in name)
        if windows:
            s = s.rstrip(". ")
            if windows_reserved_basename(s):
                s = "_" + s
        if s in ("", ".", ".."):
            return "_"
        if _utf8_len(s) > self.max_bytes:
            stem, ext = _split_extension(s)
            ext_len = _utf8_len(ext)
            s = (
                _cut_at_char(stem, self.max_bytes - ext_len) + ext
                if ext_len < self.max_bytes
                else _cut_at_char(s, self.max_bytes)
            )
        if windows:
            s = s.rstrip(". ")
            if not s:
                return "_"
        return s

    def numbered(self, name: str, n: int) -> str:
        """``name`` told apart as the ``n``th of its name (``n`` >= 2): `` (n)`` before its
        extension (``a (2).eml``), within the cap."""
        tag = f" ({n})"
        i = name.rfind(".")
        stem, ext = (name[:i], name[i:]) if i > 0 else (name, "")
        if _utf8_len(stem) + len(tag) + _utf8_len(ext) > self.max_bytes:
            stem, ext = _split_extension(name)
        room = max(0, self.max_bytes - len(tag) - _utf8_len(ext))
        return f"{_cut_at_char(stem, room)}{tag}{ext}"

    def fold(self, name: str) -> str:
        """The key two names collide on: the name itself where case matters, else its
        canonical caseless key after simple upper-casing."""
        if self.platform.case_insensitive:
            return _caseless(_simple_upcase(name))
        return name


class Namer:
    """Names one folder's entries under a ``NameRule``: each made safe and, if a sibling
    already has it, numbered."""

    def __init__(self, rule: NameRule) -> None:
        self._rule = rule
        self._taken: set[str] = set()

    @property
    def rule(self) -> NameRule:
        """The rule names are made by."""
        return self._rule

    def copy(self) -> Namer:
        """A namer with the same names taken, which takes names apart from this one."""
        twin = Namer(self._rule)
        twin._taken = set(self._taken)
        return twin

    def claim(self, name: str) -> bool:
        """Takes ``name`` as it is if it is valid and free; whether it was."""
        if not self._rule.valid(name):
            return False
        key = self._rule.fold(name)
        if key in self._taken:
            return False
        self._taken.add(key)
        return True

    def names(self, stored: Sequence[str]) -> list[str]:
        """The names a folder's ``stored`` names get here, in order: each valid name not
        yet taken keeps itself, claimed first; every other is then made safe and numbered
        (``name``). Never fails."""
        kept = [self.claim(name) for name in stored]
        return [name if keep else self.name(name) for name, keep in zip(stored, kept, strict=True)]

    def name(self, stored: str) -> str:
        """The name ``stored`` gets here: made safe, and numbered if a sibling has it."""
        safe = self._rule.safe(stored)
        candidate, n = safe, 1
        while (key := self._rule.fold(candidate)) in self._taken:
            n += 1
            candidate = self._rule.numbered(safe, n)
        self._taken.add(key)
        return candidate


def host_names(stored: Sequence[str], rule: NameRule) -> list[str]:
    """One folder's ``stored`` names as host file names under ``rule``, each unique among
    them (``Namer.names``)."""
    return Namer(rule).names(stored)
