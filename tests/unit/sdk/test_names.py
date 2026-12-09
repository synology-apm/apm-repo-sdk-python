"""``names.py``: ``NameRule`` and ``Namer`` on every platform's rules."""

from __future__ import annotations

import dataclasses
import sys
import unicodedata

import pytest

from synology_apm_repo.sdk.names import Namer, NameRule, Platform, host_names, windows_reserved_basename

ALL = list(Platform)
WINDOWS_UNSAFE = ["a:b", "what?", "trail.", "trail ", "bell\x07", "con.txt"]


def test_the_host_is_one_of_the_platforms() -> None:
    assert (Platform.host() is Platform.WINDOWS) == (sys.platform == "win32")
    assert Platform.POSIX.case_insensitive is False
    assert Platform.WINDOWS.case_insensitive and Platform.CASE_INSENSITIVE_POSIX.case_insensitive


@pytest.mark.parametrize("platform", ALL)
def test_separators_nul_and_dot_names_are_never_valid(platform: Platform) -> None:
    rule = NameRule.export(platform)
    for bad in ["", ".", "..", "a/b", "a" + chr(0x5C) + "b", "a\0b"]:
        assert not rule.valid(bad), bad
    assert rule.valid("plain.txt")
    assert rule.safe("x/y") == "x_y"
    assert rule.safe("x\\y\0z") == "x_y_z"
    assert rule.safe("..") == "_"
    assert rule.safe("") == "_"


def test_windows_refuses_and_mends_what_it_cannot_hold() -> None:
    rule = NameRule.export(Platform.WINDOWS)
    for name in WINDOWS_UNSAFE:
        assert not rule.valid(name), name
    assert rule.safe("a:b|c?") == "a_b_c_"
    assert rule.safe("name. .") == "name"
    assert rule.safe("CON.eml") == "_CON.eml"
    assert rule.safe(". .") == "_"


@pytest.mark.parametrize("platform", [Platform.POSIX, Platform.CASE_INSENSITIVE_POSIX])
def test_elsewhere_only_separators_and_nul_are_unsafe(platform: Platform) -> None:
    rule = NameRule.export(platform)
    for name in WINDOWS_UNSAFE:
        assert rule.valid(name) and rule.safe(name) == name


def test_reserved_device_names_are_known_with_or_without_an_extension() -> None:
    assert windows_reserved_basename("LPT9") and windows_reserved_basename("com1.txt")
    assert not windows_reserved_basename("console")


def test_long_names_are_cut_to_the_cap_keeping_the_extension() -> None:
    rule = NameRule.files(Platform.POSIX)
    long = "é" * 200 + ".eml"
    safe = rule.safe(long)
    assert len(safe.encode()) <= 255 and safe.endswith(".eml")
    assert rule.valid(safe) and not rule.valid(long)
    assert len(rule.safe("a." + "x" * 300).encode()) == 255
    windows = NameRule.files(Platform.WINDOWS)
    assert windows.safe("a" * 253 + ". " + "b" * 40) == "a" * 253
    assert dataclasses.replace(windows, max_bytes=2).safe(". x") == "_"


def test_numbered_names_keep_the_extension_and_the_cap() -> None:
    rule = NameRule.export(Platform.POSIX)
    assert rule.numbered("a.eml", 2) == "a (2).eml"
    assert rule.numbered("noext", 3) == "noext (3)"
    assert rule.numbered(".hidden", 2) == ".hidden (2)"
    assert rule.numbered("a." + "x" * 40, 2) == "a (2)." + "x" * 40
    files = NameRule.files(Platform.POSIX)
    n = files.numbered("a" * 251 + ".eml", 12)
    assert len(n) <= 255 and n.endswith(" (12).eml")
    n = files.numbered("a." + "x" * 260, 2)
    assert len(n) <= 255 and n.endswith(" (2)")


def test_host_names_keep_valid_free_names_first_then_name_the_rest() -> None:
    rule = NameRule.export(Platform.WINDOWS)
    stored = ["a_b", "a/b", "Local Disk (C:)", "x", "X", "..", "CON"]

    assert host_names(stored, rule) == ["a_b", "a_b (2)", "Local Disk (C_)", "x", "X (2)", "_", "_CON"]


def test_host_names_never_fail_on_an_empty_folder_or_repeats_of_one_name() -> None:
    rule = NameRule.export(Platform.POSIX)

    assert host_names([], rule) == []
    assert host_names(["", "", "."], rule) == ["_", "_ (2)", "_ (3)"]


def test_a_namer_numbers_names_its_siblings_have() -> None:
    posix = Namer(NameRule.files(Platform.POSIX))
    assert posix.rule == NameRule.files(Platform.POSIX)
    assert posix.name("Re: hi.eml") == "Re: hi.eml"
    assert posix.name("Re: hi.eml") == "Re: hi (2).eml"
    assert posix.name("re: HI.eml") == "re: HI.eml"
    assert posix.name("a/b") == "a_b"
    assert posix.name("a_b") == "a_b (2)"
    assert posix.claim("free")
    assert not posix.claim("free")
    assert not posix.claim("a/b")
    windows = Namer(NameRule.files(Platform.WINDOWS))
    assert windows.name("Re: hi.eml") == "Re_ hi.eml"
    assert windows.name("re_ HI.eml") == "re_ HI (2).eml"
    mac = Namer(NameRule.files(Platform.CASE_INSENSITIVE_POSIX))
    assert mac.name("Inbox") == "Inbox"
    assert mac.name("INBOX") == "INBOX (2)"


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("Case.TXT", "case.txt"),
        ("café.txt", "café.txt"),
        ("CAFÉ", "café"),
        ("K.txt", "k.txt"),  # noqa: RUF001 -- the Kelvin sign, on purpose
        ("ſ", "s"),  # noqa: RUF001 -- long s, on purpose
        ("straße", "STRASSE"),
        ("STRAẞE", "strasse"),
    ],
)
def test_spellings_of_one_name_share_a_key(a: str, b: str) -> None:
    rule = NameRule.files(Platform.WINDOWS)
    assert rule.fold(a) == rule.fold(b)


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("a.txt", "b.txt"),
        ("café", "cabé"),
        ("文件", "文字"),
        ("ファイル", "フィル"),
        ("안녕", "안남"),
        ("İd", "id"),
    ],
)
def test_other_names_keep_their_own_keys(a: str, b: str) -> None:
    rule = NameRule.files(Platform.WINDOWS)
    assert rule.fold(a) != rule.fold(b)


@pytest.mark.parametrize("name", ["CON", "con", "Nul", "AUX.txt", "prn.tar.gz", "COM1", "com9.log", "LPT1", "lpt9"])
def test_windows_reserved_basename_matches_device_names_with_or_without_an_extension(name: str) -> None:
    assert windows_reserved_basename(name)


@pytest.mark.parametrize("name", ["console", "COM0", "COM10", "LPT0", "nulls", "my.con", "", "CONX.txt"])
def test_windows_reserved_basename_leaves_other_names_alone(name: str) -> None:
    assert not windows_reserved_basename(name)


_SPELLINGS = ["readme.TXT", "straße", "ŉ-apostrophe", "ﬁle", "İstanbul", "ǅ", "ΣΊΣΥΦΟΣ", "ﬀ ǰ ß", "日本語", ""]


@pytest.mark.parametrize("name", _SPELLINGS)
def test_a_caseless_key_upper_cases_only_what_stays_one_character(name: str) -> None:
    simple = "".join(up if len(up := c.upper()) == 1 else c for c in name)
    expected = unicodedata.normalize("NFD", unicodedata.normalize("NFD", simple).casefold())
    assert NameRule.files(Platform.WINDOWS).fold(name) == expected


@pytest.mark.parametrize("platform", list(Platform))
@pytest.mark.parametrize("name", [n for n in _SPELLINGS if n] + ["a.b.c", " lead", "x" * 255])
def test_a_valid_name_is_its_own_safe_name(platform: Platform, name: str) -> None:
    rule = NameRule.files(platform)
    assert rule.valid(name)
    assert rule.safe(name) == name
