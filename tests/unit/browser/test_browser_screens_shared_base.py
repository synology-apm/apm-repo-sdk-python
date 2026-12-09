"""Every screen of the browser builds on ``BrowserScreen``/``BrowserModal``, and no
class of the package cuts a Textual base out of the chain Textual gathers CSS from."""

from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Iterator

import pytest
from textual.dom import DOMNode
from textual.screen import Screen

import synology_apm_repo.browser as browser_package
from synology_apm_repo.browser.screens._shared import BrowserModal, BrowserScreen


def _subclasses(cls: type[DOMNode]) -> Iterator[type[DOMNode]]:
    for sub in cls.__subclasses__():
        yield sub
        yield from _subclasses(sub)


def _package_dom_classes() -> list[type[DOMNode]]:
    for module in pkgutil.walk_packages(browser_package.__path__, f"{browser_package.__name__}."):
        importlib.import_module(module.name)
    found = {cls for cls in _subclasses(DOMNode) if cls.__module__.startswith(browser_package.__name__)}
    return sorted(found, key=lambda cls: f"{cls.__module__}.{cls.__qualname__}")


_CLASSES = _package_dom_classes()
_SCREENS = [cls for cls in _CLASSES if issubclass(cls, Screen)]


def test_the_package_has_screens_to_check() -> None:
    assert {"UnitScreen", "BrowseScreen", "ExportScreen", "HelpScreen"} <= {cls.__name__ for cls in _SCREENS}


@pytest.mark.parametrize("cls", _CLASSES, ids=lambda cls: cls.__qualname__)
def test_textual_gathers_css_from_every_textual_base(cls: type[DOMNode]) -> None:
    """Textual follows only a class's first ``DOMNode`` base for ``DEFAULT_CSS``, type
    selectors and ``COMPONENT_CLASSES``: a mixin subclassing ``DOMNode`` listed before
    ``Screen`` left every screen without ``screen--selection``, and selecting text
    raised ``KeyError``."""
    textual_bases = [b for b in cls.__mro__ if issubclass(b, DOMNode) and b.__module__.startswith("textual.")]
    assert set(textual_bases) <= set(cls._css_bases(cls))


@pytest.mark.parametrize("cls", _SCREENS, ids=lambda cls: cls.__qualname__)
def test_every_screen_builds_on_a_browser_base(cls: type[Screen[object]]) -> None:
    assert issubclass(cls, BrowserScreen | BrowserModal)
    assert "screen--selection" in cls._get_component_classes()
