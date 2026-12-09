"""Shared key/action-delegation helpers."""

from __future__ import annotations

from typing import Any

from textual.screen import Screen


def forward_to_focused(screen: Screen[Any], action_name: str) -> None:
    """Runs ``action_name`` on the focused widget if it has that action
    (``DataTable``/``Tree`` do; an ``Input`` doesn't, and ignores it)."""
    action = getattr(screen.focused, action_name, None)
    if callable(action):
        action()
