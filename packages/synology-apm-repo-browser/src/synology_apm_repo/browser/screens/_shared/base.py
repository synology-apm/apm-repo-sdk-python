"""``BrowserScreen`` and ``BrowserModal``: the base class of every screen.

Each is a single-inheritance subclass of Textual's ``Screen`` or ``ModalScreen``.
Textual follows only the first ``DOMNode`` base of a class to gather its CSS
(``DEFAULT_CSS``, type selectors, ``COMPONENT_CLASSES`` such as
``screen--selection``), so a mixin that subclasses a Textual class, listed
before ``Screen``, cuts ``Screen`` off; none is used here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from textual.messages import Prune
from textual.screen import ModalScreen, Screen

if TYPE_CHECKING:
    from synology_apm_repo.browser.app import ApmRepoBrowserApp


def _browser_app(screen: Screen[Any]) -> ApmRepoBrowserApp:
    return cast("ApmRepoBrowserApp", screen.app)


class BrowserScreen[R](Screen[R]):
    """A full screen of this app.

    When Textual starts removing it, before any of its widgets go (``on_unmount``
    comes only after), its own workers are cancelled and ``_release_on_prune``
    runs, so nothing still in flight writes to a widget being removed.
    """

    @property
    def app_state(self) -> ApmRepoBrowserApp:
        """``self.app`` as the ``ApmRepoBrowserApp`` every screen runs under."""
        return _browser_app(self)

    def _on_prune(self, _event: Prune) -> None:
        self.workers.cancel_node(self)
        self._release_on_prune()

    def _release_on_prune(self) -> None:
        """Drops anything else that renders into this screen (a store's
        subscriptions); nothing by default."""


class BrowserModal[R](ModalScreen[R]):
    """A dialog of this app: ``BrowserScreen``'s ``app_state`` and release on
    prune, and the App's common actions.

    A modal ends the binding chain at itself and Textual runs a binding's action
    on the node that declares it, so the ``COMMON_BINDINGS`` a dialog binds
    (``q``/``d``/``?``) run ``action_quit_app``/``action_toggle_verbose``/
    ``action_show_help`` here, which hand them to the App. A dialog that does
    not bind them never runs these.
    """

    @property
    def app_state(self) -> ApmRepoBrowserApp:
        """``self.app`` as the ``ApmRepoBrowserApp`` every screen runs under."""
        return _browser_app(self)

    def _on_prune(self, _event: Prune) -> None:
        self.workers.cancel_node(self)
        self._release_on_prune()

    def _release_on_prune(self) -> None:
        """Drops anything else that renders into this dialog (a store's
        subscriptions); nothing by default."""

    def action_quit_app(self) -> None:
        self.app_state.action_quit_app()

    def action_toggle_verbose(self) -> None:
        self.app_state.action_toggle_verbose()

    def action_show_help(self) -> None:
        self.app_state.action_show_help()
