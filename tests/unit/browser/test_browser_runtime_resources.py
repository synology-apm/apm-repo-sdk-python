"""Unit tests for ``browser.runtime.resources.ResourceTable``: handle
minting/lookup, and that repository disposal goes through
``Session.close_repo()``, which also releases the repository's store."""

from __future__ import annotations

from typing import cast

import pytest

from support.fakes import faithful_to
from support.refs import browse_ref
from synology_apm_repo.browser.runtime.resources import ResourceTable
from synology_apm_repo.sdk import VersionViews
from synology_apm_repo.sdk.api import Repository, Session
from synology_apm_repo.sdk.units.base import Node
from synology_apm_repo.sdk.units.unit_provider import ClosableUnitProvider
from unit.browser.browse_screen_fakes import fake_repository
from unit.browser.unit_screen_fakes import FakeVersionViews, PagedTreeProvider


def _tracked_close_repo(monkeypatch: pytest.MonkeyPatch, session: Session) -> list[Repository]:
    calls: list[Repository] = []

    async def _fake_close_repo(repo: Repository) -> None:
        calls.append(repo)

    monkeypatch.setattr(session, "close_repo", _fake_close_repo)
    return calls


def test_put_repo_then_repo_returns_the_same_object() -> None:
    table = ResourceTable(Session())
    repo = fake_repository()
    handle = table.put_repo(repo)
    assert table.repo(handle) is repo


def test_two_puts_mint_distinct_handles() -> None:
    table = ResourceTable(Session())
    handle_a = table.put_repo(fake_repository("a"))
    handle_b = table.put_repo(fake_repository("b"))
    assert handle_a != handle_b


def test_repo_returns_none_for_an_unknown_handle() -> None:
    table = ResourceTable(Session())
    handle = table.put_repo(fake_repository())
    other_table = ResourceTable(Session())  # handle minted by a different table entirely
    assert other_table.repo(handle) is None


async def test_release_repo_closes_via_session_close_repo(monkeypatch: pytest.MonkeyPatch) -> None:
    session = Session()
    close_repo_calls = _tracked_close_repo(monkeypatch, session)
    table = ResourceTable(session)
    repo = fake_repository()
    handle = table.put_repo(repo)

    await table.release_repo(handle)

    assert close_repo_calls == [repo]


async def test_release_repo_removes_the_handle() -> None:
    table = ResourceTable(Session())
    handle = table.put_repo(fake_repository())
    await table.release_repo(handle)
    assert table.repo(handle) is None


async def test_release_repo_is_a_no_op_for_an_already_released_handle(monkeypatch: pytest.MonkeyPatch) -> None:
    """A duplicate release of one handle (e.g. from two overlapping
    ``CloseRepos`` commands) must not double-close."""
    session = Session()
    close_repo_calls = _tracked_close_repo(monkeypatch, session)
    table = ResourceTable(session)
    handle = table.put_repo(fake_repository())

    await table.release_repo(handle)
    await table.release_repo(handle)

    assert len(close_repo_calls) == 1


def _views() -> FakeVersionViews:
    return FakeVersionViews(PagedTreeProvider(Node(ref=browse_ref("repo"), name="root", is_leaf=False), {}))


def test_put_views_then_views_returns_the_same_object() -> None:
    table = ResourceTable(Session())
    views = _views()
    handle = table.put_views(views)
    assert table.views(handle) is views


async def test_release_views_closes_them() -> None:
    table = ResourceTable(Session())
    views = _views()
    handle = table.put_views(views)

    await table.release_views(handle)

    assert views.close_calls == 1
    assert table.views(handle) is None


async def test_release_views_is_a_no_op_for_an_already_released_handle() -> None:
    table = ResourceTable(Session())
    views = _views()
    handle = table.put_views(views)

    await table.release_views(handle)
    await table.release_views(handle)

    assert views.close_calls == 1


@faithful_to(Repository)
class _TrackingRepo:
    """Records ``release`` calls, as ``Repository`` does."""

    def __init__(self) -> None:
        self.released: list[object] = []

    async def release(self, owner: ClosableUnitProvider | VersionViews) -> None:
        self.released.append(owner)
        await owner.close()


async def test_release_views_goes_through_the_repository_that_handed_them_out() -> None:
    table = ResourceTable(Session())
    views = _views()
    repo = _TrackingRepo()
    handle = table.put_views(views, cast(Repository, repo))

    await table.release_views(handle)

    assert repo.released == [views]
    assert views.close_calls == 1
    assert table.views(handle) is None


async def test_releasing_the_same_views_handle_twice_releases_them_through_the_repository_once() -> None:
    table = ResourceTable(Session())
    repo = _TrackingRepo()
    handle = table.put_views(_views(), cast(Repository, repo))

    await table.release_views(handle)
    await table.release_views(handle)

    assert len(repo.released) == 1
