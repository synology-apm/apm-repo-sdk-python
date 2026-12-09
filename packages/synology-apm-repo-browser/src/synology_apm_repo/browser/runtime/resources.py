"""``ResourceTable``: the one holder of the app's live, closable SDK objects
(each ``Repository`` and ``VersionViews``), which models address by
``RepoHandle``/``ViewsHandle``.

A repository is disposed of through ``Session.close_repo()``, which also
releases its store once no other repository uses it.
"""

from __future__ import annotations

from synology_apm_repo.browser.core.keys import RepoHandle, ViewsHandle
from synology_apm_repo.browser.runtime.load_gate import LoadGate
from synology_apm_repo.sdk import Repository, Session, VersionViews


class ResourceTable:
    """One instance per running app, not per screen — a repository opened
    by ``ConnectDialog`` outlives the screen that opened it."""

    def __init__(self, session: Session) -> None:
        self._session = session
        #: Shared by every effect that calls into a repository: loads hold it
        #: shared, a cache invalidation holds it exclusively (see ``LoadGate``).
        self.load_gate = LoadGate()
        self._repos: dict[RepoHandle, Repository] = {}
        self._views: dict[ViewsHandle, VersionViews] = {}
        self._views_repos: dict[ViewsHandle, Repository] = {}
        #: The releases each held handle waits for beyond its first (``hold_views``).
        self._holds: dict[ViewsHandle, int] = {}
        self._next_repo_handle = 1
        self._next_views_handle = 1

    def put_repo(self, repo: Repository) -> RepoHandle:
        handle = RepoHandle(self._next_repo_handle)
        self._next_repo_handle += 1
        self._repos[handle] = repo
        return handle

    def repo(self, handle: RepoHandle) -> Repository | None:
        """``None`` when ``handle`` was already released, which callers
        treat as nothing to do: a duplicate release is expected."""
        return self._repos.get(handle)

    def put_views(self, views: VersionViews, repo: Repository | None = None) -> ViewsHandle:
        """Hold ``views``; pass the ``repo`` that handed them out so releasing
        the handle also stops that repository tracking them."""
        handle = ViewsHandle(self._next_views_handle)
        self._next_views_handle += 1
        self._views[handle] = views
        if repo is not None:
            self._views_repos[handle] = repo
        return handle

    def views(self, handle: ViewsHandle) -> VersionViews | None:
        """``None`` when ``handle`` was already released, as for ``repo()``."""
        return self._views.get(handle)

    def hold_views(self, handle: ViewsHandle) -> None:
        """Keep ``handle``'s views open for one more ``release_views``; nothing when it
        was already released."""
        if handle in self._views:
            self._holds[handle] = self._holds.get(handle, 0) + 1

    async def release_repo(self, handle: RepoHandle) -> None:
        """Pops ``handle`` (before the ``await``, so a duplicate release
        finds it gone) and closes it via ``Session.close_repo()``."""
        repo = self._repos.pop(handle, None)
        if repo is not None:
            await self._session.close_repo(repo)

    async def release_views(self, handle: ViewsHandle) -> None:
        """Pops ``handle`` like ``release_repo`` and closes it, through its
        repository when it has one. The caller first drains workers still
        reading through it. A held handle (``hold_views``) only drops one hold."""
        if (holds := self._holds.get(handle, 0)) > 0:
            if holds == 1:
                del self._holds[handle]
            else:
                self._holds[handle] = holds - 1
            return
        views = self._views.pop(handle, None)
        repo = self._views_repos.pop(handle, None)
        if views is None:
            return
        if repo is not None:
            await repo.release(views)
        else:
            await views.close()
