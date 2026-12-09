"""``AsyncKeyedCache``: the SDK's one ``key -> value`` memoizing cache
(``await`` a fetch on a miss, store it, optionally evict LRU entries past a
cap), so each cache only supplies its fetch function, and ``Admit``, whether a
read's fetch is kept by the caches it passes through. A stdlib-only leaf that
every layer may import."""

from __future__ import annotations

import asyncio
import dataclasses
import enum
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping
from typing import override


class Admit(enum.Enum):
    """Whether what a read fetches is admitted into the caches it passes through
    (``AsyncKeyedCache.resolve_each``, a pool's chunk cache, a ``CachingStore``'s
    disk cache). Either way a cache serves what it already holds."""

    CACHE = "cache"
    """Kept for the next read to find. For a read likely to be repeated
    (browsing, a preview)."""
    PASS = "pass"
    """Passed through and not kept. For a read made once (an export, a verify,
    a ``cat``), so it does not push out what browsing keeps."""


@dataclasses.dataclass(frozen=True, slots=True)
class CacheStats:
    """A point-in-time snapshot of one ``AsyncKeyedCache``.

    Attributes:
        size: Entries currently settled in the cache.
        maxsize: The cache's bound, or ``None`` if unbounded.
        hits: Keys ``resolve``/``resolve_many``/``resolve_each``/``lookup``
            served from a settled entry.
        misses: Keys ``resolve``/``resolve_many``/``resolve_each`` started a
            fetch for, and ``lookup`` calls that found nothing; a key joining
            an in-flight fetch counts as neither.
        evictions: Entries dropped to stay within ``maxsize``.
    """

    size: int
    maxsize: int | None
    hits: int
    misses: int
    evictions: int


class AsyncKeyedCache[K, V](Mapping[K, V]):
    """A ``key -> value`` cache backed by an async ``fetch`` callback;
    ``resolve_each`` (and ``resolve_many``, its collected form, and
    ``resolve``, the one-key form) is the fetch-and-store operation, and
    concurrent callers missing one key share one fetch of it.

    The ``Mapping`` interface is a live, read-only view of the settled
    entries; it never fetches or blocks. ``maxsize`` (``None`` =
    unbounded) may be reassigned; the new cap applies at the next store.
    """

    def __init__(
        self,
        fetch: Callable[[K], Awaitable[V]] | None = None,
        *,
        maxsize: int | None = None,
    ) -> None:
        self._fetch = fetch
        self.maxsize = maxsize
        self._store: OrderedDict[K, V] = OrderedDict()
        self._inflight: dict[K, asyncio.Future[V]] = {}
        # In-flight keys that invalidate() hit before their fetch finished:
        # the owner skips writing that stale result to _store. Holds only
        # in-flight keys, so it never outgrows _inflight.
        self._stale: set[K] = set()
        # In-flight keys fetched by a caller that keeps nothing, and those of
        # them a keeping caller joined: stored after all. Both hold only
        # in-flight keys.
        self._passing: set[K] = set()
        self._wanted: set[K] = set()
        self.hits = 0
        self.misses = 0
        self.evictions = 0

    # -- Mapping (sync, read-only, never fetches) ---------------------------

    @override
    def __len__(self) -> int:
        return len(self._store)

    @override
    def __iter__(self) -> Iterator[K]:
        return iter(self._store)

    @override
    def __getitem__(self, key: K) -> V:
        return self._store[key]

    def stats(self) -> CacheStats:
        """Counters since construction; ``invalidate`` does not reset them."""
        return CacheStats(
            size=len(self._store),
            maxsize=self.maxsize,
            hits=self.hits,
            misses=self.misses,
            evictions=self.evictions,
        )

    # -- the actual cache operation ------------------------------------------

    def lookup[D](self, key: K, default: D) -> V | D:
        """``resolve`` without the fetch: the settled value for ``key``,
        counted as a hit and marked most recently used, or ``default``,
        counted as a miss, for a caller that fetches misses itself. Unlike
        the ``Mapping`` view, this touches recency and the counters."""
        store = self._store
        if key in store:
            self.hits += 1
            store.move_to_end(key)
            return store[key]
        self.misses += 1
        return default

    def put(self, key: K, value: V) -> None:
        """Store ``value`` for ``key`` without a fetch, overwriting any
        existing entry."""
        self._store[key] = value
        self._store.move_to_end(key)
        self._evict()

    def _evict(self) -> None:
        if self.maxsize is not None:
            while len(self._store) > self.maxsize:
                self._store.popitem(last=False)
                self.evictions += 1

    async def resolve(self, key: K, fetch: Callable[[K], Awaitable[V]] | None = None) -> V:
        """``resolve_many`` for ``key`` alone, with ``fetch`` (else the
        construction-time fetch) fetching it.

        Raises:
            TypeError: A fetch is needed and none was bound or passed.
        """
        effective_fetch = fetch if fetch is not None else self._fetch

        async def fetch_one(keys: list[K]) -> dict[K, V]:
            if effective_fetch is None:
                raise TypeError(f"resolve({key!r}): no fetch function bound at construction or passed here")
            return {key: await effective_fetch(key)}

        return (await self.resolve_many((key,), fetch_one))[key]

    async def resolve_many(
        self,
        keys: Iterable[K],
        fetch_many: Callable[[list[K]], Awaitable[Mapping[K, V]]],
    ) -> dict[K, V]:
        """``resolve_each`` collected: the value for every key in ``keys``,
        the missing ones from one ``fetch_many(missing)`` call, which
        returns a value for each key it is given (others are ignored).

        Raises:
            KeyError: ``fetch_many`` left out a key it was given.
        """
        out: dict[K, V] = {}

        async def fetch(missing: list[K], deliver: Callable[[Mapping[K, V]], None]) -> None:
            got = await fetch_many(missing)
            deliver({key: got[key] for key in missing})

        await self.resolve_each(keys, fetch, out.__setitem__)
        return out

    async def resolve_each(
        self,
        keys: Iterable[K],
        fetch: Callable[[list[K], Callable[[Mapping[K, V]], None]], Awaitable[None]],
        on_value: Callable[[K, V], None],
        *,
        admit: Admit = Admit.CACHE,
    ) -> None:
        """``on_value(key, value)`` for every key in ``keys``, each once: the
        settled ones at once, those another caller is fetching as that fetch
        delivers them, and the rest from one ``fetch(missing, deliver)``
        call, which hands its values to ``deliver`` in batches as it gets
        them. Each batch is stored, given to the callers waiting on its keys
        and to ``on_value`` before the next is fetched, so no batch is held
        until the fetch ends. A caller arriving while this call fetches joins
        its keys likewise. A failed fetch's error goes to its own caller
        only: the keys it delivered stay delivered; when it fails or its
        caller is cancelled, a joiner of a key it did not deliver that isn't
        cancelled itself fetches the key anew. A joiner's own cancellation
        never reaches the fetch.

        With ``Admit.PASS`` (a read made once) nothing is stored and a
        settled key's recency is left as it is, unless an ``Admit.CACHE``
        caller joins the fetch: then its keys are stored as that caller's
        own fetch would store them.

        Raises:
            KeyError: ``fetch`` delivered a key it was not given, a key
                twice, or left a key out.
        """
        # No lock: on one event loop nothing below runs concurrently with
        # another resolve_each() except across the awaits, and the in-flight
        # futures are what join callers there.
        #
        # A fetch may legitimately resolve to None (a cached "checked, found
        # nothing"), so presence is checked by key membership, not truthiness.
        keep = admit is Admit.CACHE
        pending = list(dict.fromkeys(keys))
        while pending:
            joined: list[tuple[K, asyncio.Future[V]]] = []
            missing: list[K] = []
            for key in pending:
                if key in self._store:
                    self.hits += 1
                    if keep:
                        self._store.move_to_end(key)
                    on_value(key, self._store[key])
                elif (future := self._inflight.get(key)) is not None:
                    if keep and key in self._passing:
                        self._wanted.add(key)
                    joined.append((key, future))
                else:
                    missing.append(key)
            if missing:
                await self._fetch_each(missing, fetch, on_value, keep)
            pending = []
            for key, future in joined:
                try:
                    # Shielded: awaiting the bare future would cancel it, and
                    # with it every other joiner, when this caller is cancelled.
                    value = await asyncio.shield(future)
                except asyncio.CancelledError:
                    _reraise_if_this_task_is_cancelled()
                    # The fetch failed or its caller was cancelled.
                    pending.append(key)
                    continue
                on_value(key, value)

    async def _fetch_each(
        self,
        keys: list[K],
        fetch: Callable[[list[K], Callable[[Mapping[K, V]], None]], Awaitable[None]],
        on_value: Callable[[K, V], None],
        keep: bool,
    ) -> None:
        self.misses += len(keys)
        loop = asyncio.get_running_loop()
        futures: dict[K, asyncio.Future[V]] = {key: loop.create_future() for key in keys}
        self._inflight.update(futures)
        if not keep:
            self._passing.update(keys)

        def deliver(batch: Mapping[K, V]) -> None:
            for key, value in batch.items():
                future = futures.get(key)
                if future is None or future.done():
                    raise KeyError(key)
                store = keep or key in self._wanted
                self._passing.discard(key)
                self._wanted.discard(key)
                # A concurrent invalidate() on this key wins: the stale result is
                # not written back (though the waiters in flight still get it).
                if key in self._stale:
                    self._stale.discard(key)
                elif store:
                    self._store[key] = value
                    self._store.move_to_end(key)
                del self._inflight[key]
                future.set_result(value)
                on_value(key, value)
            self._evict()

        try:
            await fetch(keys, deliver)
            if left := [key for key, future in futures.items() if not future.done()]:
                raise KeyError(left[0])
        except BaseException:
            for key, future in futures.items():
                if future.done():
                    continue
                del self._inflight[key]
                self._stale.discard(key)
                self._passing.discard(key)
                self._wanted.discard(key)
                # A cancelled future sends its joiners to fetch the key anew.
                future.cancel()
            raise

    def invalidate(self, key: K | None = None) -> None:
        """Drop ``key`` (every entry when ``None``); a fetch already in
        flight for it still answers its waiters but is not stored."""
        if key is None:
            self._store.clear()
            self._stale.update(self._inflight)
        else:
            self._store.pop(key, None)
            if key in self._inflight:
                self._stale.add(key)

    async def quiesce(self) -> None:
        """Wait for every fetch in flight right now to end, however it ends
        (a failure goes to its caller); use it when the values need no
        closing."""
        for future in list(self._inflight.values()):
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                _reraise_if_this_task_is_cancelled()

    async def settle_all(self) -> dict[K, V]:
        """Wait until no fetch is in flight, including one that starts while
        this waits, e.g. before closing the values. A caller that calls
        ``invalidate()`` before its next ``await`` thus drops exactly the
        values returned.

        Returns every settled value plus every in-flight fetch's value —
        including one an ``invalidate()`` keeps out of the cache, which still
        needs closing. A failed fetch adds nothing (its caller gets the
        error). A fetch made with ``Admit.PASS`` is its caller's, yet its
        value is returned too: a cache whose values need closing is resolved
        with ``Admit.CACHE`` only. Never starts a fetch; only this task's own
        cancellation propagates.
        """
        # A value evicted during the wait is still returned, unless its key is refetched.
        held_at_entry = dict(self._store)
        landed: dict[K, V] = {}
        awaited: set[asyncio.Future[V]] = set()
        while pending := [(key, future) for key, future in self._inflight.items() if future not in awaited]:
            for key, future in pending:
                awaited.add(future)
                try:
                    landed[key] = await asyncio.shield(future)
                except asyncio.CancelledError:
                    _reraise_if_this_task_is_cancelled()
        return {**held_at_entry, **self._store, **landed}


def _reraise_if_this_task_is_cancelled() -> None:
    """Inside ``except CancelledError``: re-raise when the current task is the
    one being cancelled. Otherwise the error came from awaiting another
    caller's fetch, whose task was cancelled, and the caller carries on."""
    task = asyncio.current_task()
    if task is None or task.cancelling():
        raise
