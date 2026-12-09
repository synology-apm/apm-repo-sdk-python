"""``Turns``: long work on the event loop's thread split into turns of a time budget."""

from __future__ import annotations

import asyncio
import time

#: The time one turn of work may hold the event loop, in seconds.
TURN_BUDGET = 0.002


class Turns:
    """Splits a loop of work over many items into turns of at most ``budget`` seconds:
    ``await turns.pause()`` between items yields to the event loop once the turn's budget is
    spent, so the loop keeps running other tasks however many items there are."""

    __slots__ = ("_budget", "_end")

    def __init__(self, budget: float = TURN_BUDGET) -> None:
        self._budget = budget
        self._end = time.perf_counter() + budget

    async def pause(self) -> None:
        """Yield to the event loop if this turn's budget is spent, then start a new turn."""
        if time.perf_counter() >= self._end:
            await asyncio.sleep(0)
            self._end = time.perf_counter() + self._budget
