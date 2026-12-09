"""``Turns`` (``sdk/_util/turns.py``): work on the loop's thread yields once a turn's budget
is spent, and only then."""

from __future__ import annotations

import asyncio

from synology_apm_repo.sdk._util.turns import Turns


async def _ran_meanwhile(turns: Turns, items: int) -> int:
    """How many times another task ran while ``items`` items ran, each followed by
    ``turns.pause()``."""
    ticks = 0

    async def other() -> None:
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    task = asyncio.create_task(other())
    await asyncio.sleep(0)
    ticks = 0
    for _ in range(items):
        await turns.pause()
    task.cancel()
    return ticks


async def test_a_spent_budget_yields_to_the_loop() -> None:
    assert await _ran_meanwhile(Turns(budget=0.0), 5) == 5


async def test_an_unspent_budget_keeps_the_turn() -> None:
    assert await _ran_meanwhile(Turns(budget=60.0), 5) == 0
