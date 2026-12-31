"""Verify that a recorded request starts the next poll early."""

from __future__ import annotations

import asyncio
import threading

from mycelial.services.server import signal_loop, wait_for_event


def test_an_event_from_a_thread_ends_the_wait_early() -> None:
    async def run() -> tuple[float, float]:
        loop = asyncio.get_running_loop()
        stopped, arrived = asyncio.Event(), asyncio.Event()
        started = loop.time()
        await wait_for_event((stopped, arrived), 0.05)
        quiet = loop.time() - started
        threading.Timer(0.01, signal_loop, (loop, arrived)).start()
        started = loop.time()
        await wait_for_event((stopped, arrived), 5)
        return quiet, loop.time() - started

    quiet, early = asyncio.run(run())
    assert quiet >= 0.04
    assert early < 4


def test_a_closed_loop_ignores_a_late_signal() -> None:
    loop = asyncio.new_event_loop()
    loop.close()
    signal_loop(loop, asyncio.Event())
