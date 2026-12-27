"""Common part of the background processes: stop on SIGTERM, survive failures of dependencies."""

import asyncio
import signal
from collections.abc import Awaitable, Callable

from ..infrastructure import db
from ..infrastructure.jsonlog import log

PAUSE_AFTER_ERROR_S = 2


def run(work: Callable[[asyncio.Event], Awaitable[None]], pool_size: int) -> None:
    async def wrapper() -> None:
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_running_loop().add_signal_handler(sig, stop.set)

        await db.open_pool(pool_size)
        log("process.started")
        try:
            await work(stop)
        finally:
            await db.close_pool()
        log("process.stopped")

    asyncio.run(wrapper())


async def sleep_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), seconds)
    except TimeoutError:
        pass


async def keep_running(name: str, stop: asyncio.Event, step: Callable[[], Awaitable[None]]) -> None:
    """Repeat `step` until `stop`; after an error wait and start again."""
    while not stop.is_set():
        try:
            await step()
        except Exception as exc:
            log("process.error", step=name, error=type(exc).__name__, detail=str(exc)[:300])
            await sleep_or_stop(stop, PAUSE_AFTER_ERROR_S)
