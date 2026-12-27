"""Bookings of partner channels: accept into the queue, process by the pool, report the state."""

import asyncio
import random
from typing import Any, Protocol

import psycopg

from ...config import settings
from ...domain.errors import Conflict, NotFound
from ...domain.stay import Stay
from ...infrastructure import db
from ...infrastructure.jsonlog import log
from ...infrastructure.repositories import channel_requests
from ..shared.sale import require_room_type
from . import channel_effects
from .channel_queue import AdmissionQueue, WorkerPool
from .channel_timing import Timing

FINAL_STATES = ("done", "rejected", "failed")
MAX_PAUSE_S = 10


class Executor(Protocol):
    """Where the slow call runs. `concurrency` bounds the number of unfinished tasks."""

    concurrency: int

    async def run(self, request_id: str) -> None: ...


class LocalExecutor:
    """Lab 1: the slow call waits in the event loop and does not block accepting."""

    concurrency = settings.workers

    async def run(self, request_id: str) -> None:
        low, high = settings.slow_call_ms
        await asyncio.sleep(random.uniform(low, high) / 1000)
        await channel_effects.accept(request_id)


class ChannelBookings:
    def __init__(self, executor: Executor) -> None:
        self._executor = executor
        self.queue = AdmissionQueue(settings.queue_capacity)
        self.pool = WorkerPool(self.queue, executor.concurrency, self._process)
        self.timing = Timing()
        self.rejected_by_queue = 0

    async def start(self) -> None:
        async with db.transaction() as conn:
            if interrupted := await channel_requests.fail_unfinished(conn):
                log("channel.interrupted", requests=interrupted)
        self.pool.start()

    async def stop(self) -> None:
        await self.pool.stop()

    async def submit(self, request_id: str, room_type_id: str, stay: Stay) -> None:
        """Raises QueueIsFull at once, before anything is saved."""
        try:
            self.queue.reserve()
        except Exception:
            self.rejected_by_queue += 1
            raise

        try:
            async with db.transaction() as conn:
                await require_room_type(conn, room_type_id)
                if not await channel_requests.insert(conn, request_id, room_type_id, stay):
                    raise Conflict("duplicate-request", "A booking with this request_id was already accepted")
        except BaseException:
            self.queue.release()
            raise

        self.timing.arrived(request_id)
        self.queue.put_reserved(request_id)

    async def get(self, request_id: str) -> dict[str, Any]:
        async with db.connection() as conn:
            request = await channel_requests.get(conn, request_id)
        if request is None:
            raise NotFound("request-not-found", "Channel booking not found")
        if request["state"] in FINAL_STATES:
            self.timing.delivered(request_id)
        return {**request, "timing": self.timing.of(request_id)}

    async def _process(self, request_id: str) -> None:
        """Every accepted request reaches a final state, whatever happens to its task."""
        self.timing.started(request_id)
        try:
            async with db.connection() as conn:
                await channel_requests.mark_processing(conn, request_id)
            await self._executor.run(request_id)
        except Exception as exc:
            log("channel.failed", request_id=request_id, error=type(exc).__name__, detail=str(exc)[:300])
            await self._fail(request_id, type(exc).__name__)
        finally:
            self.timing.finished(request_id)

    async def _fail(self, request_id: str, reason: str) -> None:
        """Unless the effect has been applied meanwhile: a final state never changes.

        While the database is down the worker waits here, and the rest of the queue stays untouched.
        """
        pause = 1
        while True:
            try:
                async with db.transaction() as conn:
                    request = await channel_requests.get(conn, request_id, lock=True)
                    if request["state"] not in FINAL_STATES:
                        await channel_requests.finish(conn, request_id, "failed", reason)
                return
            except psycopg.OperationalError as exc:
                log("channel.state_retry", request_id=request_id, error=type(exc).__name__)
            except Exception as exc:
                log("channel.state_lost", request_id=request_id, error=type(exc).__name__)
                return
            await asyncio.sleep(pause)
            pause = min(pause * 2, MAX_PAUSE_S)
