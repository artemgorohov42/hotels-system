"""Bounded queue of accepted channel bookings and the pool that empties it."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress


class QueueIsFull(Exception):
    pass


class AdmissionQueue:
    """asyncio.Queue with a place reserved before the request is saved to the database.

    All methods run in one event loop without `await` between the check and the change, so two
    requests cannot take the same place. Workers wait in `get()` on a future, without polling.
    """

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._items: asyncio.Queue[str] = asyncio.Queue()
        self._reserved = 0

    def __len__(self) -> int:
        return self._items.qsize() + self._reserved

    def reserve(self) -> None:
        if len(self) >= self.capacity:
            raise QueueIsFull
        self._reserved += 1

    def release(self) -> None:
        self._reserved -= 1

    def put_reserved(self, request_id: str) -> None:
        self._reserved -= 1
        self._items.put_nowait(request_id)

    async def get(self) -> str:
        return await self._items.get()


class WorkerPool:
    """Exactly `size` handlers, each processes one request at a time."""

    def __init__(self, queue: AdmissionQueue, size: int, process: Callable[[str], Awaitable[None]]) -> None:
        self.size = size
        self.busy = 0
        self._queue = queue
        self._process = process
        self._tasks: list[asyncio.Task[None]] = []

    def start(self) -> None:
        self._tasks = [asyncio.create_task(self._work(), name=f"worker-{n}") for n in range(self.size)]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with suppress(asyncio.CancelledError):
                await task

    async def _work(self) -> None:
        while True:
            request_id = await self._queue.get()
            self.busy += 1
            try:
                await self._process(request_id)
            finally:
                self.busy -= 1
