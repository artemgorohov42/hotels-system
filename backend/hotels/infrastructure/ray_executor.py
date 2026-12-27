"""Processing of channel bookings by Ray tasks (lab 3)."""

import asyncio
import random
import time

import httpx
import ray

from ..config import settings
from .effect_receiver import send_effect
from .faults import fault
from .jsonlog import log


@ray.remote(num_cpus=0.25, max_retries=3)
def confirm_in_channel(request_id: str, slow_call_ms: tuple[int, int]) -> str:
    """The slow call, then the effect is sent to the receiver: the task itself never writes to the database.

    `max_retries` repeats the task after the death of its process. The effect key `request_id` is an
    argument, so all attempts have the same one.
    """
    time.sleep(random.uniform(*slow_call_ms) / 1000)
    with httpx.Client() as client:
        decision = send_effect(client, request_id)
    fault("after_effect_before_ack")
    return decision


class RayExecutor:
    """Each worker of the pool waits for one task, so at most `concurrency` tasks are unfinished.

    The rest of the requests stay in the bounded queue, and a slow cluster turns into 429.
    """

    concurrency = settings.in_flight_limit

    def __init__(self) -> None:
        self._connecting = asyncio.Lock()

    async def run(self, request_id: str) -> None:
        await self._ensure_connected()
        reference = await asyncio.to_thread(confirm_in_channel.remote, request_id, settings.slow_call_ms)
        await asyncio.wrap_future(reference.future())

    async def _ensure_connected(self) -> None:
        async with self._connecting:
            if not ray.is_initialized():
                await asyncio.to_thread(ray.init, settings.ray_address, ignore_reinit_error=True)
                log("ray.connected", address=settings.ray_address)
