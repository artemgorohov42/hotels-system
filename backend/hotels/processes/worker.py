"""Handler of domain events (prepayments, ready rooms) and periodic maintenance."""

import asyncio
import json
import random
from uuid import UUID

import httpx
import psycopg
from aiokafka.structs import ConsumerRecord

from ..application.shared import cleanup
from ..application.web import bookings, prepayments, room_ready
from ..config import settings
from ..infrastructure import kafka, payment_gateway
from ..infrastructure.faults import fault
from ..infrastructure.jsonlog import log
from ..infrastructure.repositories.outbox import DOMAIN_EVENTS
from ._background import keep_running, run, sleep_or_stop

CONSUMERS = 3  # one per partition: a slow payment delays only its own partition
MAINTENANCE_PAUSE_S = 5
MAX_BACKOFF_S = 10
MAX_ATTEMPTS = 5


class Interrupted(Exception):
    """The process is stopping: the message stays unconfirmed and will be read again."""


class EventHandler:
    def __init__(self, http: httpx.AsyncClient, stop: asyncio.Event) -> None:
        self._http = http
        self._stop = stop

    async def handle(self, record: ConsumerRecord) -> None:
        """An event that fails every time is set aside, otherwise it would stop its partition for good.

        It stays in the topic at the logged offset. An outage of the database is not its fault: the
        error goes up, the offset is not committed and the event is read again.
        """
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return await self._dispatch(record)
            except Interrupted, psycopg.OperationalError:
                raise
            except Exception as exc:
                where = {"topic": record.topic, "partition": record.partition, "offset": record.offset}
                name = "event.failed" if attempt < MAX_ATTEMPTS else "event.set_aside"
                log(name, **where, attempt=attempt, error=type(exc).__name__, detail=str(exc)[:300])
                if attempt < MAX_ATTEMPTS:
                    await sleep_or_stop(self._stop, attempt)
                    if self._stop.is_set():
                        raise Interrupted from exc

    async def _dispatch(self, record: ConsumerRecord) -> None:
        event = json.loads(record.value)
        event_id, payload = UUID(event["id"]), event["payload"]
        if event["type"] == "prepayment.requested":
            await self._charge(event_id, prepayments.PrepaymentRequest.from_payload(payload))
        elif event["type"] == "room.ready":
            await room_ready.handle(event_id, payload)

    async def _charge(self, event_id: UUID, request: prepayments.PrepaymentRequest) -> None:
        """The gateway is called outside of transactions; the key is the operation id in every attempt."""
        operation_id = request.operation_id
        await prepayments.mark_running(operation_id)
        result = await self._charge_with_retries(request)
        fault("after_external_before_commit")
        applied = await prepayments.apply_result(event_id, operation_id, result)
        log("prepayment.finished", operation_id=operation_id, accepted=result.accepted, applied=applied)

    async def _charge_with_retries(
        self, request: prepayments.PrepaymentRequest
    ) -> payment_gateway.ChargeResult:
        """Unavailability is temporary, so it is retried until there is a final answer."""
        attempt = 0
        while True:
            try:
                return await payment_gateway.charge(
                    self._http,
                    str(request.operation_id),
                    request.amount_minor,
                    request.currency,
                    request.description,
                )
            except payment_gateway.GatewayUnavailable as exc:
                attempt += 1
                pause = min(MAX_BACKOFF_S, 2**attempt * 0.5) * random.uniform(0.5, 1)
                log("prepayment.retry", operation_id=request.operation_id, attempt=attempt, error=str(exc))
                await sleep_or_stop(self._stop, pause)
                if self._stop.is_set():
                    raise Interrupted from exc


async def _work(stop: asyncio.Event) -> None:
    async def maintain() -> None:
        while not stop.is_set() and await bookings.expire_next_hold():
            pass
        await cleanup.delete_old_rows()
        await sleep_or_stop(stop, MAINTENANCE_PAUSE_S)

    async with httpx.AsyncClient() as http, asyncio.TaskGroup() as tasks:
        handler = EventHandler(http, stop)

        async def consume() -> None:
            await kafka.consume(DOMAIN_EVENTS, settings.group_id, handler.handle, stop)

        for number in range(CONSUMERS):
            tasks.create_task(keep_running(f"consumer-{number}", stop, consume))
        tasks.create_task(keep_running("maintenance", stop, maintain))


def main() -> None:
    run(_work, pool_size=5)
