"""Outbox publisher: unpublished events go to Kafka in the order of their creation."""

import asyncio
import json

from aiokafka import AIOKafkaProducer

from ..infrastructure import db, kafka
from ..infrastructure.faults import fault
from ..infrastructure.repositories import outbox
from ._background import keep_running, run, sleep_or_stop

BATCH = 50
IDLE_PAUSE_S = 0.2


async def publish_batch(producer: AIOKafkaProducer) -> int:
    """Events are marked after the broker has confirmed them.

    A crash in between publishes them again with the same `id`; consumers skip the repeats.
    """
    async with db.transaction() as conn:
        rows = await outbox.lock_unpublished(conn, BATCH)
        if not rows:
            return 0

        fault("publisher_before_send")
        confirmations = [
            await producer.send(row["topic"], key=row["message_key"].encode(), value=_encode(row))
            for row in rows
        ]
        await asyncio.gather(*confirmations)
        await outbox.mark_published(conn, [row["seq"] for row in rows])
        return len(rows)


def _encode(row: dict) -> bytes:
    event = {
        "id": str(row["event_id"]),
        "type": row["type"],
        "schema_version": row["schema_version"],
        "entity_id": row["entity_id"],
        "entity_version": row["entity_version"],
        "occurred_at": row["occurred_at"].isoformat(),
        "payload": row["payload"],
    }
    return json.dumps(event, ensure_ascii=False).encode()


async def _publish(stop: asyncio.Event) -> None:
    async def publish_until_stop() -> None:
        async with kafka.producer() as producer:
            while not stop.is_set():
                if not await publish_batch(producer):
                    await sleep_or_stop(stop, IDLE_PAUSE_S)

    await keep_running("publish", stop, publish_until_stop)


def main() -> None:
    run(_publish, pool_size=1)
