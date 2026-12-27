"""Thin helpers over aiokafka."""

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError, UnknownTopicOrPartitionError
from aiokafka.structs import ConsumerRecord

from ..config import settings
from .errors import DependencyUnavailable

READ_TOPIC_TIMEOUT_S = 60

type Handler = Callable[[ConsumerRecord], Awaitable[None]]


@asynccontextmanager
async def producer() -> AsyncIterator[AIOKafkaProducer]:
    """acks=all: a send is complete only after the broker has stored the message."""
    client = AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap, acks="all", enable_idempotence=True)
    await client.start()
    try:
        yield client
    finally:
        await client.stop()


async def consume(topic: str, group_id: str, handle: Handler, stop: asyncio.Event, batch: int = 1) -> None:
    """Handle messages one by one until `stop`.

    The offset is committed only after `handle` returned: if it raises or the process dies, the
    messages after the last commit come again. A larger `batch` commits less often and repeats more.
    `stop` is checked between batches, so a started one is finished.
    """
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        while not stop.is_set():
            for partition, records in (await consumer.getmany(timeout_ms=500, max_records=batch)).items():
                for record in records:
                    await handle(record)
                await consumer.commit({partition: records[-1].offset + 1})
    finally:
        await consumer.stop()


async def read_topic(topic: str) -> list[Any]:
    """Everything stored in the topic at the moment of the call; None for a message that is not JSON."""
    try:
        async with asyncio.timeout(READ_TOPIC_TIMEOUT_S):  # without the broker a started read never ends
            return await _read_topic(topic)
    except UnknownTopicOrPartitionError:
        raise
    except (KafkaError, TimeoutError) as exc:
        raise DependencyUnavailable("Kafka") from exc


async def _read_topic(topic: str) -> list[Any]:
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=settings.kafka_bootstrap, enable_auto_commit=False, request_timeout_ms=5000
    )
    try:
        await consumer.start()
        partitions = list(consumer.assignment())  # without a group: all partitions of the topic
        ends = await consumer.end_offsets(partitions)
        await consumer.seek_to_beginning(*partitions)

        events: list[Any] = []
        for partition in partitions:
            while await consumer.position(partition) < ends[partition]:
                batch = await consumer.getmany(partition, timeout_ms=1000)
                events.extend(_decode(record.value) for record in batch.get(partition, ()))
        return events
    finally:
        await consumer.stop()


def _decode(value: bytes | None) -> Any:
    try:
        return json.loads(value or b"null")
    except ValueError:
        return None
