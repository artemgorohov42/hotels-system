"""Panel of the stream and its batch counterpart."""

from dataclasses import asdict
from datetime import timedelta
from typing import Any

from aiokafka.errors import UnknownTopicOrPartitionError

from ...config import settings
from ...domain.errors import InvalidRequest, NotFound
from ...domain.stay_panel import StayEvent, count_check_ins
from ...infrastructure import db, kafka
from ...infrastructure.repositories import panel as repository


async def get_stream_windows(panel: str) -> list[dict[str, Any]]:
    async with db.connection() as conn:
        return await repository.list_windows(conn, panel)


async def compute_batch_windows(topic: str, watermark_minutes: int | None) -> list[dict[str, Any]]:
    """The same rules over the whole topic, without Spark."""
    delay = timedelta(minutes=settings.watermark_minutes if watermark_minutes is None else watermark_minutes)
    try:
        stored = await kafka.read_topic(topic)
    except UnknownTopicOrPartitionError:
        raise NotFound("topic-not-found", f"No topic {topic!r}") from None
    events = [event for event in map(StayEvent.parse, stored) if event]
    if stored and not events:
        raise InvalidRequest("not-stay-events", f"Topic {topic!r} has no stay events")
    return [asdict(window) for window in count_check_ins(events, delay)]
