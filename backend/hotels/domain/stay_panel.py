"""Batch version of the stream panel: check-ins per hotel in one-hour windows of event time."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Self

WINDOW = timedelta(hours=1)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class StayEvent:
    event_id: str
    hotel_id: str
    kind: str
    event_time: datetime

    @classmethod
    def parse(cls, message: Any) -> Self | None:
        """None if a required field is missing or broken: the stream drops the same events."""
        try:
            required = message["event_id"], message["hotel_id"]
            moment = datetime.fromisoformat(message["event_time"])
        except KeyError, TypeError, ValueError:
            return None
        if None in required:
            return None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=UTC)
        return cls(*map(str, required), str(message.get("kind")), moment)


@dataclass(frozen=True)
class PanelWindow:
    hotel_id: str
    window_start: datetime
    window_end: datetime
    check_ins: int


def window_start(moment: datetime) -> datetime:
    """Windows are [start, end) and counted from the Unix epoch in UTC."""
    return moment - (moment - _EPOCH) % WINDOW


def count_check_ins(events: Iterable[StayEvent], watermark_delay: timedelta) -> list[PanelWindow]:
    """Every event counts once. Only windows that the watermark has closed are returned."""
    unique = {event.event_id: event for event in events}.values()
    if not unique:
        return []

    watermark = max(event.event_time for event in unique) - watermark_delay
    counts = Counter(
        (event.hotel_id, window_start(event.event_time)) for event in unique if event.kind == "check_in"
    )
    return [
        PanelWindow(hotel_id, start, start + WINDOW, count)
        for (hotel_id, start), count in sorted(counts.items())
        if start + WINDOW <= watermark
    ]
