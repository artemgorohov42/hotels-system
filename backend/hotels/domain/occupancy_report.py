"""Occupancy and average price by hotel and month, the reference for the Spark report."""

from calendar import monthrange
from collections.abc import Iterable, Mapping
from datetime import date, timedelta
from typing import Any, NamedTuple


class Booking(NamedTuple):
    hotel_id: str
    check_in: date
    nights: int
    price_minor: int  # price of one night


def compute_report(bookings: Iterable[Booking], rooms: Mapping[str, int]) -> list[dict[str, Any]]:
    """A stay across the end of a month gives its nights to both months.

    Averages are computed from total sums and counts, never from partial averages.
    """
    totals: dict[tuple[str, int, int], list[int]] = {}
    for booking in bookings:
        for offset in range(booking.nights):
            night = booking.check_in + timedelta(days=offset)
            total = totals.setdefault((booking.hotel_id, night.year, night.month), [0, 0])
            total[0] += 1
            total[1] += booking.price_minor

    return [
        {
            "hotel_id": hotel_id,
            "month": f"{year}-{month:02d}",
            "room_nights": count,
            "revenue_minor": revenue,
            "avg_price_minor": revenue / count,
            "occupancy": count / (rooms[hotel_id] * monthrange(year, month)[1]),
        }
        for (hotel_id, year, month), (count, revenue) in sorted(totals.items())
        if hotel_id in rooms
    ]
