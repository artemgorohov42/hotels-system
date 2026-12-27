"""The sale of a stay: the same rules for the site and the partner channels."""

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import uuid7

from ...domain.booking import BookingStatus
from ...domain.errors import NotFound
from ...domain.stay import Stay, ensure_not_past
from ...infrastructure.db import Connection
from ...infrastructure.repositories import bookings, catalog, outbox
from . import packages
from .reservation import take_nights

type Booking = dict[str, Any]


async def require_room_type(conn: Connection, room_type_id: str) -> dict[str, Any]:
    room_type = await catalog.get_room_type(conn, room_type_id)
    if room_type is None:
        raise NotFound("room-type-not-found", "Room type not found")
    return room_type


async def create(
    conn: Connection,
    *,
    source: str,
    user_id: str | None,
    room_type_id: str,
    stay: Stay,
    status: BookingStatus,
    expires_at: datetime | None = None,
    guest_name: str | None = None,
    package_ids: Sequence[str] = (),
) -> Booking:
    """All nights, the booking and its event are written in the caller's transaction."""
    room_type = await require_room_type(conn, room_type_id)
    ensure_not_past(stay, room_type["tz"], datetime.now(UTC))

    ordered = await packages.order(conn, room_type["hotel_id"], package_ids, stay.nights)
    quote = await take_nights(conn, room_type_id, stay, sandbox=room_type["sandbox"])
    booking = await bookings.insert(
        conn,
        booking_id=uuid7(),
        source=source,
        user_id=user_id,
        room_type_id=room_type_id,
        stay=stay,
        quote=quote,
        currency=room_type["currency"],
        status=status,
        expires_at=expires_at,
        guest_name=guest_name,
        packages=ordered,
    )
    await add_booking_event(conn, "booking.created", booking)
    return booking


async def add_booking_event(conn: Connection, type: str, booking: Booking) -> None:
    await outbox.add(
        conn,
        topic=outbox.DOMAIN_EVENTS,
        key=str(booking["id"]),
        type=type,
        entity_id=booking["id"],
        entity_version=booking["version"],
        payload={
            "booking_id": str(booking["id"]),
            "source": booking["source"],
            "room_type_id": booking["room_type_id"],
            "check_in": booking["check_in"].isoformat(),
            "nights": booking["nights"],
            "status": booking["status"],
        },
    )
