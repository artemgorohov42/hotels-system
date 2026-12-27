"""The allocator (DPC) has assigned a room: tell the guest of the site (Web)."""

from typing import Any
from uuid import UUID

from ...domain.booking import BookingStatus
from ...infrastructure import db
from ...infrastructure.repositories import bookings, processed_messages
from .notifications import notify

HANDLER = "room-ready"


async def handle(event_id: UUID, payload: dict[str, Any]) -> None:
    async with db.transaction() as conn:
        if not await processed_messages.mark_processed(conn, HANDLER, event_id):
            return
        booking = await bookings.get_for_update(conn, UUID(payload["booking_id"]))
        if booking is None or booking["status"] != BookingStatus.CONFIRMED:
            return  # cancelled after the room was assigned
        if booking["user_id"]:
            await notify(conn, booking["user_id"], "room.ready", payload)
