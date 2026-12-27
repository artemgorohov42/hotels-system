"""Hotels, availability and closing a room type for repairs."""

from datetime import date
from typing import Any

from ..domain.errors import InvalidRequest, NotFound
from ..domain.stay import Stay
from ..infrastructure import db
from ..infrastructure.db import Connection
from ..infrastructure.repositories import bookings
from ..infrastructure.repositories import catalog as repository
from . import packages
from .notifications import notify

MAX_RANGE_DAYS = 366


async def require_room_type(conn: Connection, room_type_id: str) -> dict[str, Any]:
    room_type = await repository.get_room_type(conn, room_type_id)
    if room_type is None:
        raise NotFound("room-type-not-found", "Room type not found")
    return room_type


async def list_hotels() -> list[dict[str, Any]]:
    async with db.connection() as conn:
        by_hotel = await packages.list_by_hotel(conn)
        return [{**hotel, "packages": by_hotel[hotel["id"]]} for hotel in await repository.list_hotels(conn)]


async def get_availability(room_type_id: str, first: date, last: date) -> dict[str, Any]:
    _ensure_range(first, last)
    async with db.connection() as conn:
        room_type = await require_room_type(conn, room_type_id)
        nights = await repository.list_nights(conn, room_type_id, first, last)
    return {"room_type_id": room_type_id, "currency": room_type["currency"], "nights": nights}


async def close_room_type(room_type_id: str, first: date, last: date, reason: str) -> dict[str, Any]:
    """Stop selling the nights [first, last). Existing bookings stay; their guests get an alternative."""
    _ensure_range(first, last)
    async with db.transaction() as conn:
        await require_room_type(conn, room_type_id)
        closed_nights = await repository.close_nights(conn, room_type_id, first, last)
        guests = await bookings.list_guests_staying(conn, room_type_id, first, last) if closed_nights else []
        alternatives: dict[Stay, dict[str, Any] | None] = {}  # many guests, few different stays
        for booking in guests:
            stay = Stay(booking["check_in"], booking["nights"])
            if stay not in alternatives:
                alternatives[stay] = await repository.find_alternative(
                    conn, room_type_id, stay.check_in, stay.check_out
                )
            await notify(
                conn,
                booking["user_id"],
                "room_type.closed",
                {"booking_id": str(booking["id"]), "reason": reason, "alternative": alternatives[stay]},
            )
    return {"room_type_id": room_type_id, "closed_nights": closed_nights, "notified_bookings": len(guests)}


def _ensure_range(first: date, last: date) -> None:
    if not 0 < (last - first).days <= MAX_RANGE_DAYS:
        raise InvalidRequest("invalid-range", f"`to` must be 1 to {MAX_RANGE_DAYS} days after `from`")
