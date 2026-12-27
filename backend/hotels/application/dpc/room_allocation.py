"""Room allocator, the resource side: only the registered generation of the role may write."""

from typing import Any
from uuid import UUID

import psycopg

from ...config import settings
from ...domain.booking import BookingStatus
from ...domain.errors import Conflict, DomainError, NotFound, StaleGeneration
from ...domain.stay import Stay
from ...infrastructure import db
from ...infrastructure.db import Connection
from ...infrastructure.repositories import allocation, bookings, catalog, outbox

ROLE = "room-allocator"


async def list_waiting(limit: int) -> list[dict[str, Any]]:
    async with db.connection() as conn:
        return await allocation.list_waiting(conn, limit)


async def register(owner: str, generation: int) -> None:
    async with db.transaction() as conn:
        accepted = await allocation.register_generation(conn, ROLE, generation, owner)
        await allocation.add_history(
            conn, role=ROLE, operation="register", owner=owner, generation=generation,
            accepted=accepted, reason=None if accepted else "generation is not newer",
        )  # fmt: skip
    if not accepted:
        raise StaleGeneration("stale-generation", "A newer generation is already registered")


async def assign(owner: str, generation: int, booking_id: UUID, room_id: str) -> None:
    """The generation check, the assignment and the history are one transaction.

    A refusal is written to the history too, therefore it is raised after the commit.
    """
    refusal: DomainError | None = None
    async with db.transaction() as conn:
        registered = await allocation.lock_role(conn, ROLE)
        try:
            async with conn.transaction():
                await _assign(conn, registered, generation, booking_id, room_id)
        except psycopg.errors.ExclusionViolation:
            refusal = Conflict("room-occupied", "The room is occupied on some nights of the stay")
        except DomainError as exc:
            refusal = exc
        await allocation.add_history(
            conn, role=ROLE, operation="assign", owner=owner, generation=generation, booking_id=booking_id,
            room_id=room_id, accepted=refusal is None, reason=refusal.code if refusal else None,
        )  # fmt: skip
    if refusal:
        raise refusal


async def _assign(
    conn: Connection, registered: dict[str, Any] | None, generation: int, booking_id: UUID, room_id: str
) -> None:
    room = await allocation.get_room(conn, room_id)
    if room is None or not room["in_service"]:
        raise NotFound("room-not-found", "No such room in service")

    fenced = settings.fencing == "on" or not room["sandbox"]
    if fenced and (registered is None or registered["generation"] != generation):
        raise StaleGeneration("stale-generation", "The generation is not the registered one")

    booking = await bookings.get_for_update(conn, booking_id)
    if booking is None or booking["status"] != BookingStatus.CONFIRMED:
        raise Conflict("booking-not-confirmed", "Only a confirmed booking gets a room")
    room_type = await catalog.get_room_type(conn, booking["room_type_id"])
    if room_type["hotel_id"] != room["hotel_id"]:
        raise Conflict("wrong-hotel", "The room belongs to another hotel")

    stay = Stay(booking["check_in"], booking["nights"])
    await allocation.save_assignment(
        conn, {**booking, "check_out": stay.check_out}, room_id, generation, fenced=fenced
    )
    await outbox.add(
        conn,
        topic=outbox.DOMAIN_EVENTS,
        key=str(booking_id),
        type="room.ready",
        entity_id=booking_id,
        entity_version=booking["version"],
        payload={
            "booking_id": str(booking_id),
            "room_id": room_id,
            "room_number": room["number"],
            "room_type_id": room["room_type_id"],
        },
    )


async def list_history(limit: int) -> list[dict[str, Any]]:
    async with db.connection() as conn:
        return await allocation.list_history(conn, limit)


async def check_history() -> dict[str, Any]:
    """The invariant (one guest per room and night) and the absence of accepted stale writes."""
    async with db.connection() as conn:
        double_occupancy = await allocation.find_double_occupancy(conn)
        stale_writes = await allocation.find_stale_writes(conn)
    return {
        "ok": not double_occupancy and not stale_writes,
        "double_occupancy": double_occupancy,
        "stale_writes": stale_writes,
    }
