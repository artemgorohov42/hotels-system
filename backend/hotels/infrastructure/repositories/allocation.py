"""The resource protected by fencing: which room a booking gets."""

from typing import Any
from uuid import UUID

from ..db import Connection


async def lock_role(conn: Connection, role: str) -> dict[str, Any] | None:
    """The row lock puts registrations and writes of the role in one order, the order of the history."""
    cursor = await conn.execute(
        "SELECT generation, owner, registered_at FROM role_generation WHERE role = %s FOR UPDATE", (role,)
    )
    return await cursor.fetchone()


async def register_generation(conn: Connection, role: str, generation: int, owner: str) -> bool:
    """False unless the generation is newer than the registered one."""
    cursor = await conn.execute(
        """
        INSERT INTO role_generation (role, generation, owner) VALUES (%s, %s, %s)
        ON CONFLICT (role) DO UPDATE
        SET generation = excluded.generation, owner = excluded.owner, registered_at = now()
        WHERE role_generation.generation < excluded.generation
        """,
        (role, generation, owner),
    )
    return cursor.rowcount == 1


async def list_waiting(conn: Connection, limit: int) -> list[dict[str, Any]]:
    """Confirmed bookings without a room, each with a few free rooms of its hotel.

    A booking whose hotel has no free room is skipped: at the head of the list it would block the rest.

    Rooms of the booked type come first; another type of the hotel is the way out of overbooking.
    """
    cursor = await conn.execute(
        """
        SELECT b.id AS booking_id, b.room_type_id, b.check_in, b.nights, free.rooms AS free_rooms
        FROM booking b
        JOIN room_type t ON t.id = b.room_type_id
        CROSS JOIN LATERAL (
          SELECT coalesce(array_agg(candidate.id), '{}') AS rooms FROM (
            SELECT r.id FROM room r JOIN room_type rt ON rt.id = r.room_type_id
            WHERE rt.hotel_id = t.hotel_id AND rt.sandbox = t.sandbox AND r.in_service
              AND NOT EXISTS (
                SELECT 1 FROM room_assignment a
                WHERE a.room_id = r.id AND a.stay && daterange(b.check_in, b.check_in + b.nights)
              )
            ORDER BY rt.id <> b.room_type_id, r.room_type_id, r.number
            LIMIT 3
          ) candidate
        ) free
        WHERE b.status = 'confirmed' AND b.check_in + b.nights > current_date
          AND NOT EXISTS (SELECT 1 FROM room_assignment a WHERE a.booking_id = b.id)
          AND free.rooms <> '{}'
        ORDER BY b.check_in, b.nights DESC, b.id
        LIMIT %s
        """,
        (limit,),
    )
    return await cursor.fetchall()


async def get_room(conn: Connection, room_id: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        """
        SELECT r.id, r.number, r.in_service, t.id AS room_type_id, t.hotel_id, t.sandbox
        FROM room r JOIN room_type t ON t.id = r.room_type_id WHERE r.id = %s
        """,
        (room_id,),
    )
    return await cursor.fetchone()


async def save_assignment(
    conn: Connection, booking: dict[str, Any], room_id: str, generation: int, *, fenced: bool
) -> None:
    """A repeated assignment moves the guest to the new room."""
    await conn.execute(
        """
        INSERT INTO room_assignment (booking_id, room_id, stay, generation, fenced)
        VALUES (%s, %s, daterange(%s, %s), %s, %s)
        ON CONFLICT (booking_id) DO UPDATE
        SET room_id = excluded.room_id, generation = excluded.generation, fenced = excluded.fenced
        """,
        (
            booking["id"], room_id, booking["check_in"], booking["check_out"], generation, fenced,
        ),
    )  # fmt: skip


async def release_room(conn: Connection, booking_id: UUID) -> None:
    await conn.execute("DELETE FROM room_assignment WHERE booking_id = %s", (booking_id,))


async def add_history(
    conn: Connection,
    *,
    role: str,
    operation: str,
    owner: str,
    generation: int,
    accepted: bool,
    reason: str | None = None,
    booking_id: UUID | None = None,
    room_id: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO allocation_history
            (role, operation, owner, generation, booking_id, room_id, accepted, reason)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (role, operation, owner, generation, booking_id, room_id, accepted, reason),
    )


async def list_history(conn: Connection, limit: int) -> list[dict[str, Any]]:
    cursor = await conn.execute(
        """
        SELECT id, role, operation, owner, generation, booking_id, room_id, accepted, reason, at
        FROM allocation_history ORDER BY id DESC LIMIT %s
        """,
        (limit,),
    )
    return await cursor.fetchall()


async def find_double_occupancy(conn: Connection) -> list[dict[str, Any]]:
    """Two guests in one room on the same night."""
    cursor = await conn.execute(
        """
        SELECT a.room_id, a.booking_id AS first_booking, b.booking_id AS second_booking
        FROM room_assignment a
        JOIN room_assignment b ON b.room_id = a.room_id AND b.booking_id > a.booking_id AND b.stay && a.stay
        """
    )
    return await cursor.fetchall()


async def find_stale_writes(conn: Connection) -> list[dict[str, Any]]:
    """Accepted assignments of a generation older than one registered before them."""
    cursor = await conn.execute(
        """
        SELECT id, owner, generation, registered, booking_id, room_id FROM (
          SELECT h.*, max(generation) FILTER (WHERE operation = 'register' AND accepted)
                        OVER (PARTITION BY role ORDER BY id) AS registered
          FROM allocation_history h
        ) ordered
        WHERE operation = 'assign' AND accepted AND generation IS DISTINCT FROM registered
        ORDER BY id
        """
    )
    return await cursor.fetchall()
