from typing import Any
from uuid import UUID

from ...domain.stay import Stay
from ..db import Connection


async def insert(conn: Connection, request_id: str, room_type_id: str, stay: Stay) -> bool:
    """False if a request with this id has already been accepted."""
    cursor = await conn.execute(
        """
        INSERT INTO channel_request (id, room_type_id, check_in, nights, state)
        VALUES (%s, %s, %s, %s, 'queued') ON CONFLICT (id) DO NOTHING
        """,
        (request_id, room_type_id, stay.check_in, stay.nights),
    )
    return cursor.rowcount == 1


async def get(conn: Connection, request_id: str, *, lock: bool = False) -> dict[str, Any] | None:
    cursor = await conn.execute(
        f"""
        SELECT r.id, r.room_type_id, r.check_in, r.nights, r.state, r.reason, r.arrived_at, r.finished_at,
               e.booking_id
        FROM channel_request r LEFT JOIN booking_effect e ON e.request_id = r.id
        WHERE r.id = %s {"FOR UPDATE OF r" if lock else ""}
        """,
        (request_id,),
    )
    return await cursor.fetchone()


async def mark_processing(conn: Connection, request_id: str) -> None:
    await conn.execute(
        "UPDATE channel_request SET state = 'processing' WHERE id = %s AND state = 'queued'", (request_id,)
    )


async def finish(conn: Connection, request_id: str, state: str, reason: str | None) -> None:
    await conn.execute(
        "UPDATE channel_request SET state = %s, reason = %s, finished_at = now() WHERE id = %s",
        (state, reason, request_id),
    )


async def fail_unfinished(conn: Connection) -> int:
    """The queue lives in memory: requests left by a crashed process will never be taken from it."""
    cursor = await conn.execute(
        """
        UPDATE channel_request SET state = 'failed', reason = 'interrupted by a restart', finished_at = now()
        WHERE state IN ('queued', 'processing')
        """
    )
    return cursor.rowcount


async def save_effect(
    conn: Connection, request_id: str, decision: str, reason: str | None, booking_id: UUID | None
) -> None:
    """The primary key refuses a second effect of the same request."""
    await conn.execute(
        "INSERT INTO booking_effect (request_id, decision, reason, booking_id) VALUES (%s, %s, %s, %s)",
        (request_id, decision, reason, booking_id),
    )


async def get_effect(conn: Connection, request_id: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        "SELECT request_id, decision, reason, booking_id FROM booking_effect WHERE request_id = %s",
        (request_id,),
    )
    return await cursor.fetchone()
