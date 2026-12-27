from collections.abc import Sequence
from dataclasses import asdict
from datetime import date, datetime, timedelta
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from ...domain.service_package import PackageLine
from ...domain.stay import MAX_NIGHTS, Quote, Stay
from ..db import Connection

_COLUMNS = """id, source, user_id, room_type_id, check_in, nights, guest_name, total_minor,
              prepayment_minor, currency, status, version, created_at, expires_at,
              coalesce(packages, '[]') AS packages"""  # NULL: written by the version without packages


async def insert(
    conn: Connection,
    *,
    booking_id: UUID,
    source: str,
    user_id: str | None,
    room_type_id: str,
    stay: Stay,
    quote: Quote,
    currency: str,
    status: str,
    expires_at: datetime | None,
    guest_name: str | None = None,
    packages: Sequence[PackageLine] = (),
) -> dict[str, Any]:
    cursor = await conn.execute(
        f"""
        INSERT INTO booking (id, source, user_id, room_type_id, check_in, nights, guest_name,
                             total_minor, prepayment_minor, currency, status, expires_at, packages)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING {_COLUMNS}
        """,
        (
            booking_id, source, user_id, room_type_id, stay.check_in, stay.nights, guest_name,
            quote.total_minor, quote.prepayment_minor, currency, status, expires_at,
            Jsonb([asdict(line) for line in packages]),
        ),
    )  # fmt: skip
    return await cursor.fetchone()


async def get_owned(
    conn: Connection, booking_id: UUID, user_id: str, *, lock: bool = False
) -> dict[str, Any] | None:
    """The owner is a condition of the query: somebody else's booking is simply not found."""
    cursor = await conn.execute(
        f"SELECT {_COLUMNS} FROM booking WHERE id = %s AND user_id = %s {'FOR UPDATE' if lock else ''}",
        (booking_id, user_id),
    )
    return await cursor.fetchone()


async def get_for_update(conn: Connection, booking_id: UUID) -> dict[str, Any] | None:
    cursor = await conn.execute(f"SELECT {_COLUMNS} FROM booking WHERE id = %s FOR UPDATE", (booking_id,))
    return await cursor.fetchone()


async def list_owned(
    conn: Connection, user_id: str, limit: int, after: tuple[datetime, UUID] | None
) -> list[dict[str, Any]]:
    """Newest first; `after` is the (created_at, id) pair of the last row of the previous page."""
    condition, params = ("AND (created_at, id) < (%s, %s)", after) if after else ("", ())
    cursor = await conn.execute(
        f"""
        SELECT {_COLUMNS} FROM booking
        WHERE user_id = %s {condition}
        ORDER BY created_at DESC, id DESC
        LIMIT %s
        """,
        (user_id, *params, limit),
    )
    return await cursor.fetchall()


async def set_status(conn: Connection, booking_id: UUID, status: str) -> dict[str, Any]:
    """Call it for a locked row: the transition has been checked against its current state."""
    cursor = await conn.execute(
        f"UPDATE booking SET status = %s, version = version + 1 WHERE id = %s RETURNING {_COLUMNS}",
        (status, booking_id),
    )
    return await cursor.fetchone()


async def set_guest_name(conn: Connection, booking_id: UUID, guest_name: str) -> dict[str, Any]:
    cursor = await conn.execute(
        f"UPDATE booking SET guest_name = %s, version = version + 1 WHERE id = %s RETURNING {_COLUMNS}",
        (guest_name, booking_id),
    )
    return await cursor.fetchone()


async def lock_due_hold(conn: Connection) -> dict[str, Any] | None:
    """An expired hold without a payment in progress; rows taken by another process are skipped."""
    cursor = await conn.execute(
        f"""
        SELECT {_COLUMNS} FROM booking b
        WHERE status = 'held' AND expires_at <= now()
          AND NOT EXISTS (
            SELECT 1 FROM operation o WHERE o.booking_id = b.id AND o.status IN ('pending', 'running')
          )
        ORDER BY expires_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
        """
    )
    return await cursor.fetchone()


async def list_guests_staying(
    conn: Connection, room_type_id: str, first: date, last: date
) -> list[dict[str, Any]]:
    """Active bookings of site users that overlap [first, last).

    The lower bound of check_in follows from the longest stay and lets the index skip past stays.
    """
    cursor = await conn.execute(
        """
        SELECT id, user_id, check_in, nights FROM booking
        WHERE room_type_id = %s AND status IN ('held', 'confirmed') AND user_id IS NOT NULL
          AND check_in < %s AND check_in + nights > %s AND check_in > %s
        ORDER BY user_id, id
        """,
        (room_type_id, last, first, first - timedelta(days=MAX_NIGHTS)),
    )
    return await cursor.fetchall()
