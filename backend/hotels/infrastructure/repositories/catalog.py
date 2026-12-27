from datetime import date
from typing import Any

from ...domain.stay import MAX_NIGHTS
from ..db import Connection


async def list_hotels(conn: Connection) -> list[dict[str, Any]]:
    cursor = await conn.execute(
        """
        SELECT h.id, h.name, h.tz, h.currency,
               json_agg(
                   json_build_object('id', t.id, 'name', t.name, 'rooms', t.rooms) ORDER BY t.id
               ) AS room_types
        FROM hotel h JOIN room_type t ON t.hotel_id = h.id
        WHERE NOT t.sandbox
        GROUP BY h.id
        ORDER BY h.id
        """
    )
    return await cursor.fetchall()


async def get_room_type(conn: Connection, room_type_id: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        """
        SELECT t.id, t.name, t.rooms, t.sandbox, t.hotel_id, h.tz, h.currency
        FROM room_type t JOIN hotel h ON h.id = t.hotel_id
        WHERE t.id = %s
        """,
        (room_type_id,),
    )
    return await cursor.fetchone()


async def list_nights(conn: Connection, room_type_id: str, first: date, last: date) -> list[dict[str, Any]]:
    """Nights of [first, last)."""
    cursor = await conn.execute(
        """
        SELECT night, available, price_minor, closed FROM room_night
        WHERE room_type_id = %s AND night >= %s AND night < %s
        ORDER BY night
        """,
        (room_type_id, first, last),
    )
    return await cursor.fetchall()


async def get_night_state(conn: Connection, room_type_id: str, night: date) -> dict[str, Any] | None:
    """The counter of the resource next to the bookings actually stored for the night."""
    cursor = await conn.execute(
        """
        SELECT n.room_type_id, n.night, t.rooms, n.available, n.closed, b.booked
        FROM room_night n
        JOIN room_type t ON t.id = n.room_type_id
        CROSS JOIN LATERAL (
          SELECT count(*) AS booked FROM booking b
          WHERE b.room_type_id = n.room_type_id AND b.status IN ('held', 'confirmed')
            AND b.check_in <= n.night AND b.check_in + b.nights > n.night
            AND b.check_in > n.night - %s  -- the longest stay: the index skips the past
        ) b
        WHERE n.room_type_id = %s AND n.night = %s
        """,
        (MAX_NIGHTS, room_type_id, night),
    )
    return await cursor.fetchone()


async def close_nights(conn: Connection, room_type_id: str, first: date, last: date) -> int:
    """Returns how many nights were open before: a repeated request changes nothing."""
    cursor = await conn.execute(
        """
        WITH open_nights AS (
          SELECT room_type_id, night FROM room_night
          WHERE room_type_id = %s AND night >= %s AND night < %s AND NOT closed
          ORDER BY night FOR UPDATE  -- the same order as in a booking: no deadlock
        )
        UPDATE room_night n SET closed = true
        FROM open_nights o WHERE n.room_type_id = o.room_type_id AND n.night = o.night
        """,
        (room_type_id, first, last),
    )
    return cursor.rowcount


async def find_alternative(
    conn: Connection, room_type_id: str, first: date, last: date
) -> dict[str, Any] | None:
    """Another type of the same hotel that has rooms on all the nights."""
    cursor = await conn.execute(
        """
        SELECT t.id, t.name
        FROM room_type t JOIN room_night n ON n.room_type_id = t.id
        WHERE t.hotel_id = (SELECT hotel_id FROM room_type WHERE id = %(type)s) AND t.id <> %(type)s
          AND n.night >= %(first)s AND n.night < %(last)s AND n.available > 0 AND NOT n.closed
        GROUP BY t.id, t.name
        HAVING count(*) = %(last)s::date - %(first)s::date
        ORDER BY min(n.price_minor)
        LIMIT 1
        """,
        {"type": room_type_id, "first": first, "last": last},
    )
    return await cursor.fetchone()
