"""The shared resource: how many rooms of a type are left for a night."""

from ...domain.stay import NightOffer, Stay
from ..db import Connection


async def read(conn: Connection, room_type_id: str, stay: Stay, *, lock: bool) -> list[NightOffer]:
    """With `lock` the rows are locked in date order, so overlapping stays cannot deadlock."""
    cursor = await conn.execute(
        f"""
        SELECT night, available, price_minor, closed FROM room_night
        WHERE room_type_id = %s AND night >= %s AND night < %s
        ORDER BY night {"FOR UPDATE" if lock else ""}
        """,
        (room_type_id, stay.check_in, stay.check_out),
    )
    return [NightOffer(**row) for row in await cursor.fetchall()]


async def change_available(conn: Connection, room_type_id: str, stay: Stay, delta: int) -> None:
    """Call it for locked rows: an UPDATE of a range takes the locks in an arbitrary order.

    The CHECK of the table refuses a negative remainder.
    """
    await conn.execute(
        """
        UPDATE room_night SET available = available + %s
        WHERE room_type_id = %s AND night >= %s AND night < %s
        """,
        (delta, room_type_id, stay.check_in, stay.check_out),
    )


async def overwrite_available(conn: Connection, room_type_id: str, offers: list[NightOffer]) -> None:
    """Unsafe on purpose: writes a value computed from an earlier read (lost update)."""
    for offer in offers:
        await conn.execute(
            "UPDATE room_night SET available = %s WHERE room_type_id = %s AND night = %s",
            (offer.available - 1, room_type_id, offer.night),
        )
