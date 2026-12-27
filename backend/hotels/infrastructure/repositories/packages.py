"""Price list of service packages and the flag that switches them on."""

from collections.abc import Sequence
from typing import Any

from ..db import Connection

FLAG = "service_packages"


async def are_enabled(conn: Connection) -> bool:
    cursor = await conn.execute("SELECT enabled FROM feature_flag WHERE name = %s", (FLAG,))
    row = await cursor.fetchone()
    return row is not None and row["enabled"]


async def set_enabled(conn: Connection, enabled: bool) -> None:
    await conn.execute("UPDATE feature_flag SET enabled = %s WHERE name = %s", (enabled, FLAG))


async def list_of_hotels(conn: Connection) -> list[dict[str, Any]]:
    cursor = await conn.execute(
        "SELECT hotel_id, id, name, price_minor, per_night FROM service_package ORDER BY hotel_id, id"
    )
    return await cursor.fetchall()


async def get_many(conn: Connection, hotel_id: str, ids: Sequence[str]) -> list[dict[str, Any]]:
    cursor = await conn.execute(
        """
        SELECT id, name, price_minor, per_night FROM service_package
        WHERE hotel_id = %s AND id = ANY(%s) ORDER BY id
        """,
        (hotel_id, list(ids)),
    )
    return await cursor.fetchall()


async def backfill_portion(conn: Connection, limit: int) -> int:
    """Rows locked by guests right now are left for the next portion."""
    cursor = await conn.execute(
        """
        UPDATE booking SET packages = '[]' WHERE id IN (
          SELECT id FROM booking WHERE packages IS NULL ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED
        )
        """,
        (limit,),
    )
    return cursor.rowcount


async def count_without_packages(conn: Connection) -> int:
    cursor = await conn.execute("SELECT count(*) AS rows FROM booking WHERE packages IS NULL")
    return (await cursor.fetchone())["rows"]
