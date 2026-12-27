"""Marks "handler, event": a repeated event changes nothing."""

from datetime import timedelta
from uuid import UUID

from ..db import Connection


async def mark_processed(conn: Connection, handler: str, event_id: UUID) -> bool:
    """False if this handler has already applied the event."""
    cursor = await conn.execute(
        "INSERT INTO processed_message (handler, event_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (handler, event_id),
    )
    return cursor.rowcount == 1


async def delete_old(conn: Connection, older_than: timedelta, limit: int) -> int:
    cursor = await conn.execute(
        """
        DELETE FROM processed_message WHERE (handler, event_id) IN (
          SELECT handler, event_id FROM processed_message
          WHERE processed_at < now() - %s ORDER BY processed_at LIMIT %s
        )
        """,
        (older_than, limit),
    )
    return cursor.rowcount
