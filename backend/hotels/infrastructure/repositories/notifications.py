"""The feed of a user and the marks "handler, event"."""

from datetime import timedelta
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from ..db import Connection


async def mark_processed(conn: Connection, handler: str, event_id: UUID) -> bool:
    """False if this handler has already applied the event."""
    cursor = await conn.execute(
        "INSERT INTO processed_message (handler, event_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (handler, event_id),
    )
    return cursor.rowcount == 1


async def delete_old_marks(conn: Connection, older_than: timedelta, limit: int) -> int:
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


async def append(
    conn: Connection, notification_id: UUID, user_id: str, kind: str, payload: dict[str, Any]
) -> dict[str, Any]:
    cursor = await conn.execute(
        """
        WITH feed AS (
          INSERT INTO notification_feed (user_id, head) VALUES (%(user)s, 1)
          ON CONFLICT (user_id) DO UPDATE SET head = notification_feed.head + 1
          RETURNING head
        )
        INSERT INTO notification (user_id, position, id, kind, payload)
        SELECT %(user)s, head, %(id)s, %(kind)s, %(payload)s FROM feed
        RETURNING id, position, kind, payload, created_at
        """,
        {"user": user_id, "id": notification_id, "kind": kind, "payload": Jsonb(payload)},
    )
    return await cursor.fetchone()


async def list_after(conn: Connection, user_id: str, after: int, limit: int) -> list[dict[str, Any]]:
    cursor = await conn.execute(
        """
        SELECT id, position, kind, payload, created_at FROM notification
        WHERE user_id = %s AND position > %s ORDER BY position LIMIT %s
        """,
        (user_id, after, limit),
    )
    return await cursor.fetchall()


async def get_head(conn: Connection, user_id: str) -> int:
    cursor = await conn.execute("SELECT head FROM notification_feed WHERE user_id = %s", (user_id,))
    row = await cursor.fetchone()
    return row["head"] if row else 0
