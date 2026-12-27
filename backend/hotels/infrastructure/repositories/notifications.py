"""The feed of a user."""

from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from ..db import Connection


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
