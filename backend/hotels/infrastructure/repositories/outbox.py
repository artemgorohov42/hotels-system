"""Transactional outbox: an event is stored by the transaction that changes the state."""

from datetime import timedelta
from typing import Any
from uuid import UUID, uuid7

from psycopg.types.json import Jsonb

from ..db import Connection

DOMAIN_EVENTS = "domain-events"
NOTIFICATIONS = "notifications"


async def add(
    conn: Connection,
    *,
    topic: str,
    key: str,
    type: str,
    entity_id: UUID | str,
    entity_version: int,
    payload: dict[str, Any],
    event_id: UUID | None = None,
    schema_version: int = 1,
) -> None:
    await conn.execute(
        """
        INSERT INTO outbox
            (event_id, topic, message_key, type, entity_id, entity_version, schema_version, payload)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            event_id or uuid7(),
            topic,
            key,
            type,
            str(entity_id),
            entity_version,
            schema_version,
            Jsonb(payload),
        ),
    )


async def lock_unpublished(conn: Connection, limit: int) -> list[dict[str, Any]]:
    cursor = await conn.execute(
        """
        SELECT seq, event_id, topic, message_key, type, entity_id, entity_version, schema_version,
               payload, occurred_at
        FROM outbox WHERE published_at IS NULL
        ORDER BY seq LIMIT %s
        FOR UPDATE SKIP LOCKED
        """,
        (limit,),
    )
    return await cursor.fetchall()


async def mark_published(conn: Connection, seqs: list[int]) -> None:
    await conn.execute("UPDATE outbox SET published_at = now() WHERE seq = ANY(%s)", (seqs,))


async def delete_published(conn: Connection, older_than: timedelta, limit: int) -> int:
    """Looks only at the `limit` oldest rows, so it costs the same when there is nothing to delete.

    With IN instead of the array the planner reads the whole table.
    """
    cursor = await conn.execute(
        """
        DELETE FROM outbox
        WHERE seq = ANY (ARRAY(SELECT seq FROM outbox ORDER BY seq LIMIT %s)) AND published_at < now() - %s
        """,
        (limit, older_than),
    )
    return cursor.rowcount
