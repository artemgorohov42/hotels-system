from datetime import datetime
from typing import Any

from psycopg.types.json import Json

from ..db import Connection


async def try_lock(conn: Connection, user_id: str, operation: str, key: str) -> bool:
    """False: another transaction is processing the same key right now."""
    cursor = await conn.execute(
        "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0)) AS locked",
        ("\x1f".join((user_id, operation, key)),),
    )
    return (await cursor.fetchone())["locked"]


async def get(conn: Connection, user_id: str, operation: str, key: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        """
        SELECT fingerprint, response_status, response_body, location FROM idempotency_key
        WHERE user_id = %s AND operation = %s AND key = %s AND state = 'completed' AND expires_at > now()
        """,
        (user_id, operation, key),
    )
    return await cursor.fetchone()


async def start(
    conn: Connection, user_id: str, operation: str, key: str, fingerprint: bytes, expires_at: datetime
) -> None:
    """An expired key that has not been cleaned up yet is reused."""
    await conn.execute(
        """
        INSERT INTO idempotency_key (user_id, operation, key, fingerprint, state, expires_at)
        VALUES (%s, %s, %s, %s, 'processing', %s)
        ON CONFLICT (user_id, operation, key) DO UPDATE
        SET fingerprint = excluded.fingerprint, state = 'processing', expires_at = excluded.expires_at
        """,
        (user_id, operation, key, fingerprint, expires_at),
    )


async def complete(
    conn: Connection, user_id: str, operation: str, key: str, status: int, body: dict[str, Any], location: str
) -> None:
    await conn.execute(
        """
        UPDATE idempotency_key
        SET state = 'completed', response_status = %s, response_body = %s, location = %s
        WHERE user_id = %s AND operation = %s AND key = %s
        """,
        (status, Json(body), location, user_id, operation, key),
    )


async def delete_expired(conn: Connection, limit: int) -> int:
    cursor = await conn.execute(
        """
        DELETE FROM idempotency_key WHERE ctid = ANY (ARRAY(
          SELECT ctid FROM idempotency_key WHERE expires_at <= now() LIMIT %s FOR UPDATE SKIP LOCKED
        ))
        """,
        (limit,),
    )
    return cursor.rowcount
