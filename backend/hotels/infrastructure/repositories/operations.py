from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from ..db import Connection

_COLUMNS = (
    "id, kind, user_id, booking_id, amount_minor, currency, status, version, result, created_at, updated_at"
)


async def insert_prepayment(conn: Connection, operation_id: UUID, booking: dict[str, Any]) -> dict[str, Any]:
    cursor = await conn.execute(
        f"""
        INSERT INTO operation (id, kind, user_id, booking_id, amount_minor, currency, status)
        VALUES (%s, 'prepayment', %s, %s, %s, %s, 'pending')
        RETURNING {_COLUMNS}
        """,
        (operation_id, booking["user_id"], booking["id"], booking["prepayment_minor"], booking["currency"]),
    )
    return await cursor.fetchone()


async def get_owned(conn: Connection, operation_id: UUID, user_id: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        f"SELECT {_COLUMNS} FROM operation WHERE id = %s AND user_id = %s", (operation_id, user_id)
    )
    return await cursor.fetchone()


async def has_open_prepayment(conn: Connection, booking_id: UUID) -> bool:
    """Open means in progress: a failed one may be repeated, a succeeded one has confirmed the booking."""
    cursor = await conn.execute(
        "SELECT 1 FROM operation WHERE booking_id = %s AND status IN ('pending', 'running')", (booking_id,)
    )
    return await cursor.fetchone() is not None


async def mark_running(conn: Connection, operation_id: UUID) -> None:
    await conn.execute(
        """
        UPDATE operation SET status = 'running', version = version + 1, updated_at = now()
        WHERE id = %s AND status = 'pending'
        """,
        (operation_id,),
    )


async def finish(
    conn: Connection, operation_id: UUID, status: str, result: dict[str, Any]
) -> dict[str, Any] | None:
    """None if the operation already has a final state."""
    cursor = await conn.execute(
        f"""
        UPDATE operation SET status = %s, result = %s, version = version + 1, updated_at = now()
        WHERE id = %s AND status IN ('pending', 'running')
        RETURNING {_COLUMNS}
        """,
        (status, Jsonb(result), operation_id),
    )
    return await cursor.fetchone()
