"""Users, sessions and one-time WebSocket tickets."""

from datetime import datetime
from typing import Any
from uuid import UUID

from ..db import Connection


async def get_by_login(conn: Connection, login: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        "SELECT id, name, role, password_hash FROM app_user WHERE login = %s", (login,)
    )
    return await cursor.fetchone()


async def insert_session(
    conn: Connection, session_id: UUID, token_hash: bytes, user_id: str, expires_at: datetime
) -> None:
    await conn.execute(
        "INSERT INTO session (id, token_hash, user_id, expires_at) VALUES (%s, %s, %s, %s)",
        (session_id, token_hash, user_id, expires_at),
    )


async def get_session(conn: Connection, token_hash: bytes) -> dict[str, Any] | None:
    cursor = await conn.execute(
        """
        SELECT s.id AS session_id, u.id AS user_id, u.name, u.role
        FROM session s JOIN app_user u ON u.id = s.user_id
        WHERE s.token_hash = %s AND s.expires_at > now()
        """,
        (token_hash,),
    )
    return await cursor.fetchone()


async def get_session_expiry(conn: Connection, session_id: UUID) -> datetime | None:
    cursor = await conn.execute("SELECT expires_at FROM session WHERE id = %s", (session_id,))
    row = await cursor.fetchone()
    return row["expires_at"] if row else None


async def delete_session(conn: Connection, session_id: UUID) -> bool:
    cursor = await conn.execute("DELETE FROM session WHERE id = %s", (session_id,))
    return cursor.rowcount == 1


async def insert_ticket(conn: Connection, ticket_hash: bytes, session_id: UUID, expires_at: datetime) -> None:
    await conn.execute(
        "INSERT INTO ws_ticket (ticket_hash, session_id, expires_at) VALUES (%s, %s, %s)",
        (ticket_hash, session_id, expires_at),
    )


async def take_ticket(conn: Connection, ticket_hash: bytes) -> dict[str, Any] | None:
    """DELETE … RETURNING makes the ticket single-use even for simultaneous connections."""
    cursor = await conn.execute(
        """
        DELETE FROM ws_ticket t USING session s
        WHERE t.ticket_hash = %s AND s.id = t.session_id
        RETURNING s.id AS session_id, s.user_id, t.expires_at > now() AND s.expires_at > now() AS valid
        """,
        (ticket_hash,),
    )
    row = await cursor.fetchone()
    return row if row and row["valid"] else None


async def delete_expired(conn: Connection, limit: int) -> int:
    """Expired sessions (their tickets go with them) and unused tickets, one portion."""
    sessions = await conn.execute(
        "DELETE FROM session WHERE id IN (SELECT id FROM session WHERE expires_at <= now() LIMIT %s)",
        (limit,),
    )
    tickets = await conn.execute(
        """
        DELETE FROM ws_ticket
        WHERE ticket_hash IN (SELECT ticket_hash FROM ws_ticket WHERE expires_at <= now() LIMIT %s)
        """,
        (limit,),
    )
    return sessions.rowcount + tickets.rowcount
