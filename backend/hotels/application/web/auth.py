"""Login with an opaque token. The session lives in the database, so any instance can check it."""

import asyncio
import hashlib
import hmac
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

from ...config import settings
from ...infrastructure import db
from ...infrastructure.repositories import outbox, users

# Verified when the login is unknown: the response time must not reveal which logins exist.
_DUMMY_HASH = "scrypt$16384$8$1$00$" + "00" * 64


@dataclass(frozen=True)
class CurrentUser:
    id: str
    name: str
    role: str
    session_id: UUID

    @property
    def is_staff(self) -> bool:
        return self.role == "staff"


def hash_token(token: str) -> bytes:
    return hashlib.sha256(token.encode()).digest()


def verify_password(password: str, stored: str) -> bool:
    _, n, r, p, salt, expected = stored.split("$")
    actual = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt), n=int(n), r=int(r), p=int(p))
    return hmac.compare_digest(actual, bytes.fromhex(expected))


async def login(login_name: str, password: str) -> tuple[str, datetime] | None:
    async with db.connection() as conn:
        user = await users.get_by_login(conn, login_name)

    stored = user["password_hash"] if user else _DUMMY_HASH
    if not await asyncio.to_thread(verify_password, password, stored) or user is None:
        return None

    token = secrets.token_urlsafe(32)
    expires_at = datetime.now(UTC) + timedelta(hours=settings.session_hours)
    async with db.transaction() as conn:
        await users.insert_session(conn, uuid7(), hash_token(token), user["id"], expires_at)
    return token, expires_at


async def authenticate(token: str) -> CurrentUser | None:
    async with db.connection() as conn:
        row = await users.get_session(conn, hash_token(token))
    return CurrentUser(row["user_id"], row["name"], row["role"], row["session_id"]) if row else None


async def logout(user: CurrentUser) -> None:
    """Delete the session and tell the gateways to close its connections."""
    async with db.transaction() as conn:
        if await users.delete_session(conn, user.session_id):
            await outbox.add(
                conn,
                topic=outbox.NOTIFICATIONS,
                key=user.id,
                type="session.closed",
                entity_id=user.session_id,
                entity_version=1,
                payload={"user_id": user.id, "session_id": str(user.session_id)},
            )


async def create_ws_ticket(user: CurrentUser) -> tuple[str, datetime]:
    ticket = secrets.token_urlsafe(32)
    expires_at = datetime.now(UTC) + timedelta(seconds=settings.ws_ticket_seconds)
    async with db.transaction() as conn:
        await users.insert_ticket(conn, hash_token(ticket), user.session_id, expires_at)
    return ticket, expires_at


async def redeem_ws_ticket(ticket: str) -> tuple[str, UUID] | None:
    """The (user, session) pair of a valid ticket; the ticket cannot be used again."""
    async with db.transaction() as conn:
        row = await users.take_ticket(conn, hash_token(ticket))
    return (row["user_id"], row["session_id"]) if row else None


async def get_session_seconds_left(session_id: UUID) -> float:
    """0 if the session is closed or has expired."""
    async with db.connection() as conn:
        expires_at = await users.get_session_expiry(conn, session_id)
    return max(0.0, (expires_at - datetime.now(UTC)).total_seconds()) if expires_at else 0.0
