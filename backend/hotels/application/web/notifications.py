"""Personal feed: every notification is stored first, then goes to the gateways through the outbox."""

from typing import Any
from uuid import uuid7

from ...infrastructure import db
from ...infrastructure.db import Connection
from ...infrastructure.repositories import notifications as feed
from ...infrastructure.repositories import outbox


async def notify(conn: Connection, user_id: str, kind: str, payload: dict[str, Any]) -> None:
    """Part of the caller's transaction: no change without its notification and vice versa."""
    row = await feed.append(conn, uuid7(), user_id, kind, payload)
    await outbox.add(
        conn,
        event_id=row["id"],
        topic=outbox.NOTIFICATIONS,
        key=user_id,
        type="notification.created",
        entity_id=user_id,
        entity_version=row["position"],
        payload={
            "user_id": user_id,
            "notification": {
                "id": str(row["id"]),
                "position": row["position"],
                "kind": kind,
                "payload": payload,
                "created_at": row["created_at"].isoformat(),
            },
        },
    )


async def list_after(user_id: str, after: int, limit: int) -> list[dict[str, Any]]:
    async with db.connection() as conn:
        return await feed.list_after(conn, user_id, after, limit)


async def get_head(user_id: str) -> int:
    async with db.connection() as conn:
        return await feed.get_head(conn, user_id)
