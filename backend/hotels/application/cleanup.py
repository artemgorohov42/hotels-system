"""Removing expired technical rows in portions."""

from ..infrastructure import db
from ..infrastructure.repositories import idempotency, users

PORTION = 500


async def delete_expired_rows() -> int:
    async with db.transaction() as conn:
        deleted_keys = await idempotency.delete_expired(conn, PORTION)
    async with db.transaction() as conn:
        return deleted_keys + await users.delete_expired(conn, PORTION)
