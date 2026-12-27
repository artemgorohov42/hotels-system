"""Removing technical rows that are no longer needed, in portions."""

from datetime import timedelta

from ...infrastructure import db
from ...infrastructure.repositories import idempotency, outbox, processed_messages, users

PORTION = 500

KEEP_PUBLISHED = timedelta(days=1)  # only for looking into problems
# A mark must outlive its message, or a repeat would be applied again. Kafka keeps a message up to
# 14 days: 7 days of retention after the segment is closed, which takes up to 7 days more.
KEEP_MARKS = timedelta(days=30)


async def delete_old_rows() -> int:
    """One portion of each kind, every kind in its own short transaction."""
    deleted = 0
    async with db.transaction() as conn:
        deleted += await idempotency.delete_expired(conn, PORTION)
    async with db.transaction() as conn:
        deleted += await users.delete_expired(conn, PORTION)
    async with db.transaction() as conn:
        deleted += await outbox.delete_published(conn, KEEP_PUBLISHED, PORTION)
    async with db.transaction() as conn:
        deleted += await processed_messages.delete_old(conn, KEEP_MARKS, PORTION)
    return deleted
