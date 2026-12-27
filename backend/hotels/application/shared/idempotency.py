"""Idempotency keys: the saved answer is committed together with the change it describes."""

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from ...config import settings
from ...domain.errors import Conflict, InvalidRequest
from ...infrastructure import db
from ...infrastructure.db import Connection
from ...infrastructure.repositories import idempotency as keys


@dataclass(frozen=True)
class Reply:
    status: int
    body: dict[str, Any]
    location: str
    replayed: bool = False


class KeyInProgress(Conflict):
    pass


def fingerprint(request: dict[str, Any]) -> bytes:
    """Does not depend on the order of fields or on spaces in the body."""
    canonical = json.dumps(request, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).digest()


async def run_once(
    user_id: str,
    operation: str,
    key: str,
    request: dict[str, Any],
    action: Callable[[Connection], Awaitable[Reply]],
) -> Reply:
    """Run `action` once per (user, operation, key).

    A refusal rolls everything back, the key included: it had no effect, so it may be retried.
    """
    digest = fingerprint(request)
    async with db.transaction() as conn:
        if not await keys.try_lock(conn, user_id, operation, key):
            raise KeyInProgress("key-in-progress", "A request with this key is still being processed")

        if saved := await keys.get(conn, user_id, operation, key):
            if saved["fingerprint"] != digest:
                raise InvalidRequest("key-reused", "This Idempotency-Key was used with a different body")
            return Reply(saved["response_status"], saved["response_body"], saved["location"], replayed=True)

        expires_at = datetime.now(UTC) + timedelta(hours=settings.idempotency_hours)
        await keys.start(conn, user_id, operation, key, digest, expires_at)
        reply = await action(conn)
        await keys.complete(conn, user_id, operation, key, reply.status, reply.body, reply.location)
        return reply
