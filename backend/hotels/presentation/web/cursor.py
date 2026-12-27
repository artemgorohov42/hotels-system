"""Opaque cursor: the (created_at, id) pair of the last row, base64url-encoded."""

import base64
import json
from datetime import datetime
from uuid import UUID

from ..common.problems import Problem

type Position = tuple[datetime, UUID]


def encode(position: Position) -> str:
    created_at, row_id = position
    return base64.urlsafe_b64encode(json.dumps([created_at.isoformat(), str(row_id)]).encode()).decode()


def decode(cursor: str) -> Position:
    try:
        created_at, row_id = json.loads(base64.b64decode(cursor.encode(), altchars=b"-_", validate=True))
        position = datetime.fromisoformat(created_at), UUID(row_id)
        if position[0].tzinfo is None:
            raise ValueError("no time zone")
        return position
    except ValueError, TypeError, AttributeError:
        raise Problem(400, "invalid-cursor", "The cursor is damaged") from None
