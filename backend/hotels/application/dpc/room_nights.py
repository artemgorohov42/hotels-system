"""State of the shared resource with a check of its invariant."""

from datetime import date
from typing import Any

from ...domain.errors import NotFound
from ...infrastructure import db
from ...infrastructure.repositories import catalog


async def get_state(room_type_id: str, night: date) -> dict[str, Any]:
    async with db.connection() as conn:
        state = await catalog.get_night_state(conn, room_type_id, night)
    if state is None:
        raise NotFound("room-night-not-found", "Room night not found")
    booked, rooms = state["booked"], state["rooms"]
    return {
        "id": f"{room_type_id}:{night}",
        **state,
        "invariant_ok": booked <= rooms and booked + state["available"] == rooms,
    }
