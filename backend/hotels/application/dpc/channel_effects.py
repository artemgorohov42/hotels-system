"""Receiver of effects: the only place of the DPC part that changes the shared resource."""

from dataclasses import dataclass
from uuid import UUID

from ...domain.booking import BookingStatus
from ...domain.errors import Conflict, DomainError, NotFound
from ...domain.stay import Stay
from ...infrastructure import db
from ...infrastructure.db import Connection
from ...infrastructure.repositories import channel_requests
from ..shared.sale import create


@dataclass(frozen=True)
class Decision:
    request_id: str
    decision: str
    reason: str | None
    booking_id: UUID | None


async def accept(request_id: str) -> Decision:
    """Protection from a repeat, the change of the resource and the decision in one transaction.

    The key is the request id, the same in every attempt of the task: a repeated delivery waits for
    the lock of the request, gets the saved decision and changes nothing.
    """
    async with db.transaction() as conn:
        request = await channel_requests.get(conn, request_id, lock=True)
        if request is None:
            raise NotFound("request-not-found", "Channel booking not found")
        if request["state"] == "failed":  # the partner may have read it, so a late effect is refused
            raise Conflict("request-failed", "The request has already failed")
        if saved := await channel_requests.get_effect(conn, request_id):
            return Decision(**saved)

        try:
            booking_id, reason = await _confirm(conn, request), None
        except DomainError as refusal:  # raised before any change of the resource
            booking_id, reason = None, refusal.title

        decision = Decision(request_id, "confirmed" if booking_id else "rejected", reason, booking_id)
        await channel_requests.save_effect(conn, request_id, decision.decision, reason, booking_id)
        await channel_requests.finish(conn, request_id, "done" if booking_id else "rejected", reason)
        return decision


async def _confirm(conn: Connection, request: dict) -> UUID:
    booking = await create(
        conn,
        source="channel",
        user_id=None,
        room_type_id=request["room_type_id"],
        stay=Stay(request["check_in"], request["nights"]),
        status=BookingStatus.CONFIRMED,
    )
    return booking["id"]
