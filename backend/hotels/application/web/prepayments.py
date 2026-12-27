"""Prepayment of the first night: a long operation finished by the event handler."""

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, ClassVar, Self
from uuid import UUID, uuid7

from ...domain.booking import BookingStatus, ensure_payable, ensure_transition
from ...domain.errors import Conflict, NotFound
from ...infrastructure import db
from ...infrastructure.db import Connection
from ...infrastructure.payment_gateway import ChargeResult
from ...infrastructure.repositories import bookings, operations, outbox, processed_messages
from ..shared.sale import add_booking_event
from .bookings import get_own
from .notifications import notify

HANDLER = "prepayment"


@dataclass(frozen=True)
class PrepaymentRequest:
    """Event `prepayment.requested`. Version 2 added the packages; events of version 1 may still wait
    in the broker or in the outbox after an update, so both are read."""

    SCHEMA_VERSION: ClassVar[int] = 2

    operation_id: UUID
    amount_minor: int
    currency: str
    packages: tuple[str, ...] = ()

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> Self:
        return cls(
            UUID(payload["operation_id"]),
            payload["amount_minor"],
            payload["currency"],
            tuple(payload.get("packages", ())),
        )

    @property
    def description(self) -> str:
        """Shown to the guest by the bank."""
        return ", ".join(["Передоплата бронювання", *self.packages])


async def start(conn: Connection, user_id: str, booking_id: UUID) -> dict[str, Any]:
    """Accept the operation; the gateway is called later, outside of any transaction."""
    booking = await get_own(conn, user_id, booking_id, lock=True)
    if await operations.has_open_prepayment(conn, booking_id):
        raise Conflict("prepayment-in-progress", "The prepayment of this booking is already in progress")
    ensure_payable(booking["status"], booking["expires_at"], datetime.now(UTC))

    operation = await operations.insert_prepayment(conn, uuid7(), booking)
    await outbox.add(
        conn,
        topic=outbox.DOMAIN_EVENTS,
        key=str(booking_id),
        type="prepayment.requested",
        entity_id=booking_id,
        entity_version=booking["version"],
        payload={
            "operation_id": str(operation["id"]),
            "booking_id": str(booking_id),
            "amount_minor": operation["amount_minor"],
            "currency": operation["currency"],
            "packages": [line["name"] for line in booking["packages"]],
        },
        schema_version=PrepaymentRequest.SCHEMA_VERSION,
    )
    return operation


async def get_operation(user_id: str, operation_id: UUID) -> dict[str, Any]:
    async with db.connection() as conn:
        operation = await operations.get_owned(conn, operation_id, user_id)
    if operation is None:
        raise NotFound("operation-not-found", "Operation not found")
    return operation


async def mark_running(operation_id: UUID) -> None:
    async with db.transaction() as conn:
        await operations.mark_running(conn, operation_id)


async def apply_result(event_id: UUID, operation_id: UUID, charge: ChargeResult) -> bool:
    """The final state, the booking, the mark "handler, event" and the notification: one transaction."""
    async with db.transaction() as conn:
        if not await processed_messages.mark_processed(conn, HANDLER, event_id):
            return False

        result = {"effect_id": charge.effect_id} if charge.accepted else {"reason": charge.reason}
        operation = await operations.finish(
            conn, operation_id, "succeeded" if charge.accepted else "failed", result
        )
        if operation is None:
            return False

        booking_id, user_id = operation["booking_id"], operation["user_id"]
        if not charge.accepted:
            await notify(
                conn, user_id, "prepayment.failed", {"booking_id": str(booking_id), "reason": charge.reason}
            )
            return True

        # Neither cancellation nor expiry touches a booking with an open prepayment, so it is still held.
        booking = await bookings.get_for_update(conn, booking_id)
        ensure_transition(booking["status"], BookingStatus.CONFIRMED)
        booking = await bookings.set_status(conn, booking_id, BookingStatus.CONFIRMED)
        await add_booking_event(conn, "prepayment.succeeded", booking)
        await notify(conn, user_id, "booking.confirmed", {"booking_id": str(booking_id)})
        return True
