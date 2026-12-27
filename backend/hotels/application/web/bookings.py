"""Bookings of the site: hold, list, rename the guest, cancel, expire."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from uuid import UUID

from ...config import settings
from ...domain.booking import BookingStatus, ensure_transition
from ...domain.errors import Conflict, NotFound
from ...domain.stay import Stay
from ...infrastructure import db
from ...infrastructure.db import Connection
from ...infrastructure.repositories import allocation, operations
from ...infrastructure.repositories import bookings as repository
from ..shared.reservation import return_nights
from ..shared.sale import Booking, add_booking_event, create
from .notifications import notify


async def get_own(conn: Connection, user_id: str, booking_id: UUID, *, lock: bool = False) -> Booking:
    """Somebody else's booking is not found, exactly like a booking that does not exist."""
    booking = await repository.get_owned(conn, booking_id, user_id, lock=lock)
    if booking is None:
        raise NotFound("booking-not-found", "Booking not found")
    return booking


async def hold(
    conn: Connection,
    user_id: str,
    room_type_id: str,
    stay: Stay,
    guest_name: str | None,
    package_ids: Sequence[str] = (),
) -> Booking:
    """The main operation of the site: the room waits for a prepayment."""
    return await create(
        conn,
        source="web",
        user_id=user_id,
        room_type_id=room_type_id,
        stay=stay,
        status=BookingStatus.HELD,
        expires_at=datetime.now(UTC) + timedelta(minutes=settings.hold_minutes),
        guest_name=guest_name,
        package_ids=package_ids,
    )


async def get(user_id: str, booking_id: UUID) -> Booking:
    async with db.connection() as conn:
        return await get_own(conn, user_id, booking_id)


async def list_page(
    user_id: str, limit: int, after: tuple[datetime, UUID] | None
) -> tuple[list[Booking], tuple[datetime, UUID] | None]:
    """A page and the position of the next one. One extra row shows whether there is a next page."""
    async with db.connection() as conn:
        rows = await repository.list_owned(conn, user_id, limit + 1, after)
    page = rows[:limit]
    return page, (page[-1]["created_at"], page[-1]["id"]) if len(rows) > limit else None


async def rename_guest(user_id: str, booking_id: UUID, guest_name: str) -> Booking:
    async with db.transaction() as conn:
        booking = await get_own(conn, user_id, booking_id, lock=True)
        if booking["status"] not in (BookingStatus.HELD, BookingStatus.CONFIRMED):
            raise Conflict("booking-closed", f"The booking is {booking['status']}")
        return await repository.set_guest_name(conn, booking_id, guest_name)


async def cancel(user_id: str, booking_id: UUID) -> Booking:
    """A repeated cancellation returns the same state and does not return the nights again."""
    async with db.transaction() as conn:
        booking = await get_own(conn, user_id, booking_id, lock=True)
        if booking["status"] == BookingStatus.CANCELLED:
            return booking
        if await operations.has_open_prepayment(conn, booking_id):
            raise Conflict("prepayment-in-progress", "Wait for the result of the prepayment")

        ensure_transition(booking["status"], BookingStatus.CANCELLED)
        booking = await _close(conn, booking, BookingStatus.CANCELLED)
        await add_booking_event(conn, "booking.cancelled", booking)
        return booking


async def expire_next_hold() -> bool:
    """Expire one overdue hold. One booking per transaction keeps the locks short."""
    async with db.transaction() as conn:
        due = await repository.lock_due_hold(conn)
        # The prepayment may have been committed after the snapshot of the search but before the lock.
        if due is None or await operations.has_open_prepayment(conn, due["id"]):
            return False

        booking = await _close(conn, due, BookingStatus.EXPIRED)
        await add_booking_event(conn, "booking.expired", booking)
        await notify(conn, booking["user_id"], "booking.expired", {"booking_id": str(booking["id"])})
        return True


async def _close(conn: Connection, booking: Booking, status: BookingStatus) -> Booking:
    closed = await repository.set_status(conn, booking["id"], status)
    await return_nights(conn, booking["room_type_id"], Stay(booking["check_in"], booking["nights"]))
    await allocation.release_room(conn, booking["id"])
    return closed
