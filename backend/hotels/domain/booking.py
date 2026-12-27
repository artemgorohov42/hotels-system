"""States of a booking: held → confirmed | expired | cancelled; confirmed → cancelled."""

from datetime import datetime
from enum import StrEnum

from .errors import Conflict


class BookingStatus(StrEnum):
    HELD = "held"
    CONFIRMED = "confirmed"
    EXPIRED = "expired"
    CANCELLED = "cancelled"


_TRANSITIONS = {
    BookingStatus.HELD: {BookingStatus.CONFIRMED, BookingStatus.EXPIRED, BookingStatus.CANCELLED},
    BookingStatus.CONFIRMED: {BookingStatus.CANCELLED},
}


def ensure_transition(current: str, target: BookingStatus) -> None:
    if target not in _TRANSITIONS.get(BookingStatus(current), set()):
        raise Conflict("invalid-transition", f"A booking cannot go from {current} to {target}")


def ensure_payable(status: str, expires_at: datetime | None, now: datetime) -> None:
    """A hold can be paid only before `expires_at`."""
    if status != BookingStatus.HELD:
        raise Conflict("booking-not-held", f"Only a held booking can be prepaid, this one is {status}")
    if expires_at is None or now >= expires_at:
        raise Conflict("hold-expired", "The hold has expired")
