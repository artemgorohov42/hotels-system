"""Stay rules shared by the site and the partner channels."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from .errors import Conflict, InvalidRequest

MAX_NIGHTS = 30


@dataclass(frozen=True)
class Stay:
    """Nights [check_in, check_out): the night of departure is not occupied."""

    check_in: date
    nights: int

    def __post_init__(self) -> None:
        if not 1 <= self.nights <= MAX_NIGHTS:
            raise InvalidRequest("invalid-stay", f"A stay lasts from 1 to {MAX_NIGHTS} nights")
        if self.check_in > date.max - timedelta(days=MAX_NIGHTS):
            raise InvalidRequest("invalid-stay", "The check-in date is too far")

    @property
    def check_out(self) -> date:
        return self.check_in + timedelta(days=self.nights)


@dataclass(frozen=True)
class NightOffer:
    night: date
    available: int
    price_minor: int
    closed: bool


@dataclass(frozen=True)
class Quote:
    """The total is the sum of the nights; the prepayment is the price of the first night."""

    total_minor: int
    prepayment_minor: int


def quote_stay(stay: Stay, offers: Sequence[NightOffer]) -> Quote:
    """All nights or none: refuse the stay if a single night cannot be sold."""
    if len(offers) != stay.nights:
        raise Conflict("nights-not-on-sale", "Some nights of the stay are not on sale")

    if closed := [offer.night.isoformat() for offer in offers if offer.closed]:
        raise Conflict("room-type-closed", "The room type is closed on some nights", ", ".join(closed))
    if sold_out := [offer.night.isoformat() for offer in offers if offer.available < 1]:
        raise Conflict("no-rooms", "No rooms left on some nights", ", ".join(sold_out))

    ordered = sorted(offers, key=lambda offer: offer.night)
    return Quote(sum(offer.price_minor for offer in ordered), ordered[0].price_minor)


def ensure_not_past(stay: Stay, hotel_tz: str, now: datetime) -> None:
    """The check-in date is a local date of the hotel, so "today" is taken in its time zone."""
    if stay.check_in < now.astimezone(ZoneInfo(hotel_tz)).date():
        raise InvalidRequest("check-in-in-past", "The check-in date has already passed")
