"""Extra services of a hotel that a guest adds to a booking."""

from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class ServicePackage:
    id: str
    name: str
    price_minor: int
    per_night: bool


@dataclass(frozen=True)
class PackageLine:
    """The price is copied: a later change of the price list does not touch the booking."""

    id: str
    name: str
    price_minor: int
    quantity: int


def order_packages(packages: Sequence[ServicePackage], nights: int) -> list[PackageLine]:
    """A breakfast is ordered for every night, a transfer once."""
    return [PackageLine(p.id, p.name, p.price_minor, nights if p.per_night else 1) for p in packages]
