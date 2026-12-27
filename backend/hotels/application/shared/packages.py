"""Service packages: the price list, ordering and the steps of the change (lab 6)."""

import asyncio
from collections import defaultdict
from collections.abc import Sequence
from typing import Any

from ...domain.errors import InvalidRequest
from ...domain.service_package import PackageLine, ServicePackage, order_packages
from ...infrastructure import db
from ...infrastructure.db import Connection
from ...infrastructure.repositories import packages as repository

PORTION = 500
PAUSE_S = 0.05  # between portions the database serves guests


async def order(conn: Connection, hotel_id: str, ids: Sequence[str], nights: int) -> list[PackageLine]:
    if not ids:
        return []
    if not await repository.are_enabled(conn):
        raise InvalidRequest("packages-not-available", "Service packages are not available yet")
    found = [ServicePackage(**row) for row in await repository.get_many(conn, hotel_id, ids)]
    if unknown := set(ids) - {package.id for package in found}:
        raise InvalidRequest("unknown-package", "The hotel has no such package", ", ".join(sorted(unknown)))
    return order_packages(found, nights)


async def list_by_hotel(conn: Connection) -> defaultdict[str, list[dict[str, Any]]]:
    """Empty while the flag is off."""
    by_hotel = defaultdict(list)
    if await repository.are_enabled(conn):
        for row in await repository.list_of_hotels(conn):
            by_hotel[row.pop("hotel_id")].append(row)
    return by_hotel


async def set_enabled(enabled: bool) -> None:
    async with db.transaction() as conn:
        await repository.set_enabled(conn, enabled)


async def backfill() -> int:
    """Short transactions of PORTION rows; may be stopped and started again at any moment."""
    total = 0
    while True:
        async with db.transaction() as conn:
            updated = await repository.backfill_portion(conn, PORTION)
        total += updated
        if updated == 0:
            async with db.connection() as conn:
                if await repository.count_without_packages(conn) == 0:
                    return total
        await asyncio.sleep(PAUSE_S)
