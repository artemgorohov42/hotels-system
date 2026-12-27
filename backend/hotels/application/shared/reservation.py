"""Taking and returning nights: the single rule for the site and the partner channels."""

import asyncio

from ...config import settings
from ...domain.stay import Quote, Stay, quote_stay
from ...infrastructure.db import Connection
from ...infrastructure.repositories import room_nights

_RACE_WINDOW_S = 0.05


async def take_nights(conn: Connection, room_type_id: str, stay: Stay, *, sandbox: bool) -> Quote:
    """Occupy every night of the stay or raise Conflict without changing anything.

    The rows stay locked until the caller commits, so the check and the change are one step for
    all instances of both services.
    """
    if sandbox and settings.resource_protection == "off":
        return await _take_nights_unprotected(conn, room_type_id, stay)

    quote = quote_stay(stay, await room_nights.read(conn, room_type_id, stay, lock=True))
    await room_nights.change_available(conn, room_type_id, stay, -1)
    return quote


async def return_nights(conn: Connection, room_type_id: str, stay: Stay) -> None:
    await room_nights.read(conn, room_type_id, stay, lock=True)
    await room_nights.change_available(conn, room_type_id, stay, +1)


async def _take_nights_unprotected(conn: Connection, room_type_id: str, stay: Stay) -> Quote:
    """Experiment О1.4 / О2.1: check and write are separate, simultaneous bookings overwrite each other."""
    offers = await room_nights.read(conn, room_type_id, stay, lock=False)
    quote = quote_stay(stay, offers)
    await asyncio.sleep(_RACE_WINDOW_S)
    await room_nights.overwrite_available(conn, room_type_id, offers)
    return quote
