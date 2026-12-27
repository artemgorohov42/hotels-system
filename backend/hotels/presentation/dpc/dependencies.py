import hmac
from typing import Annotated

from fastapi import Depends, Request

from ...application.dpc.channel_bookings import ChannelBookings
from ...config import settings
from ..common.security import BearerTokenDep, unauthorized


async def require_token(token: BearerTokenDep) -> None:
    if token is None or not hmac.compare_digest(token.encode(), settings.api_token.encode()):
        raise unauthorized("API token required")


async def get_channel_bookings(request: Request) -> ChannelBookings:
    """`async`, so that it needs no thread: long computations may hold them."""
    return request.app.state.channel_bookings


ChannelBookingsDep = Annotated[ChannelBookings, Depends(get_channel_bookings)]
