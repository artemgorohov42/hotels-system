import hmac
from typing import Annotated

from fastapi import Depends, Header, Request

from ...application.channel_bookings import ChannelBookings
from ...config import settings
from ..common.problems import Problem


async def require_token(authorization: Annotated[str | None, Header()] = None) -> None:
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not hmac.compare_digest(token.encode(), settings.api_token.encode()):
        raise Problem(401, "unauthorized", "API token required", headers={"WWW-Authenticate": "Bearer"})


def get_channel_bookings(request: Request) -> ChannelBookings:
    return request.app.state.channel_bookings


ChannelBookingsDep = Annotated[ChannelBookings, Depends(get_channel_bookings)]
