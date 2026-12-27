from datetime import date

from fastapi import APIRouter, Depends, Response

from ...application.dpc import channel_effects, room_nights
from ...application.dpc.channel_queue import QueueIsFull
from ...domain.errors import NotFound
from ...domain.stay import Stay
from ..common.problems import Problem
from .dependencies import ChannelBookingsDep, require_token
from .schemas import ChannelBookingCreate, ChannelBookingOut, EffectOut, RoomNightOut

RETRY_AFTER_S = "1"

router = APIRouter(prefix="/v1", tags=["channel-bookings"], dependencies=[Depends(require_token)])


@router.post("/channel-bookings", status_code=202)
async def submit(
    body: ChannelBookingCreate, service: ChannelBookingsDep, response: Response
) -> ChannelBookingOut:
    try:
        await service.submit(body.request_id, body.room_type_id, Stay(body.check_in, body.nights))
    except QueueIsFull:
        raise Problem(
            429, "queue-is-full", "The queue is full", headers={"Retry-After": RETRY_AFTER_S}
        ) from None
    response.headers["Location"] = f"/v1/channel-bookings/{body.request_id}"
    return ChannelBookingOut(id=body.request_id, state="queued")


@router.get("/channel-bookings/{id}", response_model=ChannelBookingOut)
async def get_state(id: str, service: ChannelBookingsDep) -> dict:
    return await service.get(id)


@router.post("/channel-bookings/{id}/effect", response_model=EffectOut)
async def accept_effect(id: str) -> channel_effects.Decision:
    """Called by Ray tasks: a repeated delivery returns the saved decision."""
    return await channel_effects.accept(id)


@router.get("/room-night/{id}", response_model=RoomNightOut)
async def get_room_night(id: str) -> dict:
    """`id` is `{room_type_id}:{night}`."""
    room_type_id, _, night = id.rpartition(":")
    try:
        return await room_nights.get_state(room_type_id, date.fromisoformat(night))
    except ValueError:
        raise NotFound("room-night-not-found", "Room night not found") from None
