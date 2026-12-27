from datetime import date
from typing import Annotated

from fastapi import APIRouter, Depends, Query

from ...application.web import catalog
from .dependencies import StaffDep, get_current_user
from .schemas import AvailabilityOut, CloseIn, CloseOut, HotelsOut

router = APIRouter(prefix="/v1", tags=["catalog"], dependencies=[Depends(get_current_user)])


@router.get("/hotels", response_model=HotelsOut)
async def list_hotels() -> dict:
    return {"items": await catalog.list_hotels()}


@router.get("/room-types/{id}/availability", response_model=AvailabilityOut)
async def get_availability(
    id: str, first: Annotated[date, Query(alias="from")], last: Annotated[date, Query(alias="to")]
) -> dict:
    return await catalog.get_availability(id, first, last)


@router.post("/room-types/{id}/close", response_model=CloseOut)
async def close_room_type(id: str, body: CloseIn, _: StaffDep) -> dict:
    return await catalog.close_room_type(id, body.first_night, body.end, body.reason)
