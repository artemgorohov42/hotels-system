from typing import Annotated

from fastapi import APIRouter, Depends, Query

from ...application.dpc import leadership, room_allocation
from .dependencies import require_token
from .schemas import (
    AssignmentIn,
    CoordinatorOut,
    GenerationIn,
    HistoryCheckOut,
    HistoryOut,
    WaitingOut,
)

router = APIRouter(prefix="/v1", tags=["coordination"], dependencies=[Depends(require_token)])


@router.get("/coordinator")
def get_coordinator() -> CoordinatorOut:
    """The owner according to etcd; the generation is the create_revision of the role key."""
    owner = leadership.get_owner(room_allocation.ROLE)
    return (
        CoordinatorOut(owner=owner[0], generation=owner[1])
        if owner
        else CoordinatorOut(owner=None, generation=None)
    )


@router.get("/room-allocation/waiting", response_model=WaitingOut)
async def list_waiting(limit: Annotated[int, Query(ge=1, le=50)] = 1) -> dict:
    return {"items": await room_allocation.list_waiting(limit)}


@router.post("/room-allocation/generations", status_code=204)
async def register_generation(body: GenerationIn) -> None:
    await room_allocation.register(body.owner, body.generation)


@router.post("/room-allocation/assignments", status_code=204)
async def assign_room(body: AssignmentIn) -> None:
    await room_allocation.assign(body.owner, body.generation, body.booking_id, body.room_id)


@router.get("/history", response_model=HistoryOut)
async def get_history(limit: Annotated[int, Query(ge=1, le=1000)] = 100) -> dict:
    return {"items": await room_allocation.list_history(limit)}


@router.get("/history/check", response_model=HistoryCheckOut)
async def check_history() -> dict:
    return await room_allocation.check_history()
