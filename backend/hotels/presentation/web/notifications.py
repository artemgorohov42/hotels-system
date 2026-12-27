from typing import Annotated

from fastapi import APIRouter, Query

from ...application.web import auth, notifications
from .dependencies import CurrentUserDep
from .schemas import HeadOut, NotificationsOut, TicketOut

router = APIRouter(prefix="/v1", tags=["notifications"])


@router.get("/me/notifications", response_model=NotificationsOut)
async def list_notifications(
    user: CurrentUserDep,
    after: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
) -> dict:
    return {"items": await notifications.list_after(user.id, after, limit)}


@router.get("/me/notifications/head")
async def get_head(user: CurrentUserDep) -> HeadOut:
    return HeadOut(position=await notifications.get_head(user.id))


@router.post("/ws-tickets", status_code=201)
async def create_ws_ticket(user: CurrentUserDep) -> TicketOut:
    ticket, expires_at = await auth.create_ws_ticket(user)
    return TicketOut(ticket=ticket, expires_at=expires_at)
