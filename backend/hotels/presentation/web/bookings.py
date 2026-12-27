from typing import Annotated

from fastapi import APIRouter, Query, Response
from fastapi.responses import JSONResponse

from ...application.shared.idempotency import Reply, run_once
from ...application.web import bookings, prepayments
from ...domain.stay import Stay
from ...infrastructure.db import Connection
from ...infrastructure.faults import fault
from . import cursor as cursors
from .dependencies import CurrentUserDep, IdempotencyKeyDep, ObjectIdDep, OperationIdDep
from .schemas import BookingCreate, BookingOut, BookingPage, BookingUpdate, OperationOut

RETRY_AFTER_S = "1"

router = APIRouter(prefix="/v1", tags=["bookings"])


def _to_response(reply: Reply, **headers: str) -> JSONResponse:
    return JSONResponse(reply.body, reply.status, {"Location": reply.location, **headers})


@router.post("/bookings", status_code=201, response_model=BookingOut)
async def create_booking(body: BookingCreate, user: CurrentUserDep, key: IdempotencyKeyDep) -> Response:
    async def action(conn: Connection) -> Reply:
        booking = await bookings.hold(
            conn, user.id, body.room_type_id, Stay(body.check_in, body.nights), body.guest_name, body.packages
        )
        view = BookingOut.model_validate(booking)
        return Reply(201, view.model_dump(mode="json"), f"/v1/bookings/{view.id}")

    # Only the fields that were sent: a new optional field must not change prints of old requests.
    request = body.model_dump(mode="json", exclude_unset=True)
    reply = await run_once(user.id, "create-booking", key, request, action)
    if not reply.replayed:
        fault("after_commit_before_response")
    return _to_response(reply)


@router.get("/bookings", response_model=BookingPage)
async def list_bookings(
    user: CurrentUserDep,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
    cursor: str | None = None,
) -> dict:
    after = cursors.decode(cursor) if cursor is not None else None
    items, last = await bookings.list_page(user.id, limit, after)
    return {"items": items, "next_cursor": cursors.encode(last) if last else None}


@router.get("/bookings/{id}", response_model=BookingOut)
async def get_booking(id: ObjectIdDep, user: CurrentUserDep) -> dict:
    return await bookings.get(user.id, id)


@router.patch("/bookings/{id}", response_model=BookingOut)
async def update_booking(id: ObjectIdDep, body: BookingUpdate, user: CurrentUserDep) -> dict:
    return await bookings.rename_guest(user.id, id, body.guest_name)


@router.post("/bookings/{id}/cancel", response_model=BookingOut)
async def cancel_booking(id: ObjectIdDep, user: CurrentUserDep) -> dict:
    return await bookings.cancel(user.id, id)


@router.post("/bookings/{id}/prepayments", status_code=202, response_model=OperationOut)
async def start_prepayment(id: ObjectIdDep, user: CurrentUserDep, key: IdempotencyKeyDep) -> Response:
    async def action(conn: Connection) -> Reply:
        view = OperationOut.model_validate(await prepayments.start(conn, user.id, id))
        return Reply(202, view.model_dump(mode="json"), f"/v1/operations/{view.id}")

    request = {"booking_id": str(id)}
    reply = await run_once(user.id, "start-prepayment", key, request, action)
    return _to_response(reply, **{"Retry-After": RETRY_AFTER_S})


@router.get("/operations/{op}", response_model=OperationOut, tags=["operations"])
async def get_operation(op: OperationIdDep, user: CurrentUserDep, response: Response) -> dict:
    operation = await prepayments.get_operation(user.id, op)
    if operation["status"] in ("pending", "running"):
        response.headers["Retry-After"] = RETRY_AFTER_S
    return operation
