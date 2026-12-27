from typing import Annotated
from uuid import UUID

from fastapi import Depends, Header, Path

from ...application.web import auth
from ...application.web.auth import CurrentUser
from ...domain.errors import NotFound
from ..common.problems import Problem


async def get_current_user(authorization: Annotated[str | None, Header()] = None) -> CurrentUser:
    scheme, _, token = (authorization or "").partition(" ")
    user = await auth.authenticate(token) if scheme.lower() == "bearer" and token else None
    if user is None:
        raise Problem(401, "unauthorized", "Login required", headers={"WWW-Authenticate": "Bearer"})
    return user


CurrentUserDep = Annotated[CurrentUser, Depends(get_current_user)]


async def get_staff(user: CurrentUserDep) -> CurrentUser:
    if not user.is_staff:
        raise Problem(403, "staff-only", "Only the hotel administrator may do this")
    return user


StaffDep = Annotated[CurrentUser, Depends(get_staff)]


async def get_idempotency_key(idempotency_key: Annotated[str | None, Header()] = None) -> str:
    if idempotency_key is None:
        raise Problem(400, "idempotency-key-required", "The Idempotency-Key header is required")
    if not 8 <= len(idempotency_key) <= 128:
        raise Problem(400, "invalid-idempotency-key", "Idempotency-Key must have 8 to 128 characters")
    return idempotency_key


IdempotencyKeyDep = Annotated[str, Depends(get_idempotency_key)]


def _parse_id(value: str) -> UUID:
    """An id of a wrong shape cannot exist, so it is 404 like any unknown id."""
    try:
        return UUID(value)
    except ValueError:
        raise NotFound("not-found", "Not found") from None


async def get_object_id(id: Annotated[str, Path()]) -> UUID:
    return _parse_id(id)


async def get_operation_id(op: Annotated[str, Path()]) -> UUID:
    return _parse_id(op)


ObjectIdDep = Annotated[UUID, Depends(get_object_id)]
OperationIdDep = Annotated[UUID, Depends(get_operation_id)]
