from fastapi import APIRouter

from ...application.web import auth
from ..common.problems import Problem
from .dependencies import CurrentUserDep
from .schemas import LoginIn, MeOut, TokenOut

router = APIRouter(prefix="/v1", tags=["auth"])


@router.post("/auth/login")
async def login(body: LoginIn) -> TokenOut:
    session = await auth.login(body.login, body.password)
    if session is None:
        raise Problem(401, "invalid-credentials", "Wrong login or password")
    token, expires_at = session
    return TokenOut(access_token=token, expires_at=expires_at)


@router.post("/auth/logout", status_code=204)
async def logout(user: CurrentUserDep) -> None:
    await auth.logout(user)


@router.get("/me")
async def me(user: CurrentUserDep) -> MeOut:
    return MeOut(id=user.id, name=user.name, role=user.role)
