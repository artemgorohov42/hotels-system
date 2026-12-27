"""The `Authorization: Bearer` header; what the token means is up to each API."""

from typing import Annotated

from fastapi import Depends, Header

from .problems import Problem


async def get_bearer_token(authorization: Annotated[str | None, Header()] = None) -> str | None:
    scheme, _, token = (authorization or "").partition(" ")
    return token if scheme.lower() == "bearer" and token else None


BearerTokenDep = Annotated[str | None, Depends(get_bearer_token)]


def unauthorized(title: str) -> Problem:
    return Problem(401, "unauthorized", title, headers={"WWW-Authenticate": "Bearer"})
