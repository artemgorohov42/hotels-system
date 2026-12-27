"""Requests of browsers: CORS for the origin of the client and refusal of changes from other sites."""

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.base import RequestResponseEndpoint

from ...config import settings
from ..common.problems import Problem

_SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}


def is_foreign(request: Request) -> bool:
    """Clients that are not browsers send neither header."""
    origin = request.headers.get("origin")
    if origin is not None:
        return origin != settings.client_origin
    return request.headers.get("sec-fetch-site") == "cross-site"


async def _refuse_foreign_changes(request: Request, call_next: RequestResponseEndpoint) -> Response:
    """CORS only hides the answer from a foreign page; the change itself must be stopped before it runs."""
    if request.method not in _SAFE_METHODS and is_foreign(request):
        return Problem(403, "foreign-origin", "Requests from this origin are not allowed").response(request)
    return await call_next(request)


def install(app: FastAPI) -> None:
    app.middleware("http")(_refuse_foreign_changes)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[settings.client_origin],
        allow_methods=["GET", "POST", "PATCH"],
        allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
        expose_headers=["Location", "Retry-After", "X-Request-ID", "X-Instance"],
    )
