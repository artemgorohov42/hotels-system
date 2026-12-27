"""Errors as Problem Details (RFC 9457): one place that knows which refusal has which status."""

from collections.abc import Mapping
from typing import Any

import psycopg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from ...application.shared.idempotency import KeyInProgress
from ...config import settings
from ...domain.errors import Conflict, DomainError, InvalidRequest, NotFound
from ...infrastructure.errors import DependencyUnavailable
from ...infrastructure.jsonlog import log

MEDIA_TYPE = "application/problem+json"
_STATUS = {NotFound: 404, Conflict: 409, InvalidRequest: 422}


class Problem(Exception):
    def __init__(
        self,
        status: int,
        code: str,
        title: str,
        detail: str | None = None,
        headers: Mapping[str, str] | None = None,
        **extra: Any,
    ) -> None:
        super().__init__(title)
        self.status = status
        self.headers = headers
        self.body = {"type": settings.problem_base + code, "title": title, "status": status}
        if detail:
            self.body["detail"] = detail
        self.body |= extra

    def response(self, request: Request) -> JSONResponse:
        body = {**self.body, "instance": request.url.path}
        return JSONResponse(body, self.status, self.headers, MEDIA_TYPE)


def unavailable(what: str) -> Problem:
    return Problem(503, "unavailable", f"{what} is unavailable", headers={"Retry-After": "1"})


def crash(request: Request, exc: Exception) -> JSONResponse:
    """The log gets only the type: a message may contain data of the user."""
    log("request.crash", error=type(exc).__name__)
    return Problem(500, "internal-error", "Internal server error").response(request)


def install(app: FastAPI) -> None:
    @app.exception_handler(Problem)
    async def on_problem(request: Request, exc: Problem) -> JSONResponse:
        return exc.response(request)

    @app.exception_handler(DomainError)
    async def on_domain_error(request: Request, exc: DomainError) -> JSONResponse:
        status = next(code for kind, code in _STATUS.items() if isinstance(exc, kind))
        headers = {"Retry-After": "1"} if isinstance(exc, KeyInProgress) else None
        return Problem(status, exc.code, exc.title, exc.detail, headers).response(request)

    @app.exception_handler(HTTPException)
    async def on_http(request: Request, exc: HTTPException) -> JSONResponse:
        codes = {404: "not-found", 405: "method-not-allowed", 413: "body-too-large"}
        code = codes.get(exc.status_code, "http-error")
        return Problem(exc.status_code, code, str(exc.detail), headers=exc.headers).response(request)

    @app.exception_handler(RequestValidationError)
    async def on_invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
        """A body that is not JSON is 400; JSON with wrong fields or values is 422."""
        errors = [{"field": ".".join(map(str, e["loc"])), "message": e["msg"]} for e in exc.errors()]
        if any(e["type"] == "json_invalid" for e in exc.errors()):
            problem = Problem(400, "malformed-json", "The body is not valid JSON", errors=errors)
        else:
            problem = Problem(422, "invalid-request", "Invalid request data", errors=errors)
        return problem.response(request)

    @app.exception_handler(psycopg.DataError)
    async def on_unstorable_value(request: Request, exc: psycopg.DataError) -> JSONResponse:
        """For example a NUL character in a text or a number out of the range of the column."""
        return Problem(422, "invalid-request", "A value cannot be stored").response(request)

    @app.exception_handler(DependencyUnavailable)
    async def on_dependency_down(request: Request, exc: DependencyUnavailable) -> JSONResponse:
        return unavailable(exc.name).response(request)

    @app.exception_handler(psycopg.OperationalError)
    async def on_database_down(request: Request, exc: psycopg.OperationalError) -> JSONResponse:
        log("database.unavailable", error=type(exc).__name__)
        return unavailable("The database").response(request)
