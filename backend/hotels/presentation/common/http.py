"""What every HTTP process has: request id, the JSON log line, /health and /ready."""

import re
import time
import uuid

from fastapi import APIRouter, FastAPI, Request, Response
from fastapi.responses import JSONResponse
from starlette.middleware.base import RequestResponseEndpoint

from ...config import settings
from ...infrastructure import db
from ...infrastructure.jsonlog import log
from . import metrics, problems
from .lifecycle import draining

_SANE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_SERVICE_ROUTES = {"/health", "/ready", "/metrics", "/metrics/prom"}

router = APIRouter(tags=["service"])


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: no database call, so it stays fast under load."""
    return {"status": "ok", "instance": settings.instance}


@router.get("/ready")
async def ready() -> JSONResponse:
    if draining.is_set():
        return JSONResponse({"status": "draining"}, 503, {"Retry-After": "1"})
    if not await db.ping():
        return JSONResponse({"status": "database unavailable"}, 503, {"Retry-After": "1"})
    return JSONResponse({"status": "ready", "instance": settings.instance})


async def _observe(request: Request, call_next: RequestResponseEndpoint) -> Response:
    incoming = request.headers.get("x-request-id", "")
    request_id = incoming if _SANE_ID.match(incoming) else str(uuid.uuid4())

    started = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception as exc:
        response = problems.crash(request, exc)
    duration_ms = round((time.perf_counter() - started) * 1000, 1)

    route = getattr(request.scope.get("route"), "path", "unmatched")  # a template, without ids
    if route not in _SERVICE_ROUTES:
        metrics.observe(response.status_code, duration_ms)
    log(
        "http.request",
        request_id=request_id,
        method=request.method,
        route=route,
        status=response.status_code,
        duration_ms=duration_ms,
    )
    response.headers["X-Request-ID"] = request_id
    response.headers["X-Instance"] = settings.instance
    return response


def limit_declared_body(app: FastAPI, max_bytes: int) -> None:
    """Call it before `install`, so that the refusal is logged and gets the request id.

    `max_body_size` of the routes counts the bytes of a body without Content-Length. With the header
    FastAPI would answer in plain text, so that case is refused here as Problem Details.
    """

    @app.middleware("http")
    async def limit(request: Request, call_next: RequestResponseEndpoint) -> Response:
        declared = request.headers.get("content-length", "")
        if declared.isdecimal() and int(declared) > max_bytes:
            return problems.Problem(413, "body-too-large", "Content Too Large").response(request)
        return await call_next(request)


def install(app: FastAPI) -> None:
    app.middleware("http")(_observe)
    problems.install(app)
    app.include_router(router)
