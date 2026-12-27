"""API of the site: app-a and app-b."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

from ..infrastructure import db
from ..infrastructure.jsonlog import log
from ..presentation.common import http, metrics
from ..presentation.common.lifecycle import serve
from ..presentation.web import auth, bookings, browser_guard, catalog, notifications


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    log("app.started")
    yield
    await db.close_pool()
    log("app.stopped")


# The contract is contracts/web.openapi.yaml, so the generated schema is off.
app = FastAPI(lifespan=lifespan, openapi_url=None)
browser_guard.install(app)
http.install(app)  # installed last = outermost: refusals of the guard are logged too
for module in (auth, catalog, bookings, notifications):
    app.include_router(module.router)


@app.get("/metrics", response_class=PlainTextResponse)
async def get_metrics() -> str:
    return metrics.render_prometheus()


def main() -> None:
    serve(app)
