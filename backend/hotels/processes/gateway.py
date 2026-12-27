"""WebSocket gateway: gateway-a and gateway-b."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from ..config import settings
from ..infrastructure import db, kafka
from ..infrastructure.jsonlog import log
from ..infrastructure.repositories.outbox import NOTIFICATIONS
from ..presentation.common import http
from ..presentation.common.lifecycle import draining, serve
from ..presentation.gateway import routes
from ._background import keep_running


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=4)
    stop = asyncio.Event()

    async def consume() -> None:
        # Clients skip the positions they have seen, so repeats are harmless here.
        await kafka.consume(NOTIFICATIONS, settings.group_id, routes.on_message, stop, batch=100)

    async def close_on_drain() -> None:
        await draining.wait()
        await routes.hub.close_gradually(settings.drain_seconds * 0.8)

    reader = asyncio.create_task(keep_running("notifications", stop, consume))
    closer = asyncio.create_task(close_on_drain())
    log("gateway.started")
    yield
    stop.set()
    closer.cancel()
    await reader
    await db.close_pool()
    log("gateway.stopped")


app = FastAPI(lifespan=lifespan, openapi_url=None)
http.install(app)
app.include_router(routes.router)


def main() -> None:
    serve(app)
