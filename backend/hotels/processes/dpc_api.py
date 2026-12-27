"""API of the platform: the queue and the pool, computing, analytics, the resource of the allocator."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

from ..application.dpc.channel_bookings import ChannelBookings, Executor, LocalExecutor
from ..config import settings
from ..infrastructure import db
from ..infrastructure.jsonlog import log
from ..presentation.common import http, metrics
from ..presentation.common.lifecycle import serve
from ..presentation.dpc import analytics, channel_bookings, compute, coordination

# This API has no nginx in front; the site has the same limit in nginx.conf.
MAX_BODY_BYTES = 64 * 1024


def _create_executor() -> Executor:
    if settings.execution == "local":
        return LocalExecutor()
    from ..infrastructure.ray_executor import RayExecutor  # Ray takes seconds to import

    return RayExecutor()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    service = ChannelBookings(_create_executor())
    app.state.channel_bookings = service
    metrics.gauge("queue_length", lambda: len(service.queue))
    metrics.gauge("queue_capacity", lambda: service.queue.capacity)
    metrics.gauge("in_flight", lambda: service.pool.busy)
    metrics.gauge("workers", lambda: service.pool.size)
    metrics.gauge("rejected", lambda: service.rejected_by_queue)
    metrics.gauge("channel_booking_ms", service.timing.percentiles)

    await service.start()
    log("api.started", execution=settings.execution, workers=service.pool.size)
    yield
    await service.stop()
    await db.close_pool()
    log("api.stopped")


app = FastAPI(lifespan=lifespan, openapi_url=None)
http.limit_declared_body(app, MAX_BODY_BYTES)
http.install(app)
for module in (channel_bookings, compute, analytics, coordination):
    app.include_router(module.router, max_body_size=MAX_BODY_BYTES)


@app.get("/metrics")
async def get_metrics() -> dict[str, Any]:
    return metrics.snapshot()


@app.get("/metrics/prom", response_class=PlainTextResponse)
async def get_prometheus_metrics() -> str:
    return metrics.render_prometheus()


def main() -> None:
    serve(app)
