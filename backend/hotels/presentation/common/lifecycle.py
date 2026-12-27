"""Graceful shutdown.

SIGTERM ─► draining: /ready answers 503, requests are still served for `drain_seconds`, so the
balancer has time to notice ─► the listening socket is closed: new work is refused by TCP and nginx
goes to another instance ─► started requests finish ─► the lifespan closes the pools.
"""

import asyncio
from types import FrameType

import uvicorn
from fastapi import FastAPI

from ...config import settings
from ...infrastructure.jsonlog import log

FINISH_REQUESTS_S = 20

draining = asyncio.Event()


class DrainingServer(uvicorn.Server):
    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        if draining.is_set():  # the second signal means "now"
            super().handle_exit(sig, frame)
            return
        loop = asyncio.get_running_loop()
        loop.call_soon_threadsafe(draining.set)
        loop.call_soon_threadsafe(loop.call_later, settings.drain_seconds, super().handle_exit, sig, frame)
        log("shutdown.draining", seconds=settings.drain_seconds)


def serve(app: FastAPI) -> None:
    config = uvicorn.Config(
        app,
        host="0.0.0.0",
        port=8000,
        access_log=False,  # the middleware writes its own JSON line
        log_level="warning",
        timeout_graceful_shutdown=FINISH_REQUESTS_S,
    )
    DrainingServer(config).run()
