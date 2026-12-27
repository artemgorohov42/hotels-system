"""Room allocator: two instances compete for the role, only the owner assigns rooms."""

import signal
import threading

import httpx

from ..application.dpc.leadership import Leadership
from ..application.dpc.room_allocation import ROLE
from ..config import settings
from ..infrastructure.jsonlog import log

POLL_S = 0.5


class Allocator:
    def __init__(self, stop: threading.Event) -> None:
        self._stop = stop
        self._registered: int | None = None  # the generation the resource knows
        self._leadership = Leadership(ROLE, settings.instance)
        self._api = httpx.Client(
            base_url=settings.receiver_url,
            headers={"Authorization": f"Bearer {settings.api_token}"},
            timeout=5,
        )

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                if not self._leadership.held:
                    self._compete()
                elif self._registered != self._leadership.generation:
                    self._register()
                elif not self._assign_next():
                    self._stop.wait(POLL_S)
            except httpx.HTTPError as exc:
                log("allocator.error", error=type(exc).__name__)
                self._stop.wait(1)
        self._leadership.release()

    def _compete(self) -> None:
        if self._leadership.try_acquire():
            log("role.acquired", generation=self._leadership.generation)
        else:
            self._stop.wait(POLL_S)

    def _register(self) -> None:
        """Before the first write the resource must know the generation and refuse older ones."""
        generation = self._leadership.generation
        reply = self._post("generations", {})
        if reply.is_success:
            self._registered = generation
            log("role.registered", generation=generation)
        else:
            log("role.refused", generation=generation, status=reply.status_code)
            self._leadership.release()

    def _assign_next(self) -> bool:
        waiting = self._api.get("/v1/room-allocation/waiting").raise_for_status().json()["items"]
        if not waiting:
            return False

        booking_id, room_id = waiting[0]["booking_id"], waiting[0]["free_rooms"][0]
        log(
            "assignment.planned",
            booking_id=booking_id,
            room_id=room_id,
            generation=self._leadership.generation,
        )
        # The decision is already made: a pause of the process here makes it stale (О6.3).
        self._stop.wait(settings.allocation_pause_ms / 1000)
        reply = self._post("assignments", {"booking_id": booking_id, "room_id": room_id})
        log("assignment.answer", booking_id=booking_id, room_id=room_id, status=reply.status_code)
        return reply.is_success

    def _post(self, path: str, body: dict) -> httpx.Response:
        identity = {"owner": settings.instance, "generation": self._leadership.generation}
        reply = self._api.post(f"/v1/room-allocation/{path}", json={**identity, **body})
        if reply.is_server_error:
            reply.raise_for_status()
        return reply


def main() -> None:
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    log("coordinator.started", lease_ttl_s=settings.lease_ttl_s)
    Allocator(stop).run()
    log("coordinator.stopped")
