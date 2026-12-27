"""Client of the receiver of effects (`POST /v1/channel-bookings/{id}/effect`), used by the Ray tasks."""

import random
import time

import httpx

from ..config import settings
from .jsonlog import log

TIMEOUT_S = 10
RETRY_FOR_S = 60
MAX_PAUSE_S = 5


class ReceiverUnavailable(Exception):
    """No answer for the whole `RETRY_FOR_S`."""


def send_effect(client: httpx.Client, request_id: str) -> str:
    """Repeat while the receiver is unavailable (5xx or no connection); 4xx is final.

    Repeats are safe: the receiver applies the effect once per `request_id`.
    """
    deadline, pause = time.monotonic() + RETRY_FOR_S, 0.5
    while True:
        try:
            response = client.post(
                f"{settings.receiver_url}/v1/channel-bookings/{request_id}/effect",
                headers={"Authorization": f"Bearer {settings.api_token}"},
                timeout=TIMEOUT_S,
            )
            if not response.is_server_error:
                response.raise_for_status()
                return response.json()["decision"]
            error = f"HTTP {response.status_code}"
        except httpx.TransportError as exc:
            error = type(exc).__name__

        if time.monotonic() + pause > deadline:
            raise ReceiverUnavailable(error)
        log("effect.retry", request_id=request_id, error=error)
        time.sleep(pause * random.uniform(0.5, 1))
        pause = min(pause * 2, MAX_PAUSE_S)
