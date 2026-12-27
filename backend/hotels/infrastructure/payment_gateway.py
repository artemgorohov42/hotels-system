"""Client of the payment gateway simulator."""

from dataclasses import dataclass

import httpx

from ..config import settings


@dataclass(frozen=True)
class ChargeResult:
    accepted: bool
    effect_id: str | None = None
    reason: str | None = None


class GatewayUnavailable(Exception):
    """No final answer: the charge may or may not have happened, repeat with the same key."""


async def charge(
    client: httpx.AsyncClient, key: str, amount_minor: int, currency: str, description: str
) -> ChargeResult:
    try:
        response = await client.post(
            f"{settings.payment_url}/charge",
            json={"amount_minor": amount_minor, "currency": currency, "description": description},
            headers={"Idempotency-Key": key},
            timeout=settings.payment_timeout_s,
        )
    except httpx.TransportError as exc:
        raise GatewayUnavailable(type(exc).__name__) from exc

    if response.status_code != httpx.codes.OK:
        raise GatewayUnavailable(f"HTTP {response.status_code}")

    body = response.json()
    if body["status"] == "accepted":
        return ChargeResult(accepted=True, effect_id=body["effect_id"])
    return ChargeResult(accepted=False, reason=body["reason"])
