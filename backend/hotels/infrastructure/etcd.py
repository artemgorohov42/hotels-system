"""Thin client of the etcd v3 JSON gateway: leases, transactions, reading and waiting for a key."""

import base64
from typing import Any

import httpx


def _encode(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


class Etcd:
    def __init__(self, url: str, timeout_s: float = 2.0) -> None:
        self._http = httpx.Client(base_url=url, timeout=timeout_s)

    def _call(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        response = self._http.post(path, json=body)
        response.raise_for_status()
        return response.json()

    def grant(self, ttl_s: int) -> str:
        return self._call("/v3/lease/grant", {"TTL": ttl_s})["ID"]

    def keepalive(self, lease: str) -> bool:
        """False: the lease has already expired."""
        result = self._call("/v3/lease/keepalive", {"ID": lease}).get("result", {})
        return int(result.get("TTL", 0)) > 0

    def revoke(self, lease: str) -> None:
        self._call("/v3/lease/revoke", {"ID": lease})

    def create(self, key: str, value: str, lease: str) -> int | None:
        """Create the key only if it does not exist. Returns its create_revision."""
        encoded = _encode(key)
        reply = self._call(
            "/v3/kv/txn",
            {
                "compare": [{"key": encoded, "target": "CREATE", "create_revision": 0, "result": "EQUAL"}],
                "success": [{"request_put": {"key": encoded, "value": _encode(value), "lease": lease}}],
            },
        )
        return int(reply["header"]["revision"]) if reply.get("succeeded") else None

    def get(self, key: str) -> tuple[str, int] | None:
        """(value, create_revision) or None."""
        found = self._call("/v3/kv/range", {"key": _encode(key)}).get("kvs")
        if not found:
            return None
        return base64.b64decode(found[0]["value"]).decode(), int(found[0]["create_revision"])
