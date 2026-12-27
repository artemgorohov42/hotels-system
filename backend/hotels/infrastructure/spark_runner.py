"""Client of spark-runner, which starts Spark jobs on request."""

from typing import Any

import httpx

from ..config import settings
from ..domain.errors import Conflict
from .errors import DependencyUnavailable


def _public(job: dict[str, Any]) -> dict[str, Any]:
    fields = ("run", "state", "started", "seconds", "exit_code")
    public = {name: job.get(name) for name in fields}
    return {**public, "log": job["log"][-10:]} if job["state"] == "failed" else public


async def _request(method: str, path: str, body: dict[str, Any] | None = None) -> httpx.Response:
    try:
        async with httpx.AsyncClient(base_url=settings.spark_runner_url, timeout=10) as client:
            return await client.request(method, path, json=body)
    except httpx.TransportError as exc:
        raise DependencyUnavailable("spark-runner") from exc


async def submit(script: str, args: list[str]) -> dict[str, Any]:
    response = await _request("POST", "/jobs", {"script": script, "args": args})
    if response.status_code == httpx.codes.CONFLICT:
        raise Conflict("report-in-progress", "The report is already being built")
    response.raise_for_status()
    return _public(response.json())


async def last_job(script: str) -> dict[str, Any] | None:
    response = await _request("GET", "/jobs")
    response.raise_for_status()
    return next((_public(job) for job in response.json()["jobs"] if job["script"] == script), None)
