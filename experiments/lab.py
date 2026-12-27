"""Helpers of the experiments: HTTP, Docker Compose, SQL and the registry. Standard library only."""

import json
import os
import statistics
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent

NGINX = "http://localhost:8080"
APP_A, APP_B = "http://localhost:8001", "http://localhost:8002"
SIMULATOR = "http://localhost:8090"
DPC = "http://localhost:8000"
CLIENT_ORIGIN = "http://localhost:8081"


# ---------- registry


@dataclass(frozen=True)
class Experiment:
    name: str
    items: str
    claim: str
    run: Callable[[], dict[str, Any]]


REGISTRY: dict[str, Experiment] = {}


def experiment(name: str, items: str, claim: str) -> Callable:
    """The function returns what was measured; `check` stops it when the claim is not confirmed."""

    def register(run: Callable[[], dict[str, Any]]) -> Callable:
        REGISTRY[name] = Experiment(name, items, claim, run)
        return run

    return register


class ClaimFailed(Exception):
    pass


def check(condition: bool, text: str) -> None:
    if not condition:
        raise ClaimFailed(text)


# ---------- HTTP


@dataclass(frozen=True)
class Reply:
    status: int  # 0: no answer, the connection was broken
    body: Any
    headers: dict[str, str]
    ms: float

    @property
    def problem(self) -> str:
        return self.body.get("type", "").rsplit("/", 1)[-1] if isinstance(self.body, dict) else ""


def http(method: str, url: str, body: Any = None, timeout: float = 30, **headers: str | None) -> Reply:
    """Header names are written with underscores: Idempotency_Key="..."."""
    sent = {name.replace("_", "-"): value for name, value in headers.items() if value is not None}
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    if data is not None:
        sent["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data, sent, method=method)
    started = time.perf_counter()
    try:
        response = urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as error:
        response = error
    except OSError as error:
        return Reply(0, str(error), {}, (time.perf_counter() - started) * 1000)
    try:
        raw = response.read()
    except OSError as error:
        return Reply(0, str(error), {}, (time.perf_counter() - started) * 1000)
    ms = (time.perf_counter() - started) * 1000
    is_json = "json" in response.headers.get("Content-Type", "")
    parsed = json.loads(raw) if is_json and raw else raw.decode(errors="replace")
    return Reply(response.status, parsed, {k.lower(): v for k, v in response.headers.items()}, ms)


class Guest:
    """A logged-in user of the site."""

    def __init__(self, login: str = "guest1", password: str = "guest-pass", base: str = NGINX) -> None:
        self.base = base
        reply = http("POST", f"{base}/v1/auth/login", {"login": login, "password": password})
        self.token = reply.body["access_token"]

    def __call__(self, method: str, path: str, body: Any = None, base: str = "", **options: Any) -> Reply:
        return http(method, (base or self.base) + path, body, Authorization=f"Bearer {self.token}", **options)

    def book(self, stay: dict[str, Any], key: str | None = None, base: str = "") -> Reply:
        return self("POST", "/v1/bookings", stay, base, Idempotency_Key=key or new_key())

    def prepay(self, booking_id: str, base: str = "") -> Reply:
        return self("POST", f"/v1/bookings/{booking_id}/prepayments", base=base, Idempotency_Key=new_key())

    def wait_operation(self, operation_id: str, timeout_s: float = 90) -> dict[str, Any]:
        path = f"/v1/operations/{operation_id}"
        return wait_for(
            lambda: (o := self("GET", path).body) and o.get("status") in ("succeeded", "failed") and o,
            timeout_s,
            f"operation {operation_id}",
        )


def dpc(method: str, path: str, body: Any = None, timeout: float = 120) -> Reply:
    """Docker Desktop may freeze the published ports for 30 s and then break the connections, so a
    reading is repeated. Other methods are sent once: their action may have been done."""

    def send() -> Reply:
        return http(method, DPC + path, body, timeout, Authorization="Bearer dev-token")

    reply = send()
    for _ in range(5):
        if reply.status or method != "GET":
            break
        print(f"     {path}: {reply.body}, reading again", flush=True)
        time.sleep(2)
        reply = send()
    return reply


def new_key() -> str:
    return str(uuid.uuid4())


# ---------- waiting and parallel work


def wait_for(probe: Callable[[], Any], timeout_s: float, what: str, pause_s: float = 0.25) -> Any:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if result := probe():
            return result
        time.sleep(pause_s)
    raise ClaimFailed(f"timeout {timeout_s} s: {what}")


def in_parallel(calls: Iterable[Callable[[], Any]]) -> list[Any]:
    calls = list(calls)
    with ThreadPoolExecutor(len(calls)) as pool:
        return [future.result() for future in [pool.submit(call) for call in calls]]


def percentile(values: list[float], share: float) -> float:
    return round(sorted(values)[min(len(values) - 1, int(len(values) * share))], 1)


def spread(values: list[float]) -> dict[str, float]:
    return {
        name: round(f(values), 3) for name, f in [("median", statistics.median), ("min", min), ("max", max)]
    }


# ---------- Docker Compose


def compose(*args: str, stdin: str | None = None, check_code: bool = True, **env: str) -> str:
    done = subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        env={**os.environ, **env},
        input=stdin,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
    )
    if check_code and done.returncode:
        raise RuntimeError(f"docker compose {' '.join(args)}: {done.stderr[-800:]}")
    return done.stdout


def sql(query: str) -> list[list[str]]:
    output = compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "app",
        "-XqAt",
        "-F",
        "|",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        query,
    )
    return [line.split("|") for line in output.splitlines()]


def arm_fault(place: str) -> None:
    compose("exec", "-T", "app-a", "touch", f"/faults/{place}")


def logs(service: str, since_s: float, event: str = "") -> list[dict[str, Any]]:
    """JSON lines of the service, optionally of one event."""
    output = compose("logs", "--no-log-prefix", "--since", f"{int(since_s) + 1}s", service)
    lines = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    return [line for line in lines if not event or line.get("event") == event]


def wait_healthy(*services: str, timeout_s: float = 90) -> None:
    def healthy() -> bool:
        output = compose("ps", "--format", "{{.Service}} {{.Health}}", *services)
        return all(f"{service} healthy" in output for service in services)

    wait_for(healthy, timeout_s, f"{services} healthy")


@contextmanager
def settings(*services: str, **env: str) -> Iterator[None]:
    """Recreate the services with other settings and put the usual ones back afterwards."""
    compose("up", "-d", "--no-deps", "--wait", *services, **env)
    try:
        yield
    finally:
        compose("up", "-d", "--no-deps", "--wait", *services)


# ---------- data


def free_stay(room_type: str, nights: int = 1) -> dict[str, Any]:
    """Random dates nobody has booked, so an experiment does not depend on earlier ones."""
    rows = sql(
        f"""
        SELECT s.night FROM room_night s JOIN room_type t ON t.id = s.room_type_id
        WHERE t.id = '{room_type}' AND s.night > current_date + 30
          AND (SELECT count(*) FROM room_night n WHERE n.room_type_id = t.id AND NOT n.closed
               AND n.available = t.rooms AND n.night >= s.night AND n.night < s.night + {nights}) = {nights}
          AND NOT EXISTS (SELECT 1 FROM booking b WHERE b.room_type_id = t.id
               AND b.check_in < s.night + {nights} AND b.check_in + b.nights > s.night)
          -- an overbooked guest of another type may live in a room of this one
          AND NOT EXISTS (SELECT 1 FROM room_assignment a JOIN room r ON r.id = a.room_id
               WHERE r.room_type_id = t.id AND a.stay && daterange(s.night, s.night + {nights}))
        ORDER BY random() LIMIT 1
        """
    )
    check(bool(rows), f"no free dates of {room_type}: docker compose down -v starts from clean data")
    return {"room_type_id": room_type, "check_in": rows[0][0], "nights": nights}


def nights_of(stay: dict[str, Any]) -> list[str]:
    first = date.fromisoformat(stay["check_in"])
    return [(first + timedelta(days=offset)).isoformat() for offset in range(stay["nights"])]


def night_state(room_type: str, night: str) -> dict[str, Any]:
    return dpc("GET", f"/v1/room-night/{room_type}:{night}").body
