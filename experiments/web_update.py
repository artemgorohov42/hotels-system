"""Lab 6 of the Web course: version N is the image hotels-web:v1, version N+1 is hotels-web:dev."""

import json
import subprocess
import threading
import time
from collections import Counter
from typing import Any

from lab import (
    APP_A,
    APP_B,
    NGINX,
    ROOT,
    Guest,
    check,
    compose,
    experiment,
    free_stay,
    http,
    new_key,
    settings,
    sql,
    wait_for,
)
from web import frames, listen, read_until_hello, ticket_url

V1 = "hotels-web:v1"


def ensure_v1_image() -> None:
    """Version N is the git tag v1."""
    if subprocess.run(["docker", "image", "inspect", V1], capture_output=True).returncode == 0:
        return
    source = subprocess.run(
        ["git", "archive", "v1:backend"], cwd=ROOT, capture_output=True, check=True
    ).stdout
    subprocess.run(
        ["docker", "build", "-q", "-t", V1, "--target", "web", "-"],
        input=source,
        capture_output=True,
        check=True,
    )


def field(body: Any, path: str) -> Any:
    for part in path.split("."):
        body = body[int(part)] if part.isdigit() else body[part]
    return body


def replay_v1_client(base: str) -> int:
    """Saved requests of the version N client, format of the teacher's `check --replay`."""
    steps = json.loads((ROOT / "contracts/compat/client-v1.json").read_text(encoding="utf-8"))["steps"]
    guest, keys, saved = Guest(base=base), {}, {}
    for step in steps:
        key = new_key() if step.get("idempotent") else keys.get(step.get("same_key_as"))
        keys[step["name"]] = key
        reply = guest(step["method"], step["path"].format(**saved), step.get("body"), Idempotency_Key=key)
        check(reply.status == step["status"], f"{step['name']}: {reply.status} {reply.body}")
        for path in step.get("fields", []):
            field(reply.body, path)
        if "save" in step:
            saved[step["save"]] = reply.body["id"]
        if "same_id_as" in step:
            check(reply.body["id"] == saved[step["same_id_as"]], step["name"])
    return len(steps)


def prepay(guest: Guest, base: str, **extra: Any) -> tuple[str, int]:
    """Status of the operation and the schema version of its event."""
    booking = guest.book({**free_stay("kyiv-standard", 2), **extra}, base=base).body
    operation = guest.prepay(booking["id"], base).body
    status = guest.wait_operation(operation["id"])["status"]
    version = sql(
        f"""SELECT schema_version FROM outbox
            WHERE entity_id = '{booking["id"]}' AND type = 'prepayment.requested'"""
    )
    return status, int(version[0][0])


@experiment(
    "web6-compatibility", "О6.2", "Клієнт N працює з сервером N+1, події обох схем читають обидва обробники"
)
def compatibility() -> dict[str, Any]:
    ensure_v1_image()
    guest = Guest()
    result = {"клієнт N → сервер N+1, кроків": replay_v1_client(NGINX)}
    with settings("app-a", APP_TAG="v1"):
        result["клієнт N → сервер N, кроків"] = replay_v1_client(APP_A)
        status, version = prepay(guest, APP_A)
        check(version == 1, f"event of version {version}")
        result["подія v1 → обробник N+1"] = status
        row = sql("SELECT packages IS NULL FROM booking ORDER BY created_at DESC LIMIT 1")
        check(row == [["t"]], "version N leaves packages NULL")
    with settings("worker", APP_TAG="v1"):
        status, version = prepay(guest, APP_B, packages=["kyiv-breakfast"])
        check(version == 2, f"event of version {version}")
        result["подія v2 → обробник N"] = status
    backfilled = compose(
        "exec", "-T", "app-a", "python", "-m", "hotels", "service_packages", "backfill"
    ).strip()
    check(sql("SELECT count(*) FROM booking WHERE packages IS NULL")[0][0] == "0", "rows without packages")
    return {**result, "backfill": backfilled}


@experiment(
    "web6-shutdown", "О6.3", "Після SIGTERM розпочатий запит завершується, нові приймає інший екземпляр"
)
def shutdown() -> dict[str, Any]:
    guest, stay = Guest(), free_stay("kyiv-standard")
    # Another transaction holds the night: the booking starts before the signal
    # and ends after the socket is closed.
    hold = f"""BEGIN; SELECT 1 FROM room_night WHERE room_type_id = 'kyiv-standard'
               AND night = '{stay["check_in"]}' FOR UPDATE; SELECT pg_sleep(4.8); COMMIT"""
    blocker = threading.Thread(target=sql, args=(hold,))
    blocker.start()
    time.sleep(0.7)
    started: dict[str, Any] = {}
    slow = threading.Thread(target=lambda: started.update(reply=guest.book(stay, base=APP_A)))
    slow.start()
    time.sleep(0.3)

    stopping = threading.Thread(target=compose, args=("stop", "app-a"))
    began = time.monotonic()
    stopping.start()
    seen, first_seen = [], {}
    while stopping.is_alive() and time.monotonic() - began < 15:
        status = http("GET", f"{APP_A}/ready", timeout=1).status
        if status not in first_seen:
            first_seen[status] = round(time.monotonic() - began, 1)
            seen.append(status)
        time.sleep(0.05)
    stopped_after = round(time.monotonic() - began, 1)
    slow.join()
    blocker.join()
    through_nginx = guest.book(free_stay("kyiv-standard")).status
    compose("up", "-d", "--no-deps", "--wait", "app-a")

    check([s for s in seen if s] == [200, 503] or seen[0] == 503, f"/ready: {seen}")
    check(0 in seen, "the socket must be closed before the process ends")
    check(started["reply"].status == 201, f"the started request: {started['reply'].status}")
    finished_after = started["reply"].ms / 1000 - 0.3  # it had started 0.3 s before the signal
    check(finished_after > first_seen[0], f"finished after {finished_after} s, nothing is proved")
    check(through_nginx == 201, "the other instance serves")
    return {
        "ready_503_after_s": first_seen[503],
        "socket_closed_after_s": first_seen[0],
        "started_request": started["reply"].status,
        "started_request_finished_after_s": round(finished_after, 1),
        "stopped_after_s": stopped_after,
    }


class Load:
    """Guests that read and book through nginx without repeating anything."""

    GUESTS = 8
    BUSINESS = frozenset({404, 409, 422})

    def __init__(self) -> None:
        self.statuses: Counter[int] = Counter()
        self.errors: list[str] = []
        self.phases: Counter[str] = Counter()
        self.phase = ""
        self._stop = threading.Event()
        self._threads = [threading.Thread(target=self._work, args=(n,)) for n in range(self.GUESTS)]

    def __enter__(self) -> Load:
        self._started = time.monotonic()
        for thread in self._threads:
            thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join()
        self.seconds = round(time.monotonic() - self._started, 1)

    def _work(self, number: int) -> None:
        guest, turn = Guest(["guest1", "guest2"][number % 2]), 0
        while not self._stop.is_set():
            turn += 1
            night = f"2028-0{1 + number}-{1 + turn % 28:02d}"
            if turn % 4 == 0:  # the only suite gives business refusals
                stay = {
                    "room_type_id": "kyiv-suite" if turn % 20 == 0 else "kyiv-standard",
                    "check_in": night,
                    "nights": 1,
                }
                reply = guest.book(stay)
            elif turn % 4 == 1:
                reply = guest("GET", "/v1/bookings?limit=5")
            else:
                reply = guest("GET", f"/v1/room-types/kyiv-standard/availability?from=2028-01-01&to={night}")
            self.statuses[reply.status] += 1
            self.phases[self.phase] += 1
            if reply.status == 0 or reply.status >= 500:
                self.errors.append(f"{self.phase}: {reply.status} {str(reply.body)[:80]}")
            time.sleep(0.02)


@experiment(
    "web6-rolling-update",
    "О6.1 О6.4",
    "Оновлення N → N+1, повернення на N і знову N+1 під навантаженням без втрат",
)
def rolling_update() -> dict[str, Any]:
    ensure_v1_image()
    compose("up", "-d", "--no-deps", "--wait", "app-a", "app-b", "worker", "publisher", APP_TAG="v1")
    compose("exec", "-T", "gateway-a", "python", "-m", "hotels", "service_packages", "off")

    def replace(phase: str, tag: str, *services: str) -> None:
        load.phase = phase
        for service in services:  # strictly one by one: the next only after /ready of the previous
            compose("up", "-d", "--no-deps", "--wait", service, APP_TAG=tag)
            time.sleep(2)

    guest = Guest("guest1")
    with Load() as load:
        load.phase = "версія N"
        time.sleep(5)
        replace("N → N+1", "dev", "app-a", "app-b", "worker", "publisher")
        replace("повернення на N", "v1", "app-b", "app-a")
        replace("знову N+1", "dev", "app-a", "app-b")

        # Notifications survive the replacement of the gateways: 1012, reconnect, the feed.
        load.phase = "шлюзи"
        first = guest("GET", "/v1/me/notifications/head").body["position"]
        channel = listen(ticket_url(guest, "nginx"), seconds=60)
        old = read_until_hello(channel)
        pay = lambda: prepay(guest, NGINX)[0]  # noqa: E731  each prepayment ends with one notification
        pay()
        for gateway in sorted(["gateway-a", "gateway-b"], key=old.__ne__):
            compose("up", "-d", "--no-deps", "--force-recreate", "--wait", gateway)
        pay()
        got = frames(channel)

    live = [frame["position"] for frame in got if frame.get("type") == "notification"]
    rest = guest("GET", f"/v1/me/notifications?after={max(live, default=first)}&limit=50").body["items"]
    positions = live + [item["position"] for item in rest]
    check(
        positions == list(range(first + 1, first + 1 + len(positions))) and len(positions) >= 2,
        f"{positions}",
    )
    check(got[-1] == {"closed": 1012}, f"close code {got[-1]}")

    total, failed = sum(load.statuses.values()), len(load.errors)
    check(failed / total <= 0.005, f"{failed} of {total}: {load.errors[:5]}")
    compose("exec", "-T", "app-a", "python", "-m", "hotels", "service_packages", "backfill")
    compose("exec", "-T", "app-a", "python", "-m", "hotels", "service_packages", "on")
    return {
        "requests": total,
        "seconds": load.seconds,
        "technical_errors": failed,
        "technical_errors_percent": round(100 * failed / total, 3),
        "business_refusals": sum(count for status, count in load.statuses.items() if status in load.BUSINESS),
        "by_phase": dict(load.phases),
        "statuses": {str(status): count for status, count in sorted(load.statuses.items())},
        "socket_close_code": 1012,
        "notifications": {"live": len(live), "from_the_feed": len(rest), "gaps": 0},
    }


@experiment("web6-rollback-boundary", "О6.1", "Повернутися на N можна до міграції 011, після неї – ні")
def rollback_boundary() -> dict[str, Any]:
    """In a separate database: the contract migration cannot be taken back."""
    ensure_v1_image()
    url = "postgresql://app:app@postgres:5432/boundary"
    sql("DROP DATABASE IF EXISTS boundary WITH (FORCE)")
    sql("CREATE DATABASE boundary")
    name, base = "hotels-boundary-v1", "http://localhost:8003"

    def migrate(to: str) -> None:
        compose("run", "--rm", "--no-deps", "-e", f"MIGRATE_TO={to}", "-e", f"DATABASE_URL={url}", "migrate")

    try:
        migrate("010")
        subprocess.run(
            ["docker", "run", "-d", "--rm", "--name", name, "--network", "hotels_default",
             "-p", "127.0.0.1:8003:8000", "-p", "[::1]:8003:8000",
             "-e", f"DATABASE_URL={url}", "-e", "INSTANCE=boundary", V1, "python", "-m", "hotels", "web_api"],
            check=True, capture_output=True,
        )  # fmt: skip
        wait_for(lambda: http("GET", f"{base}/ready", timeout=1).status == 200, 20, "version N")
        guest = Guest(base=base)
        stay = {"room_type_id": "kyiv-standard", "check_in": "2028-05-01", "nights": 1}
        before = guest.book(stay).status
        migrate("011")
        after, reading = guest.book(stay).status, guest("GET", "/v1/bookings").status
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
        sql("DROP DATABASE IF EXISTS boundary WITH (FORCE)")
    check((before, after, reading) == (201, 500, 200), f"{before}, {after}, {reading}")
    return {
        "версія N після 010": before,
        "версія N після 011, запис": after,
        "версія N після 011, читання": reading,
    }
