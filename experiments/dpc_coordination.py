"""Lab 6 of the DPC course: the lease of the room allocator and fencing on the resource."""

import time
from collections.abc import Callable
from functools import partial
from typing import Any

from dpc import submit, wait_final
from lab import check, compose, dpc, experiment, free_stay, logs, settings, spread, sql, wait_for

COORDINATORS = ("coordinator-a", "coordinator-b")
LEASE_TTL_S = 5


def owner() -> tuple[str, int] | None:
    body = dpc("GET", "/v1/coordinator").body
    return (body["owner"], body["generation"]) if body.get("owner") else None


def new_owner(old: tuple[str, int]) -> tuple[str, int]:
    return wait_for(lambda: (now := owner()) and now != old and now, 30, "another owner", pause_s=0.05)


def assignment(booking_id: str) -> str | None:
    rows = sql(f"SELECT room_id FROM room_assignment WHERE booking_id = '{booking_id}'")
    return rows[0][0] if rows else None


def confirmed_booking(stay: dict[str, Any]) -> str:
    """A booking of a channel is confirmed at once and waits for a room."""
    request_id = submit(stay).body["id"]
    check(wait_final([request_id])["done"] == 1, "the booking")
    return sql(f"SELECT booking_id FROM booking_effect WHERE request_id = '{request_id}'")[0][0]


@experiment(
    "dpc6-failover", "О6.1", "Власник гине: інший екземпляр отримує роль після завершення оренди (TTL 5 с)"
)
def failover() -> dict[str, Any]:
    def measure(stop: Callable[[str], Any]) -> tuple[float, float]:
        old = wait_for(owner, 30, "an owner")
        stop(old[0])
        stopped_at = time.monotonic()
        now = new_owner(old)
        role_s = time.monotonic() - stopped_at
        check(now[0] != old[0] and now[1] > old[1], f"{old} -> {now}")
        booking_id = confirmed_booking(free_stay("kyiv-standard"))
        wait_for(lambda: assignment(booking_id), 20, "a room", pause_s=0.1)
        first_write_s = time.monotonic() - stopped_at
        compose("up", "-d", "--no-deps", old[0])
        return role_s, first_write_s

    crashes = [measure(lambda name: compose("kill", name)) for _ in range(3)]
    clean = measure(lambda name: compose("stop", name))
    check(max(role for role, _ in crashes) < LEASE_TTL_S + 2, f"{crashes}")
    check(clean[0] < 2, f"a clean stop gives the role away at once: {clean}")
    return {
        "lease_ttl_s": LEASE_TTL_S,
        "kill_new_owner_s": spread([role for role, _ in crashes]),
        "kill_first_assignment_s": spread([write for _, write in crashes]),
        "clean_stop_new_owner_s": round(clean[0], 2),
    }


def stale_write() -> dict[str, Any]:
    """The owner decides, freezes for longer than the TTL, wakes up and writes its old decision."""
    stay = {**free_stay("sandbox-fence", 2), "nights": 1}
    old = wait_for(owner, 30, "an owner")
    started = time.monotonic()
    first = confirmed_booking(stay)
    planned = partial(logs, old[0], event="assignment.planned")
    wait_for(
        lambda: any(e["booking_id"] == first for e in planned(since_s=time.monotonic() - started)),
        10, "the decision", pause_s=0.05,
    )  # fmt: skip
    compose("pause", old[0])
    paused = time.monotonic()
    try:
        check(assignment(first) is None, "the pause came too late")
        # A longer stay is served first, so the new owner gives it the room chosen for the first guest.
        second = confirmed_booking({**stay, "nights": 2})
        now = new_owner(old)
        wait_for(lambda: assignment(first) and assignment(second), 40, "rooms from the new owner")
        paused_s = time.monotonic() - paused
    finally:
        compose("unpause", old[0])
    check(paused_s > LEASE_TTL_S, "the pause is shorter than the TTL")

    def answer() -> dict[str, Any] | None:
        rows = dpc("GET", "/v1/history?limit=50").body["items"]
        return next((r for r in rows if r["operation"] == "assign" and r["generation"] == old[1]
                     and r["booking_id"] == first), None)  # fmt: skip

    late = wait_for(answer, 20, "the late write in the history")
    verdict = dpc("GET", "/v1/history/check").body
    rooms = {"first": assignment(first), "second": assignment(second)}
    # Only the test hotel is touched: free the rooms and forget the accepted late write.
    sql(f"""
        DELETE FROM room_assignment WHERE booking_id IN ('{first}', '{second}');
        UPDATE booking SET status = 'cancelled' WHERE id IN ('{first}', '{second}');
        DELETE FROM allocation_history WHERE accepted AND id = {late["id"]}""")
    return {
        "generations": [old[1], now[1]],
        "paused_s": round(paused_s, 1),
        "late_write_accepted": late["accepted"],
        "reason": late["reason"],
        "rooms": rooms,
        "check_ok": verdict["ok"],
        "double_occupancy": len(verdict["double_occupancy"]),
        "stale_writes": len(verdict["stale_writes"]),
    }


@experiment(
    "dpc6-fencing",
    "О6.2 О6.3",
    "Запис старого власника після паузи відхиляє ресурс; без перевірки в номері двоє гостей",
)
def fencing() -> dict[str, Any]:
    with settings(*COORDINATORS, ALLOCATION_PAUSE_MS="5000"):
        with settings("api", FENCING="off"):
            unprotected = stale_write()
        protected = stale_write()
    check(
        unprotected["late_write_accepted"] and unprotected["double_occupancy"] == 1,
        f"no violation: {unprotected}",
    )
    check(not protected["late_write_accepted"] and protected["check_ok"], f"{protected}")
    check(protected["reason"] == "stale-generation", protected["reason"])
    check(dpc("GET", "/v1/history/check").body["ok"], "the history after the experiment")
    return {"fencing off": unprotected, "fencing on": protected}
