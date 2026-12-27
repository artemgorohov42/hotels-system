"""Labs 1-3 of the DPC course: the queue, the resource, computing, Ray tasks."""

import statistics
import threading
import time
from collections import Counter
from functools import partial
from typing import Any

from lab import (
    DPC,
    check,
    compose,
    dpc,
    experiment,
    free_stay,
    http,
    in_parallel,
    logs,
    new_key,
    night_state,
    percentile,
    settings,
    spread,
    sql,
    wait_for,
)

DPC_HEALTH = f"{DPC}/health"
FINAL = ("done", "rejected", "failed")


def submit(stay: dict[str, Any], request_id: str = "") -> Any:
    return dpc("POST", "/v1/channel-bookings", {"request_id": request_id or new_key(), **stay})


def wait_final(ids: list[str], timeout_s: float = 90) -> Counter[str]:
    """States straight from the database: polling every request would load the api itself."""
    listed = ",".join(f"'{request_id}'" for request_id in ids)
    states: Counter[str] = Counter()

    def finished() -> bool:
        rows = sql(f"SELECT state, count(*) FROM channel_request WHERE id IN ({listed}) GROUP BY state")
        states.clear()
        states.update({state: int(count) for state, count in rows})
        return sum(states[state] for state in FINAL) == len(ids)

    wait_for(finished, timeout_s, "final states")
    return states


@experiment(
    "dpc1-queue",
    "О1.1 О1.2 О1.3 О1.5",
    "Повна черга відповідає 429, працює рівно WORKERS обробників, /health швидкий",
)
def queue() -> dict[str, Any]:
    stay = free_stay("kyiv-standard")
    in_flight, lengths, health = [], [], []
    with settings("api", EXECUTION="local", WORKERS="3", QUEUE_CAPACITY="20"):
        replies, stop = [], threading.Event()

        def observe() -> None:
            while not stop.is_set():
                metrics = http("GET", f"{DPC}/metrics").body
                in_flight.append(metrics["in_flight"])
                lengths.append(metrics["queue_length"])
                health.append(http("GET", DPC_HEALTH).ms)

        observer = threading.Thread(target=observe)
        observer.start()
        for _ in range(6):  # six bursts in 6 seconds keep the queue full
            replies += in_parallel([partial(submit, stay)] * 30)
            time.sleep(1)
        stop.set()
        observer.join()
        accepted = [reply.body["id"] for reply in replies if reply.status == 202]
        refused = [reply for reply in replies if reply.status == 429]
        states = wait_final(accepted)
        for request_id in accepted[:20]:
            dpc("GET", f"/v1/channel-bookings/{request_id}")
        metrics = http("GET", f"{DPC}/metrics").body

    check(len(accepted) + len(refused) == len(replies), "202 or 429")
    check(all(reply.headers.get("retry-after") for reply in refused) and refused, "429 with Retry-After")
    check(max(in_flight) == 3 and max(lengths) <= 20, f"in flight {max(in_flight)}, queue {max(lengths)}")
    check(percentile(health, 0.95) <= 100, f"/health p95 {percentile(health, 0.95)} ms")
    check(states["done"] == len(accepted), f"{states}")
    check(metrics["rejected"] == len(refused), "the rejected counter")
    return {
        "sent": len(replies),
        "accepted": len(accepted),
        "refused_429": len(refused),
        "final_states": dict(states),
        "max_in_flight": max(in_flight),
        "max_queue_length": max(lengths),
        "health_under_load_ms": {"count": len(health), "p95": percentile(health, 0.95)},
        "intervals_ms": metrics["channel_booking_ms"],
    }


@experiment(
    "dpc1-resource", "О1.4", "Без блокування рядка бронювань більше, ніж номерів; із блокуванням – ні"
)
def resource() -> dict[str, Any]:
    result = {}
    for protection in ("off", "on"):
        stay = free_stay("sandbox-race")
        with settings("api", EXECUTION="local", WORKERS="20", RESOURCE_PROTECTION=protection):
            ids = [reply.body["id"] for reply in in_parallel([partial(submit, stay)] * 20)]
            states = wait_final(ids)
        state = night_state("sandbox-race", stay["check_in"])
        result[protection] = {
            "rooms": state["rooms"], "booked": state["booked"], "available": state["available"],
            "invariant_ok": state["invariant_ok"], "states": dict(states),
        }  # fmt: skip
        # The spoiled night goes back to the initial state.
        sql(f"""
            WITH gone AS (DELETE FROM booking_effect WHERE booking_id IN (SELECT id FROM booking
              WHERE room_type_id = 'sandbox-race' AND check_in = '{stay["check_in"]}') RETURNING booking_id)
            UPDATE booking SET status = 'cancelled' WHERE id IN (SELECT booking_id FROM gone);
            UPDATE room_night SET available = 5
            WHERE room_type_id = 'sandbox-race' AND night = '{stay["check_in"]}'""")
    check(not result["off"]["invariant_ok"], "the race did not happen, nothing is demonstrated")
    check(result["on"]["invariant_ok"] and result["on"]["booked"] == 5, f"{result['on']}")
    return result


# ---------- lab 2


def compute(**task: Any) -> dict[str, Any]:
    reply = dpc("POST", "/v1/compute", {"a": 0, "b": 100, "workers": 4, **task})
    check(reply.status == 200, f"{reply.status} {reply.body}")
    return reply.body


@experiment(
    "dpc2-accuracy",
    "О2.1 О2.2",
    "Похибка не більша за теоретичну межу й падає у 4 (Сімпсон – у 16) разів за подвоєння n",
)
def accuracy() -> dict[str, Any]:
    table = {}
    for method, gain in (("midpoint", 4), ("trapezoid", 4), ("simpson", 16)):
        errors = {}
        for n in (10, 20, 40):
            answers = [compute(n=n, workers=p, method=method) for p in (1, 2, 4)]
            check(
                all(a["error"] <= a["error_bound"] * 1.0001 for a in answers),
                f"{method} n={n}: above the bound",
            )
            errors[n] = answers[0]["error"]
        ratios = [round(errors[n] / errors[2 * n], 2) for n in (10, 20)]
        check(abs(ratios[-1] / gain - 1) < 0.05, f"{method}: ratios {ratios}")
        table[method] = {"error": {str(n): round(e, 9) for n, e in errors.items()}, "ratio": ratios}

    # The number of processes and the order of summation change only the rounding.
    big = {f"p={p} {order}": compute(n=2_000_000, workers=p, order=order)
           for p in (1, 2, 4) for order in ("forward", "backward")}  # fmt: skip
    values = [answer["value"] for answer in big.values()]
    relative = (max(values) - min(values)) / values[0]
    check(relative < 1e-12, f"spread {relative}")
    full_year = [compute(n=n, b=365)["error"] for n in (2, 4)]
    return {
        "methods": table,
        "relative_spread_by_p_and_order": relative,
        "relative_error_n_2000000": big["p=1 forward"]["relative_error"],
        "full_period_n_2_4_error": full_year,
    }


@experiment(
    "dpc2-shared-sum", "О2.4", "Спільна сума без замка губить доданки, замок сповільнює, локальні суми – ні"
)
def shared_sum() -> dict[str, Any]:
    result = {}
    for mode in ("none", "lock", "local"):
        runs = [compute(n=8_000_000, mode=mode) for _ in range(3)]
        result[mode] = {
            "wall_s": spread([run["wall_s"] for run in runs]),
            "max_relative_error": max(run["relative_error"] for run in runs),
        }
    check(result["none"]["max_relative_error"] > 1e-6, "no lost updates, nothing is demonstrated")
    check(max(result[mode]["max_relative_error"] for mode in ("lock", "local")) < 1e-9, "protected modes")
    check(result["lock"]["wall_s"]["median"] > result["local"]["wall_s"]["median"], "lock is not slower")
    return result


def profile(seconds: int = 4) -> dict[str, float]:
    """Share of samples by function in the api and the computing processes (py-spy)."""
    raw = compose(
        "exec", "-T", "api", "sh", "-c",
        f"py-spy record --subprocesses --pid 1 -d {seconds} -r 200 -f raw -o /tmp/profile >/dev/null 2>&1;"
        "cat /tmp/profile",
    )  # fmt: skip
    samples: Counter[str] = Counter()
    for line in raw.splitlines():
        stack, _, count = line.rpartition(" ")
        if "integration.py" in stack or "occupancy.py" in stack:
            samples[stack.split(";")[-1].split(" (")[0]] += int(count)
    total = sum(samples.values())
    check(total > 0, "the profile has no samples of the computation")
    return {name: round(count / total, 3) for name, count in samples.most_common(4)}


@experiment(
    "dpc2-speedup",
    "О2.3",
    "Чотири процеси прискорюють утричі, далі ефективність падає; їх запуск помітний лише на малій",
)
def speedup() -> dict[str, Any]:
    n, runs = 20_000_000, 5
    compute(n=1000)  # starts the fork server
    times = {p: [compute(n=n, workers=p)["wall_s"] for _ in range(runs)] for p in (1, 2, 4, 8)}
    one = statistics.median(times[1])
    check(one >= 1, f"T1 = {one} s is too short to measure")
    table = {
        str(p): {**spread(values), "speedup": round(one / statistics.median(values), 2),
                 "efficiency": round(one / statistics.median(values) / p, 2)}
        for p, values in times.items()
    }  # fmt: skip
    check(table["4"]["speedup"] > 2, f"S4 = {table['4']['speedup']}")

    # Hypothesis: on a small task most of the time goes to starting processes. One parameter changes.
    small = {
        method: spread([compute(n=20_000, start_method=method)["wall_s"] for _ in range(runs)])
        for method in ("spawn", "forkserver")
    }
    check(small["forkserver"]["median"] < small["spawn"]["median"], f"{small}")

    background = threading.Thread(target=lambda: compute(n=60_000_000, workers=2))
    background.start()
    time.sleep(0.5)
    functions = profile()
    background.join()
    return {
        "n": n,
        "runs": runs,
        "wall_s": table,
        "small_task_n_20000_wall_s": small,
        "profile_share": functions,
    }


# ---------- lab 3


@experiment(
    "dpc3-lost-ack", "О3.1 О3.3 О3.4", "Виконавець гине після ефекту: Ray повторює задачу, бронювання одне"
)
def lost_ack() -> dict[str, Any]:
    stay = free_stay("lviv-standard", 2)
    before = time.monotonic()
    compose("exec", "-T", "ray-worker", "touch", "/faults/after_effect_before_ack")
    request_id = submit(stay).body["id"]
    wait_for(lambda: logs("ray-worker", time.monotonic() - before, "fault.hit"), 30, "the fault")
    # The effect is already there, so the state is final; the repeated task must not change it.
    deliveries = wait_for(
        lambda: (
            lines := [line for line in logs("api", time.monotonic() - before, "http.request")
                      if line["route"].endswith("/effect")]
        ) and len(lines) >= 2 and lines,
        40, "the second attempt",
    )  # fmt: skip
    states = wait_final([request_id])
    booked = night_state("lviv-standard", stay["check_in"])["booked"]
    rows = sql(f"SELECT count(*) FROM booking_effect WHERE request_id = '{request_id}'")[0][0]
    check((booked, rows, states["done"]) == (1, "1", 1), f"{booked} {rows} {states}")
    return {
        "deliveries_of_the_effect": len(deliveries),
        "effects": int(rows),
        "booked": booked,
        "state": "done",
    }


@experiment("dpc3-in-flight", "О3.2", "IN_FLIGHT_LIMIT обмежує незавершені задачі Ray, решта чекає в черзі")
def in_flight_limit() -> dict[str, Any]:
    result = {}
    for limit in (2, 8):
        stay = free_stay("kyiv-standard")
        with settings("api", EXECUTION="ray", IN_FLIGHT_LIMIT=str(limit)):
            wait_final([submit(stay).body["id"]])  # connects to the cluster
            started = time.monotonic()
            ids = [reply.body["id"] for reply in in_parallel([partial(submit, stay)] * 30)]
            peak = 0
            while True:
                metrics = http("GET", f"{DPC}/metrics").body
                peak = max(peak, metrics["in_flight"])
                if metrics["in_flight"] == metrics["queue_length"] == 0:
                    break
                time.sleep(0.05)
            seconds = time.monotonic() - started
            states = wait_final(ids)
        check(peak == limit and states["done"] == 30, f"limit {limit}: peak {peak}, {states}")
        result[f"limit {limit}"] = {
            "max_unfinished": peak,
            "seconds": round(seconds, 1),
            "per_s": round(30 / seconds, 1),
        }
    check(result["limit 8"]["seconds"] < result["limit 2"]["seconds"], "more tasks are not faster")
    return result
