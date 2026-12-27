"""Labs 4-5 of the DPC course: the Spark report and the stream panel."""

import json
import math
import re
import statistics
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from lab import ROOT, check, compose, dpc, experiment, http, sql, wait_for

sys.path.append(str(ROOT / "tools"))
import spark_stages

DRIVER_UI = "http://localhost:4040/api/v1"
HISTORY = "http://localhost:18080"


# ---------- lab 4


def refresh(dataset: str, **options: bool) -> str:
    reply = dpc("POST", "/v1/reports/main/refresh", {"dataset": dataset, **options})
    check(reply.status == 202, f"{reply.status} {reply.body}")
    return reply.body["run"]


def finished_report(run: str) -> dict[str, Any]:
    def ready() -> dict[str, Any] | None:
        report = dpc("GET", "/v1/reports/main").body
        return report if report["job"]["run"] == run and report["job"]["state"] != "running" else None

    report = wait_for(ready, 180, f"report {run}", pause_s=1)
    check(report["job"]["state"] == "done", f"the job failed: {report['job']}")
    check(report["run"] == run, "the published report is of another run")
    return report


def compare(rows: list[dict[str, Any]], dataset: str) -> int:
    reference = dpc("GET", f"/v1/reports/main/reference?dataset={dataset}").body["rows"]
    check(len(rows) == len(reference), f"{len(rows)} rows, the reference has {len(reference)}")
    for ours, expected in zip(rows, reference, strict=True):
        for name, value in expected.items():
            same = (
                math.isclose(ours[name], value, rel_tol=1e-9)
                if isinstance(value, float)
                else ours[name] == value
            )
            check(same, f"{expected['hotel_id']} {expected['month']} {name}: {ours[name]} != {value}")
    return len(reference)


def plan_of(run: str) -> dict[str, Any]:
    plan = compose("exec", "-T", "api", "cat", f"/data/reports/{run}/plan.txt")
    final = plan.split("== Initial Plan ==")[0]
    return {
        "join": re.search(r"(BroadcastHashJoin|SortMergeJoin(?:\(skew=true\))?)", final)[1],
        "shuffle_exchanges": len(re.findall(r"(?<!Broadcast)Exchange hashpartitioning", final)),
        "partial_aggregation": "partial_sum" in final,
    }


@contextmanager
def history_server() -> Iterator[None]:
    compose("--profile", "history", "up", "-d", "--no-deps", "spark-history")
    try:
        yield
    finally:
        compose("--profile", "history", "rm", "-sf", "spark-history")


def application(run: str) -> str:
    def find() -> str | None:
        found = http("GET", f"{HISTORY}/api/v1/applications?status=completed").body
        return next((a["id"] for a in found if run in a["name"]), None) if isinstance(found, list) else None

    return wait_for(find, 60, f"{run} in the history server", pause_s=1)


def join_stage(run: str) -> dict[str, Any]:
    """The stage that reads the most records from the shuffle: it is where the join runs."""
    app = application(run)
    stages = [
        s for s in spark_stages.get(HISTORY, f"/applications/{app}/stages") if s["status"] == "COMPLETE"
    ]
    stage = max(stages, key=lambda s: s["shuffleReadRecords"])
    tasks = spark_stages.successful_tasks(HISTORY, app, stage)
    records = [spark_stages.records_read(task) for task in tasks]
    durations = [task["duration"] for task in tasks]
    return {
        "tasks": len(tasks),
        "records_max": max(records),
        "records_median": round(statistics.median(records)),
        "records_max_to_median": round(spark_stages.ratio(records), 1),
        "ms_max": max(durations),
        "ms_median": round(statistics.median(durations)),
    }


@experiment(
    "dpc4-report",
    "О4.1-О4.4",
    "Звіт дорівнює еталону; AQE skew join ділить гарячу партицію, broadcast обходиться без неї",
)
def report() -> dict[str, Any]:
    variants = {
        "broadcast": {"broadcast": True, "skew_join": False},
        "sort-merge": {"broadcast": False, "skew_join": False},
        "sort-merge + AQE skew join": {"broadcast": False, "skew_join": True},
    }
    runs, result = {}, {}
    for name, options in variants.items():
        runs[name] = refresh("large", **options)
        done = finished_report(runs[name])
        result[name] = {
            "rows_equal_to_reference": compare(done["rows"], "large"),
            "seconds": done["job"]["seconds"],
            **plan_of(runs[name]),
        }
    with history_server():
        for name in ("sort-merge", "sort-merge + AQE skew join"):
            result[name]["join_stage"] = join_stage(runs[name])

    plain, split = result["sort-merge"], result["sort-merge + AQE skew join"]
    joins = [variant["join"] for variant in result.values()]
    check(joins == ["BroadcastHashJoin", "SortMergeJoin", "SortMergeJoin(skew=true)"], str(joins))
    check(all(variant["partial_aggregation"] for variant in result.values()), "partial aggregation")
    check(
        plain["join_stage"]["records_max"] > 2 * split["join_stage"]["records_max"],
        "the hot partition is not split",
    )
    return result


@experiment(
    "dpc4-worker-crash", "О4.5", "Spark worker гине під час звіту: задачі повторюються, результат той самий"
)
def worker_crash() -> dict[str, Any]:
    run = refresh("large", broadcast=False, skew_join=False)

    def working_executors() -> dict[str, Any] | None:
        """Both executors have finished some tasks and the job still has a running stage."""
        apps = http("GET", f"{DRIVER_UI}/applications", timeout=2).body
        if not isinstance(apps, list) or run not in apps[0]["name"]:
            return None
        base = f"{DRIVER_UI}/applications/{apps[0]['id']}"
        executors = http("GET", f"{base}/executors", timeout=2).body
        if not isinstance(executors, list):
            return None
        busy = [e for e in executors if e["id"] != "driver" and e["completedTasks"] and e["activeTasks"]]
        return busy if len(busy) == 2 else None

    wait_for(working_executors, 90, "both executors at work", pause_s=0.05)
    compose("kill", "spark-worker-1")
    try:
        done = finished_report(run)
        rows = compare(done["rows"], "large")
        with history_server():
            app = application(run)
            executors = spark_stages.get(HISTORY, f"/applications/{app}/allexecutors")
            stages = spark_stages.get(HISTORY, f"/applications/{app}/stages")
    finally:
        compose("up", "-d", "--no-deps", "spark-worker-1")
    lost = [e for e in executors if e["id"] != "driver" and e.get("removeReason")]
    check(bool(lost), "no executor was lost during the report, nothing is proved")
    return {
        "rows_equal_to_reference": rows,
        "seconds": done["job"]["seconds"],
        "lost_executors": len(lost),
        "failed_or_killed_tasks": sum(s["numFailedTasks"] + s["numKilledTasks"] for s in stages),
        "repeated_stage_attempts": sum(s["attemptId"] > 0 for s in stages),
    }


# ---------- lab 5

BATCH_EVENTS = 500  # 25 minutes of event time: the watermark moves in small steps

PYTHON_SPLIT = """
import sys
lines = open(sys.argv[1], encoding="utf-8").read().splitlines()
assert '"tick"' in lines[-1]
open(sys.argv[2] + ".events", "w", encoding="utf-8").write("\\n".join(lines[:-1]) + "\\n")
open(sys.argv[2] + ".tick", "w", encoding="utf-8").write(lines[-1] + "\\n")
"""


class Topic:
    """A topic of one partition with its own streams; everything is removed at the end."""

    def __init__(self, scenario: str) -> None:
        self.name = f"exp-{uuid.uuid4().hex[:8]}"
        self.file = f"/data/events/{self.name}"
        self._streams: set[str] = set()
        self._panels: set[str] = set()
        self._scenario = scenario

    def __enter__(self) -> Topic:
        self._kafka("--create", "--partitions", "1", "--replication-factor", "1")
        self.api("python", "-c", PYTHON_SPLIT, f"/data/events/{self._scenario}.jsonl", self.file)
        return self

    def __exit__(self, *_: object) -> None:
        for name in list(self._streams):
            self.kill(name)
        self._kafka("--delete")
        for panel in self._panels:
            sql(f"DELETE FROM panel_window WHERE panel = '{panel}'")
        self.api("sh", "-c", f"rm -rf {self.file}.events {self.file}.tick /data/checkpoints/{self.name}-*")

    def _kafka(self, *args: str) -> None:
        compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "localhost:9092", "--topic", self.name, *args)  # fmt: skip

    @staticmethod
    def api(*args: str) -> str:
        return compose("exec", "-T", "api", *args)

    def send(self, part: str) -> None:
        self.api("python", "-m", "hotels", "replay_events", f"{self.file}.{part}", "--topic", self.name)

    def send_broken(self) -> None:
        """A check-in without a hotel, one without an id, one with a broken time and a text."""
        moment = "2026-06-01T00:10:00Z"
        event = {"event_id": "broken", "hotel_id": "lviv", "kind": "check_in", "event_time": moment}
        broken = [{**event, "hotel_id": None}, {**event, "event_id": None}, {**event, "event_time": "soon"}]
        lines = [json.dumps(row) for row in broken] + ["not json"]
        compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
                "--bootstrap-server", "localhost:9092", "--topic", self.name,
                stdin="\n".join(lines) + "\n")  # fmt: skip

    def start(self, watermark: int, instance: int = 1) -> str:
        """The panel and the checkpoint depend on the watermark only: a second instance resumes the first."""
        panel = f"{self.name}-{watermark}"
        container = f"hotels-{panel}-{instance}"
        settings = {"EVENTS_TOPIC": self.name, "PANEL": panel, "CHECKPOINT": f"/data/checkpoints/{panel}",
                    "WATERMARK_MINUTES": watermark, "MAX_OFFSETS_PER_TRIGGER": BATCH_EVENTS,
                    "TRIGGER": "0 seconds"}  # fmt: skip
        env = [part for name, value in settings.items() for part in ("-e", f"{name}={value}")]
        compose("run", "-d", "--rm", "--no-deps", "--name", container, *env, "stream")
        self._streams.add(container)
        self._panels.add(panel)
        return panel

    def kill(self, container: str) -> None:
        subprocess.run(["docker", "kill", container], capture_output=True)
        self._streams.discard(container)

    def batch(self, watermark: int) -> dict[tuple[str, str], int]:
        windows = dpc("GET", f"/v1/panel/batch?topic={self.name}&watermark_minutes={watermark}").body[
            "windows"
        ]
        return {(w["hotel_id"], w["window_start"]): w["check_ins"] for w in windows}


def windows(panel: str) -> dict[tuple[str, str], int]:
    rows = dpc("GET", f"/v1/panel?panel={panel}").body["windows"]
    return {(w["hotel_id"], w["window_start"]): w["check_ins"] for w in rows}


def last_window(found: dict[tuple[str, str], int]) -> str:
    return max(start for _, start in found)


def settled(panel: str, quiet_s: float = 9) -> dict[tuple[str, str], int]:
    """The panel after several triggers without a new window."""
    state: dict[str, Any] = {"windows": None, "since": time.monotonic()}

    def quiet() -> dict[tuple[str, str], int] | None:
        found = windows(panel)
        if found != state["windows"]:
            state.update(windows=found, since=time.monotonic())
        return found if found and time.monotonic() - state["since"] > quiet_s else None

    return wait_for(quiet, 180, f"panel {panel}", pause_s=0.5)


@experiment(
    "dpc5-recovery",
    "О5.1 О5.2 О5.4 О5.5",
    "Потік після kill продовжує з checkpoint, повтори не рахує й збігається з пакетним розрахунком",
)
def recovery() -> dict[str, Any]:
    with Topic("normal") as topic:
        topic.send_broken()  # must neither stop the stream nor be counted
        topic.send("events")
        panel = topic.start(20)
        wait_for(lambda: len(windows(panel)) >= 20, 120, "first windows")
        topic.kill(f"hotels-{panel}-1")
        last_batch = int(sql(f"SELECT max(batch_id) FROM panel_window WHERE panel = '{panel}'")[0][0])
        kept = windows(panel)

        topic.start(20, instance=2)
        newer = f"SELECT min(batch_id) FROM panel_window WHERE panel = '{panel}' AND batch_id > {last_batch}"
        resumed = int(wait_for(lambda: sql(newer)[0][0], 90, "windows after the restart"))
        before_tick = settled(panel)
        check(all(before_tick[key] == count for key, count in kept.items()), "a closed window has changed")

        # The last windows are complete but open: only a later event moves the watermark past them.
        topic.send("tick")
        wait_for(
            lambda: last_window(windows(panel)) > last_window(before_tick), 60, "windows closed by the tick"
        )
        after_tick = settled(panel)
        expected = topic.batch(20)
        check(after_tick == expected, f"stream {sum(after_tick.values())}, batch {sum(expected.values())}")

        sent = json.loads(
            topic.api("python", "-c",
                "import sys, json; rows = [json.loads(line) for line in open(sys.argv[1])];"
                "print(json.dumps([sum(r['kind'] == 'check_in' for r in rows),"
                "len({r['event_id'] for r in rows if r['kind'] == 'check_in'})]))",
                f"{topic.file}.events")
        )  # fmt: skip
    check(sent[0] > sent[1], "the sequence has no duplicates")
    check(sum(after_tick.values()) == sent[1], "every check-in counts once")
    return {
        "check_ins_sent": sent[0],
        "check_ins_unique": sent[1],
        "check_ins_counted": sum(after_tick.values()),
        "windows_before_kill": len(kept),
        "last_batch_before_kill": last_batch,
        "first_batch_with_windows_after_resume": resumed,
        "windows_before_tick": len(before_tick),
        "windows_after_tick": len(after_tick),
        "last_window_before_tick": last_window(before_tick),
        "last_window_after_tick": last_window(after_tick),
        "broken_events_skipped": 4,
        "equal_to_batch": True,
    }


@experiment("dpc5-watermark", "О5.3", "Менший watermark закриває вікна раніше, але губить запізнілі події")
def watermark() -> dict[str, Any]:
    with Topic("very-late") as topic:
        topic.send("events")
        topic.send("tick")
        panels = {minutes: topic.start(minutes) for minutes in (5, 60)}
        found = {minutes: settled(panel) for minutes, panel in panels.items()}
        everything = topic.batch(60)
        # Every micro-batch reads BATCH_EVENTS events in the same order, so batch numbers are comparable.
        closed_at = {
            minutes: {
                (hotel, start): int(batch)
                for hotel, start, batch in sql(
                    f"SELECT hotel_id, window_start, batch_id FROM panel_window WHERE panel = '{panel}'"
                )
            }
            for minutes, panel in panels.items()
        }
    check(found[60] == everything, "watermark 60 min must keep everything")
    lost = sum(everything.values()) - sum(found[5].values())
    check(lost > 0, "nothing was lost with 5 minutes")
    later = [closed_at[60][key] - closed_at[5][key] for key in closed_at[5]]
    check(statistics.mean(later) > 0, "windows are not closed earlier")
    return {
        "check_ins": sum(everything.values()),
        "watermark_5_min": {"counted": sum(found[5].values()), "lost": lost,
                            "lost_percent": round(100 * lost / sum(everything.values()), 2)},
        "watermark_60_min": {"counted": sum(found[60].values()), "lost": 0},
        "windows_closed_later_by_batches_mean": round(statistics.mean(later), 2),
        "minutes_of_event_time_in_a_batch": BATCH_EVENTS // 20,
    }  # fmt: skip
