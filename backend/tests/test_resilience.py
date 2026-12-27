"""Partial failures: a dependency is down for a while, an event is broken, a client is stuck."""

import asyncio
import inspect
import itertools
import json
import threading
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import httpx
import psycopg
import pytest
from aiokafka.errors import KafkaConnectionError
from fastapi import FastAPI

from hotels.application.dpc import channel_bookings, integration, stay_panel
from hotels.application.web import room_ready
from hotels.config import settings
from hotels.domain.errors import InvalidRequest
from hotels.domain.integration import IntegrationTask
from hotels.infrastructure import effect_receiver, kafka, payment_gateway
from hotels.infrastructure.errors import DependencyUnavailable
from hotels.presentation.common import problems
from hotels.presentation.dpc import compute, dependencies
from hotels.presentation.gateway import hub as gateway
from hotels.processes import dpc_api, worker

type Answer = Callable[[httpx.Request], httpx.Response]


def replies(*statuses: int, body: dict | None = None) -> tuple[Answer, list]:
    """Answers with the statuses in turn; the last one repeats."""
    seen: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(statuses[min(len(seen), len(statuses)) - 1], json=body or {})

    return answer, seen


@asynccontextmanager
async def no_database() -> AsyncIterator[None]:
    yield None


class TestEffectDelivery:
    @pytest.fixture(autouse=True)
    def no_pauses(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(effect_receiver.time, "sleep", lambda _: None)

    def send(self, *statuses: int) -> tuple[str, list]:
        answer, seen = replies(*statuses, body={"decision": "confirmed"})
        with httpx.Client(transport=httpx.MockTransport(answer)) as client:
            return effect_receiver.send_effect(client, "r-1"), seen

    def test_temporary_503_is_repeated(self) -> None:
        decision, seen = self.send(503, 503, 200)
        assert (decision, len(seen)) == ("confirmed", 3)

    def test_409_is_final(self) -> None:
        with pytest.raises(httpx.HTTPStatusError):
            self.send(409, 200)

    def test_long_outage_ends_with_an_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(effect_receiver, "RETRY_FOR_S", 0)
        with pytest.raises(effect_receiver.ReceiverUnavailable, match="HTTP 503"):
            self.send(503)


def test_failed_state_is_saved_after_the_database_returns(monkeypatch: pytest.MonkeyPatch) -> None:
    saved, outages = [], [psycopg.OperationalError("down"), psycopg.OperationalError("down")]

    async def get(*_: Any, **__: Any) -> dict:
        if outages:
            raise outages.pop()
        return {"state": "processing"}

    async def finish(_: Any, *args: Any) -> None:
        saved.append(args)

    monkeypatch.setattr(channel_bookings, "db", SimpleNamespace(transaction=no_database))
    monkeypatch.setattr(channel_bookings, "channel_requests", SimpleNamespace(get=get, finish=finish))
    monkeypatch.setattr(channel_bookings, "MAX_PAUSE_S", 0)

    async def scenario() -> None:
        service = channel_bookings.ChannelBookings(channel_bookings.LocalExecutor())
        await service._fail("r-1", "ReceiverUnavailable")

    asyncio.run(scenario())
    assert saved == [("r-1", "failed", "ReceiverUnavailable")]


class TestPaymentGateway:
    def charge(self, status: int) -> payment_gateway.ChargeResult:
        async def scenario() -> payment_gateway.ChargeResult:
            transport = httpx.MockTransport(replies(status)[0])
            async with httpx.AsyncClient(transport=transport) as client:
                return await payment_gateway.charge(client, "key", 100, "UAH", "text")

        return asyncio.run(scenario())

    @pytest.mark.parametrize("status", [400, 404, 422])
    def test_permanent_4xx_is_a_refusal(self, status: int) -> None:
        assert self.charge(status).accepted is False

    @pytest.mark.parametrize("status", [408, 409, 425, 429, 500, 503])
    def test_temporary_answers_are_repeated(self, status: int) -> None:
        with pytest.raises(payment_gateway.GatewayUnavailable):
            self.charge(status)


class TestEventHandler:
    def handle(self, monkeypatch: pytest.MonkeyPatch, error: Exception) -> int:
        """How many times an event whose handling always fails was tried."""
        attempts = 0

        async def fail(*_: Any) -> None:
            nonlocal attempts
            attempts += 1
            raise error

        async def no_pause(*_: Any) -> None: ...

        monkeypatch.setattr(worker.room_ready, "handle", fail)
        monkeypatch.setattr(worker, "sleep_or_stop", no_pause)
        event = json.dumps({"id": str(uuid4()), "type": "room.ready", "payload": {}}).encode()
        record = SimpleNamespace(value=event, topic="domain-events", partition=0, offset=7)

        async def scenario() -> None:
            async with httpx.AsyncClient() as http:
                await worker.EventHandler(http, asyncio.Event()).handle(record)

        try:
            asyncio.run(scenario())
        finally:
            self.attempts = attempts
        return attempts

    def test_event_that_always_fails_is_set_aside(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert self.handle(monkeypatch, KeyError("booking_id")) == worker.MAX_ATTEMPTS
        last = json.loads(capsys.readouterr().out.splitlines()[-1])
        assert (last["event"], last["partition"], last["offset"]) == ("event.set_aside", 0, 7)

    def test_outage_of_the_database_is_not_counted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        with pytest.raises(psycopg.OperationalError):
            self.handle(monkeypatch, psycopg.OperationalError("down"))
        assert self.attempts == 1


@pytest.mark.parametrize(("status", "notified"), [("confirmed", 1), ("cancelled", 0)])
def test_room_ready_only_for_a_confirmed_booking(
    monkeypatch: pytest.MonkeyPatch, status: str, notified: int
) -> None:
    sent = []

    async def mark_processed(*_: Any) -> bool:
        return True

    async def get_for_update(*_: Any) -> dict:
        return {"status": status, "user_id": "guest1"}

    async def notify(*args: Any) -> None:
        sent.append(args)

    monkeypatch.setattr(room_ready, "db", SimpleNamespace(transaction=no_database))
    monkeypatch.setattr(room_ready, "processed_messages", SimpleNamespace(mark_processed=mark_processed))
    monkeypatch.setattr(room_ready, "bookings", SimpleNamespace(get_for_update=get_for_update))
    monkeypatch.setattr(room_ready, "notify", notify)
    asyncio.run(room_ready.handle(uuid4(), {"booking_id": str(uuid4())}))
    assert len(sent) == notified


class Socket:
    """A WebSocket whose client stays connected; a stuck one never finishes a send."""

    def __init__(self, stuck: bool = False) -> None:
        self.stuck, self.sent = stuck, []

    async def send_json(self, frame: dict) -> None:
        if self.stuck:
            await asyncio.Event().wait()
        self.sent.append(frame)

    async def receive(self) -> dict:
        await asyncio.Event().wait()
        return {}


class TestGateway:
    def test_stuck_client_delays_nobody_and_is_dropped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(gateway, "SEND_TIMEOUT_S", 0.05)

        async def scenario() -> tuple[int | None, list]:
            hub, healthy = gateway.Hub(), Socket()
            stuck = gateway.Connection("u", uuid4(), Socket(stuck=True))
            other = gateway.Connection("u", uuid4(), healthy)
            hub.add(stuck)
            hub.add(other)
            serving = asyncio.create_task(other.serve(60))
            assert hub.deliver("u", {"position": 1}) == 2  # not a coroutine: it cannot wait
            code = await asyncio.wait_for(stuck.serve(60), 1)
            other.end(gateway.SESSION_CLOSED)
            assert await serving == gateway.SESSION_CLOSED
            return code, healthy.sent

        assert asyncio.run(scenario()) == (gateway.SERVICE_RESTART, [{"position": 1}])

    def test_overflow_drops_the_connection(self) -> None:
        async def scenario() -> int | None:
            connection = gateway.Connection("u", uuid4(), Socket(stuck=True))
            for position in range(gateway.QUEUE_SIZE + 1):
                connection.send({"position": position})
            return await asyncio.wait_for(connection.serve(60), 1)

        assert asyncio.run(scenario()) == gateway.SERVICE_RESTART

    def test_end_of_the_session_closes_the_connection(self) -> None:
        async def scenario() -> int | None:
            return await gateway.Connection("u", uuid4(), Socket()).serve(0)

        assert asyncio.run(scenario()) == gateway.SESSION_CLOSED


def test_extra_computations_are_refused_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    release, entered = threading.Event(), threading.Semaphore(0)

    def slow(_: IntegrationTask) -> float:
        entered.release()
        release.wait(10)
        return 1.0

    monkeypatch.setattr(integration.compute_processes, "compute_sum", slow)
    app = FastAPI()
    problems.install(app)
    app.include_router(compute.router)
    task = {"a": 0, "b": 1, "n": 10, "workers": 1}

    async def scenario() -> list[int]:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app),
            base_url="http://api",
            headers={"Authorization": f"Bearer {settings.api_token}"},
        ) as client:
            sent = [asyncio.create_task(client.post("/v1/compute", json=task)) for _ in range(10)]
            refused = [await reply for reply in itertools.islice(asyncio.as_completed(sent, timeout=5), 6)]
            assert entered.acquire(timeout=5)
            release.set()
            accepted = [reply for reply in await asyncio.gather(*sent) if reply not in refused]
        return [reply.status_code for reply in refused + accepted]

    assert asyncio.run(scenario()) == [429] * 6 + [200] * 4  # one computes, three wait


@pytest.mark.parametrize("chunked", [False, True])
@pytest.mark.parametrize(("extra", "status"), [(0, 422), (1, 413)])
def test_body_of_the_dpc_api_is_limited(chunked: bool, extra: int, status: int) -> None:
    empty = b'{"a": ""}'
    body = empty.replace(b'""', b'"%b"' % (b"x" * (dpc_api.MAX_BODY_BYTES - len(empty) + extra)))

    async def chunks() -> AsyncIterator[bytes]:  # the length is not declared in advance
        for start in range(0, len(body), 10_000):
            yield body[start : start + 10_000]

    async def scenario() -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(dpc_api.app),
            base_url="http://api",
            headers={"Authorization": f"Bearer {settings.api_token}", "Content-Type": "application/json"},
        ) as client:
            return await client.post("/v1/compute", content=chunks() if chunked else body)

    reply = asyncio.run(scenario())
    assert reply.status_code == status
    assert reply.headers["content-type"] == problems.MEDIA_TYPE
    assert "x-request-id" in reply.headers
    if status == 413:
        assert reply.json()["type"].endswith("body-too-large")


def test_channel_bookings_need_no_thread() -> None:
    assert inspect.iscoroutinefunction(dependencies.get_channel_bookings)


class TestBatchPanel:
    CHECK_IN = {  # noqa: RUF012
        "event_id": "1", "hotel_id": "h", "kind": "check_in", "event_time": "2026-06-01T00:10:00Z",
    }  # fmt: skip
    TICK = {  # noqa: RUF012
        "event_id": "t", "hotel_id": "h", "kind": "tick", "event_time": "2026-06-01T05:00:00Z",
    }  # fmt: skip

    def windows(self, monkeypatch: pytest.MonkeyPatch, *stored: Any) -> list[dict]:
        async def read_topic(_: str) -> list:
            return list(stored)

        monkeypatch.setattr(stay_panel, "kafka", SimpleNamespace(read_topic=read_topic))
        return asyncio.run(stay_panel.compute_batch_windows("t", 0))

    @pytest.mark.parametrize(
        "broken",
        [
            None,
            "text",
            {**CHECK_IN, "event_id": None},
            {**CHECK_IN, "hotel_id": None},
            {**CHECK_IN, "event_time": "soon"},
            {"kind": "check_in"},
        ],
    )
    def test_incomplete_events_are_skipped(self, monkeypatch: pytest.MonkeyPatch, broken: Any) -> None:
        windows = self.windows(monkeypatch, broken, self.CHECK_IN, self.TICK)
        assert [window["check_ins"] for window in windows] == [1]

    def test_topic_of_other_events_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        with pytest.raises(InvalidRequest):
            self.windows(monkeypatch, {"id": "1", "type": "booking.created", "payload": {}})

    def test_empty_topic_has_no_windows(self, monkeypatch: pytest.MonkeyPatch) -> None:
        assert self.windows(monkeypatch) == []

    def test_outage_of_kafka_is_temporary(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def down(_: str) -> list:
            raise KafkaConnectionError

        monkeypatch.setattr(kafka, "_read_topic", down)
        with pytest.raises(DependencyUnavailable):
            asyncio.run(kafka.read_topic("t"))
