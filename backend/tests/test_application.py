"""Use-case logic that does not need the database."""

import asyncio
import json
from pathlib import Path
from uuid import uuid4

import pytest

from hotels.application.dpc import integration
from hotels.application.dpc.channel_queue import AdmissionQueue, QueueIsFull, WorkerPool
from hotels.application.shared.idempotency import fingerprint
from hotels.application.shared.percentiles import percentiles
from hotels.application.web.prepayments import PrepaymentRequest
from hotels.domain.integration import IntegrationTask, split
from hotels.presentation.web import cursor
from hotels.presentation.web.schemas import BookingCreate


@pytest.mark.parametrize(("n", "parts"), [(10, 3), (3, 8), (1, 1), (1_000_003, 4)])
def test_split_covers_every_step_once(n: int, parts: int) -> None:
    ranges = split(n, parts)
    assert [i for part in ranges for i in part] == list(range(n))
    assert max(map(len, ranges)) - min(map(len, ranges)) <= 1


@pytest.mark.parametrize("method", ["midpoint", "trapezoid", "simpson"])
@pytest.mark.parametrize("workers", [1, 3])
def test_error_is_within_the_bound(method: str, workers: int) -> None:
    result = integration.integrate(IntegrationTask(0, 100, 300, workers, method))
    assert result["error"] <= result["error_bound"] * 1.001 + 1e-9


@pytest.mark.parametrize("mode", ["local", "lock"])
def test_protected_modes_agree(mode: str) -> None:
    result = integration.integrate(IntegrationTask(0, 100, 50_000, 4, mode=mode))
    assert result["relative_error"] < 1e-6


def test_queue_counts_reserved_places() -> None:
    queue = AdmissionQueue(2)
    queue.reserve()
    queue.reserve()
    with pytest.raises(QueueIsFull):
        queue.reserve()
    queue.release()
    queue.reserve()


def test_pool_runs_exactly_size_handlers_at_once() -> None:
    async def scenario() -> tuple[int, int]:
        queue, running, peak, done = AdmissionQueue(20), 0, 0, 0
        finished = asyncio.Event()

        async def process(_: str) -> None:
            nonlocal running, peak, done
            running += 1
            peak = max(peak, running)
            await asyncio.sleep(0.01)
            running -= 1
            done += 1
            if done == 12:
                finished.set()

        pool = WorkerPool(queue, 3, process)
        for number in range(12):
            queue.reserve()
            queue.put_reserved(str(number))
        pool.start()
        await asyncio.wait_for(finished.wait(), 5)
        await pool.stop()
        return peak, done

    assert asyncio.run(scenario()) == (3, 12)


def test_percentiles_of_an_empty_sample() -> None:
    assert percentiles([])["p95"] is None


def test_fingerprint_ignores_the_order_but_not_the_values() -> None:
    assert fingerprint({"a": 1, "b": 2}) == fingerprint({"b": 2, "a": 1})
    assert fingerprint({"a": 1}) != fingerprint({"a": 2})


def test_print_covers_only_the_fields_that_were_sent() -> None:
    """Otherwise a new optional field would turn repeats of the old client into "key reused"."""
    body = BookingCreate.model_validate({"room_type_id": "t", "check_in": "2028-02-28", "nights": 1})
    assert set(body.model_dump(mode="json", exclude_unset=True)) == {"room_type_id", "check_in", "nights"}


@pytest.mark.parametrize("damaged", ["", "bad!", "e30=", "WyJ4IiwieSJd"])
def test_damaged_cursor_is_refused(damaged: str) -> None:
    with pytest.raises(cursor.Problem) as problem:
        cursor.decode(damaged)
    assert problem.value.status == 400


def test_event_of_version_1_is_still_read() -> None:
    event = json.loads(Path("/contracts/compat/prepayment-requested-v1.json").read_text(encoding="utf-8"))
    assert event["schema_version"] == 1
    request = PrepaymentRequest.from_payload(event["payload"])
    assert (request.packages, request.description) == ((), "Передоплата бронювання")


def test_event_of_version_2_carries_the_packages() -> None:
    payload = {"operation_id": str(uuid4()), "amount_minor": 1, "currency": "UAH", "packages": ["Сніданок"]}
    assert PrepaymentRequest.from_payload(payload).description == "Передоплата бронювання, Сніданок"
