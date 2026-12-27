"""Rules that only PostgreSQL can keep: locks, constraints, skipped rows."""

import asyncio
import os
from collections.abc import Awaitable, Callable, Iterator
from datetime import date, timedelta
from typing import Any
from uuid import UUID, uuid4, uuid7

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from hotels.application.dpc import channel_effects, room_allocation
from hotels.application.shared import cleanup
from hotels.application.shared.idempotency import KeyInProgress, Reply, run_once
from hotels.application.web import bookings, prepayments
from hotels.application.web.notifications import notify
from hotels.config import settings
from hotels.domain.errors import Conflict, InvalidRequest, StaleGeneration
from hotels.domain.stay import Stay
from hotels.infrastructure import db
from hotels.infrastructure.repositories import channel_requests, notifications, outbox, processed_messages

TEMPLATE_URL = os.environ.get("TEST_DATABASE_URL", "")
pytestmark = pytest.mark.skipif(not TEMPLATE_URL, reason="TEST_DATABASE_URL is not set")

GUEST = "u-guest1"
ONE_ROOM = "kyiv-suite"
DAY = date(2028, 3, 10)

type Run = Callable[[Callable[[], Awaitable[None]]], None]


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch) -> Iterator[Run]:
    """Runs a scenario on a fresh copy of the migrated database."""
    name = f"test_{uuid4().hex}"
    admin_url = make_conninfo(TEMPLATE_URL, dbname="postgres")
    template = psycopg.conninfo.conninfo_to_dict(TEMPLATE_URL)["dbname"]
    monkeypatch.setattr(settings, "database_url", make_conninfo(TEMPLATE_URL, dbname=name))

    async def in_pool(scenario: Callable[[], Awaitable[None]]) -> None:
        await db.open_pool()
        try:
            await scenario()
        finally:
            await db.close_pool()

    with psycopg.connect(admin_url, autocommit=True) as admin:
        copy = sql.SQL("CREATE DATABASE {} TEMPLATE {}")
        admin.execute(copy.format(sql.Identifier(name), sql.Identifier(template)))
        try:
            yield lambda scenario: asyncio.run(in_pool(scenario))
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


async def fetch(query: str, *params: Any) -> list[tuple]:
    async with db.connection() as conn:
        return [tuple(row.values()) for row in await (await conn.execute(query, params)).fetchall()]


async def execute(query: str, *params: Any) -> None:
    async with db.connection() as conn:
        await conn.execute(query, params)


async def available(room_type_id: str, first: date = DAY, nights: int = 1) -> list[int]:
    rows = await fetch(
        """
        SELECT available FROM room_night
        WHERE room_type_id = %s AND night >= %s AND night < %s ORDER BY night
        """,
        room_type_id, first, first + timedelta(days=nights),
    )  # fmt: skip
    return [row[0] for row in rows]


async def hold(room_type_id: str = ONE_ROOM, first: date = DAY, nights: int = 1) -> UUID:
    async with db.transaction() as conn:
        booking = await bookings.hold(conn, GUEST, room_type_id, Stay(first, nights), None)
    return booking["id"]


async def confirmed(request_id: str, room_type_id: str = "sandbox-fence") -> UUID:
    async with db.transaction() as conn:
        await channel_requests.insert(conn, request_id, room_type_id, Stay(DAY, 1))
    return (await channel_effects.accept(request_id)).booking_id


class TestNights:
    def test_last_room_is_sold_once(self, run: Run) -> None:
        async def scenario() -> None:
            """The stays overlap and start on different days, so the order of the locks matters too."""
            stays = [hold(first=DAY + timedelta(days=i % 3), nights=3) for i in range(8)]
            results = await asyncio.gather(*stays, return_exceptions=True)
            assert sum(isinstance(r, UUID) for r in results) == 1, results
            assert sum(isinstance(r, Conflict) for r in results) == 7, results
            assert await fetch("SELECT count(*) FROM booking") == [(1,)]
            assert sorted(await available(ONE_ROOM, nights=5)) == [0, 0, 0, 1, 1]

        run(scenario)

    def test_refusal_changes_nothing(self, run: Run) -> None:
        async def scenario() -> None:
            await hold(first=DAY + timedelta(days=1))
            before = await fetch("SELECT count(*) FROM outbox")
            with pytest.raises(Conflict):
                await hold(nights=2)
            assert await available(ONE_ROOM, nights=2) == [1, 0]
            assert await fetch("SELECT count(*) FROM outbox") == before

        run(scenario)

    def test_repeated_cancellation_returns_the_nights_once(self, run: Run) -> None:
        async def scenario() -> None:
            booking_id = await hold("lviv-attic")
            await asyncio.gather(*[bookings.cancel(GUEST, booking_id) for _ in range(4)])
            assert await available("lviv-attic") == [3]

        run(scenario)


class TestHolds:
    def test_overdue_hold_expires_once(self, run: Run) -> None:
        async def scenario() -> None:
            await hold()
            await execute("UPDATE booking SET expires_at = now() - interval '1 minute'")
            expired = await asyncio.gather(*[bookings.expire_next_hold() for _ in range(4)])
            assert sorted(expired) == [False, False, False, True]
            assert await available(ONE_ROOM) == [1]

        run(scenario)

    def test_hold_with_an_open_prepayment_waits(self, run: Run) -> None:
        async def scenario() -> None:
            booking_id = await hold()
            async with db.transaction() as conn:
                await prepayments.start(conn, GUEST, booking_id)
            await execute("UPDATE booking SET expires_at = now() - interval '1 minute'")
            assert not await bookings.expire_next_hold()
            assert await available(ONE_ROOM) == [0]

        run(scenario)


class TestIdempotency:
    @staticmethod
    async def send(body: dict, key: str = "key-00001", nights: int = 1) -> Reply:
        async def action(conn: db.Connection) -> Reply:
            booking = await bookings.hold(conn, GUEST, "lviv-attic", Stay(DAY, nights), None)
            return Reply(201, {"id": str(booking["id"])}, f"/v1/bookings/{booking['id']}")

        return await run_once(GUEST, "create-booking", key, body, action)

    def test_simultaneous_repeats_make_one_booking(self, run: Run) -> None:
        async def scenario() -> None:
            results = await asyncio.gather(*[self.send({"n": 1}) for _ in range(6)], return_exceptions=True)
            replies = [r for r in results if isinstance(r, Reply)]
            assert len({r.location for r in replies}) == 1
            assert [r.replayed for r in replies].count(False) == 1
            assert all(isinstance(r, Reply | KeyInProgress) for r in results), results
            assert await fetch("SELECT count(*) FROM booking") == [(1,)]
            assert (await self.send({"n": 1})).replayed

        run(scenario)

    def test_key_with_another_body_is_refused(self, run: Run) -> None:
        async def scenario() -> None:
            await self.send({"n": 1})
            with pytest.raises(InvalidRequest):
                await self.send({"n": 2})

        run(scenario)

    def test_refusal_frees_the_key(self, run: Run) -> None:
        async def scenario() -> None:
            await execute("UPDATE room_night SET closed = true WHERE night = %s", DAY)
            with pytest.raises(Conflict):
                await self.send({"n": 1})
            await execute("UPDATE room_night SET closed = false WHERE night = %s", DAY)
            assert not (await self.send({"n": 1})).replayed

        run(scenario)

    def test_expired_key_is_used_again(self, run: Run) -> None:
        async def scenario() -> None:
            await self.send({"n": 1})
            await execute("UPDATE idempotency_key SET expires_at = now() - interval '1 minute'")
            assert not (await self.send({"n": 2})).replayed

        run(scenario)


class TestEvents:
    def test_two_publishers_take_different_events(self, run: Run) -> None:
        async def scenario() -> None:
            for day in range(3):
                await hold(first=DAY + timedelta(days=day))
            async with db.transaction() as first, db.transaction() as second:
                taken = [row["seq"] for row in await outbox.lock_unpublished(first, 1)]
                left = [row["seq"] for row in await outbox.lock_unpublished(second, 10)]
            assert (len(taken), len(left)) == (1, 2)
            assert taken[0] < min(left)

        run(scenario)

    def test_event_is_marked_once_per_handler(self, run: Run) -> None:
        async def scenario() -> None:
            event = uuid7()

            async def mark(handler: str) -> bool:
                async with db.transaction() as conn:
                    return await processed_messages.mark_processed(conn, handler, event)

            assert sorted(await asyncio.gather(*[mark("a") for _ in range(4)])) == [False, False, False, True]
            assert await mark("b")

        run(scenario)

    def test_positions_of_a_feed_have_no_gaps(self, run: Run) -> None:
        async def scenario() -> None:
            async def add(fail: bool) -> None:
                async with db.transaction() as conn:
                    await notify(conn, GUEST, "test", {})
                    if fail:
                        raise RuntimeError

            await asyncio.gather(*[add(i % 3 == 0) for i in range(9)], return_exceptions=True)
            async with db.connection() as conn:
                rows = await notifications.list_after(conn, GUEST, 0, 100)
            assert [row["position"] for row in rows] == [1, 2, 3, 4, 5, 6]

        run(scenario)

    def test_cleanup_keeps_what_is_needed(self, run: Run) -> None:
        async def scenario() -> None:
            for day in range(3):
                await hold(first=DAY + timedelta(days=day))
            old, fresh, unpublished = [row[0] for row in await fetch("SELECT seq FROM outbox ORDER BY seq")]
            await execute("UPDATE outbox SET published_at = now() - interval '2 days' WHERE seq = %s", old)
            await execute("UPDATE outbox SET published_at = now() WHERE seq = %s", fresh)
            for handler, days in (("old", 31), ("fresh", 29)):
                await execute(
                    "INSERT INTO processed_message VALUES (%s, %s, now() - %s)",
                    handler, uuid7(), timedelta(days=days),
                )  # fmt: skip
            assert await cleanup.delete_old_rows() == 2
            assert await fetch("SELECT seq FROM outbox ORDER BY seq") == [(fresh,), (unpublished,)]
            assert await fetch("SELECT handler FROM processed_message") == [("fresh",)]

        run(scenario)


def test_channel_effect_is_applied_once(run: Run) -> None:
    async def scenario() -> None:
        async with db.transaction() as conn:
            await channel_requests.insert(conn, "r-1", "lviv-attic", Stay(DAY, 1))
        decisions = await asyncio.gather(*[channel_effects.accept("r-1") for _ in range(5)])
        assert len(set(decisions)) == 1
        assert decisions[0].decision == "confirmed"
        assert await available("lviv-attic") == [2]

    run(scenario)


class TestRoomAllocation:
    def test_older_generation_cannot_write(self, run: Run) -> None:
        async def scenario() -> None:
            booking_id = await confirmed("r-1")
            await room_allocation.register("a", 5)
            await room_allocation.register("b", 6)
            with pytest.raises(StaleGeneration):
                await room_allocation.register("a", 5)
            with pytest.raises(StaleGeneration):
                await room_allocation.assign("a", 5, booking_id, "sandbox-fence-1")
            await room_allocation.assign("b", 6, booking_id, "sandbox-fence-1")

            history = await fetch(
                "SELECT operation, generation, accepted FROM allocation_history ORDER BY id"
            )
            assert history == [
                ("register", 5, True), ("register", 6, True), ("register", 5, False),
                ("assign", 5, False), ("assign", 6, True),
            ]  # fmt: skip
            assert (await room_allocation.check_history())["ok"]

        run(scenario)

    def test_room_has_one_guest_per_night(self, run: Run) -> None:
        async def scenario() -> None:
            await room_allocation.register("a", 1)
            guests = [await confirmed("r-1"), await confirmed("r-2")]
            results = await asyncio.gather(
                *[room_allocation.assign("a", 1, guest, "sandbox-fence-1") for guest in guests],
                return_exceptions=True,
            )
            assert [type(r) for r in results].count(Conflict) == 1, results
            assert await fetch("SELECT count(*) FROM room_assignment") == [(1,)]
            assert await fetch("SELECT count(*) FROM allocation_history WHERE NOT accepted") == [(1,)]

        run(scenario)


def test_pages_split_bookings_of_one_moment(run: Run) -> None:
    async def scenario() -> None:
        created = [await hold("lviv-standard") for _ in range(5)]
        await execute("UPDATE booking SET created_at = now()")
        seen, after = [], None
        while True:
            page, after = await bookings.list_page(GUEST, 2, after)
            seen += [booking["id"] for booking in page]
            if after is None:
                break
        assert seen == sorted(created, reverse=True)

    run(scenario)
