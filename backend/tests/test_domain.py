from datetime import UTC, date, datetime, timedelta

import pytest

from hotels.domain import occupancy
from hotels.domain.booking import BookingStatus, ensure_payable, ensure_transition
from hotels.domain.errors import Conflict, InvalidRequest
from hotels.domain.occupancy_report import Booking, compute_report
from hotels.domain.service_package import ServicePackage, order_packages
from hotels.domain.stay import NightOffer, Stay, ensure_not_past, quote_stay
from hotels.domain.stay_panel import StayEvent, count_check_ins

START = datetime(2026, 6, 1, tzinfo=UTC)


def offers(*nights: tuple[int, int]) -> list[NightOffer]:
    first = date(2028, 2, 28)
    return [
        NightOffer(first + timedelta(days=i), free, price, False) for i, (free, price) in enumerate(nights)
    ]


class TestStay:
    def test_night_of_departure_is_free(self) -> None:
        assert Stay(date(2028, 2, 28), 3).check_out == date(2028, 3, 2)  # 28, 29 February, 1 March
        assert Stay(date(2027, 2, 28), 3).check_out == date(2027, 3, 3)

    @pytest.mark.parametrize("nights", [0, 31])
    def test_length_is_limited(self, nights: int) -> None:
        with pytest.raises(InvalidRequest):
            Stay(date(2028, 1, 1), nights)

    def test_end_of_the_calendar_is_refused(self) -> None:
        with pytest.raises(InvalidRequest):
            Stay(date.max, 1)

    def test_total_is_the_sum_of_nights_and_prepayment_is_the_first(self) -> None:
        quote = quote_stay(Stay(date(2028, 2, 28), 3), offers((5, 100), (5, 120), (1, 150)))
        assert (quote.total_minor, quote.prepayment_minor) == (370, 100)

    def test_one_sold_out_night_refuses_the_stay(self) -> None:
        with pytest.raises(Conflict) as refusal:
            quote_stay(Stay(date(2028, 2, 28), 3), offers((5, 100), (0, 100), (5, 100)))
        assert refusal.value.detail == "2028-02-29"

    def test_missing_night_refuses_the_stay(self) -> None:
        with pytest.raises(Conflict):
            quote_stay(Stay(date(2028, 2, 28), 3), offers((5, 100), (5, 100)))

    def test_today_is_the_date_of_the_hotel(self) -> None:
        late_evening_utc = datetime(2026, 7, 1, 22, 30, tzinfo=UTC)  # already 2 July in Kyiv
        with pytest.raises(InvalidRequest):
            ensure_not_past(Stay(date(2026, 7, 1), 1), "Europe/Kyiv", late_evening_utc)
        ensure_not_past(Stay(date(2026, 7, 1), 1), "Europe/London", late_evening_utc)


class TestBooking:
    @pytest.mark.parametrize("current", ["expired", "cancelled"])
    @pytest.mark.parametrize("target", list(BookingStatus))
    def test_final_states(self, current: str, target: BookingStatus) -> None:
        with pytest.raises(Conflict):
            ensure_transition(current, target)

    def test_confirmed_can_only_be_cancelled(self) -> None:
        ensure_transition("confirmed", BookingStatus.CANCELLED)
        with pytest.raises(Conflict):
            ensure_transition("confirmed", BookingStatus.EXPIRED)

    def test_hold_is_payable_strictly_before_expiry(self) -> None:
        ensure_payable("held", START, START - timedelta(microseconds=1))
        with pytest.raises(Conflict):
            ensure_payable("held", START, START)


def test_package_is_ordered_per_night_or_once() -> None:
    breakfast, transfer = ServicePackage("b", "B", 100, True), ServicePackage("t", "T", 700, False)
    assert [line.quantity for line in order_packages([breakfast, transfer], nights=3)] == [3, 1]


class TestOccupancyModel:
    def test_reference_of_a_full_year(self) -> None:
        assert occupancy.room_nights(0, 365) == pytest.approx(0.6 * 1000 * 365)

    @pytest.mark.parametrize(("method", "gain"), [("midpoint", 4), ("trapezoid", 4), ("simpson", 16)])
    def test_doubling_n_reduces_the_bound(self, method: str, gain: int) -> None:
        bounds = [occupancy.error_bound(method, 0, 100, n) for n in (100, 200)]
        assert bounds[0] / bounds[1] == pytest.approx(gain)


def test_report_splits_a_stay_between_months() -> None:
    rows = compute_report(
        [Booking("h", date(2028, 2, 28), 3, 100), Booking("h", date(2028, 3, 1), 1, 400)], {"h": 2}
    )
    assert [(row["month"], row["room_nights"], row["revenue_minor"]) for row in rows] == [
        ("2028-02", 2, 200),
        ("2028-03", 2, 500),
    ]
    assert rows[1]["avg_price_minor"] == 250
    assert rows[0]["occupancy"] == pytest.approx(2 / (2 * 29))


class TestStayPanel:
    TICK = StayEvent("tick", "h", "tick", START + timedelta(hours=3))

    def count(self, *events: StayEvent, delay: int = 20) -> list[tuple[int, int]]:
        windows = count_check_ins([*events, self.TICK], timedelta(minutes=delay))
        return [((w.window_start - START).seconds // 3600, w.check_ins) for w in windows]

    def test_event_on_the_boundary_belongs_to_the_next_window(self) -> None:
        edge = START + timedelta(hours=1)
        before = StayEvent("1", "h", "check_in", edge - timedelta(milliseconds=1))
        assert self.count(before, StayEvent("2", "h", "check_in", edge)) == [(0, 1), (1, 1)]

    def test_repeats_and_check_outs_are_not_counted(self) -> None:
        event = StayEvent("1", "h", "check_in", START)
        assert self.count(event, event, StayEvent("2", "h", "check_out", START)) == [(0, 1)]

    def test_window_after_the_watermark_is_not_final(self) -> None:
        event = StayEvent("1", "h", "check_in", START + timedelta(hours=1, minutes=30))
        assert self.count(event) == [(1, 1)]
        assert self.count(event, delay=61) == []
