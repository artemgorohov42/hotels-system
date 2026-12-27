"""Labs 1-5 of the Web course."""

import json
import subprocess
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any

from lab import (
    APP_A,
    APP_B,
    CLIENT_ORIGIN,
    NGINX,
    ROOT,
    SIMULATOR,
    Guest,
    arm_fault,
    check,
    compose,
    experiment,
    free_stay,
    http,
    in_parallel,
    logs,
    new_key,
    night_state,
    nights_of,
    sql,
    wait_for,
    wait_healthy,
)


@experiment(
    "web1-contract", "О1.4 О1.5 О1.6", "Кожна помилка має свій код, список без пропусків, журнал без секретів"
)
def contract() -> dict[str, Any]:
    guest = Guest()
    stay = free_stay("kyiv-standard", 2)
    created = guest.book(stay)
    answers = {
        "created": created.status,
        "broken json": guest("POST", "/v1/bookings", b"{oops", Idempotency_Key=new_key()).status,
        "wrong field": guest.book({**stay, "nights": 0}).status,
        "unknown type": guest.book({**stay, "room_type_id": "no-such-type"}).status,
        "not on sale": guest.book({**stay, "check_in": "2040-01-01"}).status,
        "broken cursor": guest("GET", "/v1/bookings?cursor=bad!").status,
    }
    check(list(answers.values()) == [201, 400, 422, 404, 409, 400], str(answers))
    check(created.headers["location"].endswith(created.body["id"]), "Location of the new booking")

    # New rows appear while the pages are read: rows that existed before must come exactly once.
    ids = [guest.book(free_stay("kyiv-standard")).body["id"] for _ in range(5)]
    seen, cursor, pages = [], "", 0
    while pages == 0 or cursor:
        page = guest("GET", f"/v1/bookings?limit=2{f'&cursor={cursor}' if cursor else ''}").body
        seen += [item["id"] for item in page["items"]]
        cursor, pages = page["next_cursor"], pages + 1
        if pages < 4:
            guest.book(free_stay("kyiv-standard"))
    check(len(seen) == len(set(seen)) and set(ids) <= set(seen), "pages repeat or lose rows")

    lines = [line for app in ("app-a", "app-b") for line in logs(app, 60, "http.request")]
    fields = {"time", "instance", "request_id", "method", "route", "status", "duration_ms"}
    check(all(fields <= line.keys() for line in lines), "fields of the log line")
    text = json.dumps(lines)
    check(guest.token not in text and "guest-pass" not in text, "a secret in the log")
    return {"answers": answers, "pages": pages, "log_lines": len(lines)}


@experiment("web2-race", "О2.1", "Останній номер дістається одному гостю, ночі займаються всі або жодна")
def race() -> dict[str, Any]:
    rounds, outcomes = 10, []
    guests = [Guest("guest1"), Guest("guest2")]
    for _ in range(rounds):
        stay = free_stay("kyiv-suite", 3)
        # Overlapping stays of 3 and 2 nights compete for one room through both instances.
        shorter = {**stay, "check_in": nights_of(stay)[1], "nights": 2}
        replies = in_parallel(
            partial(guests[i % 2].book, [stay, shorter][i // 2 % 2], base=[APP_A, APP_B][i % 2])
            for i in range(20)
        )
        won = [reply for reply in replies if reply.status == 201]
        check(len(won) == 1, f"{len(won)} winners")
        check(Counter(r.status for r in replies)[409] == 19, "the others get 409")
        occupied = [1 - night_state("kyiv-suite", night)["available"] for night in nights_of(stay)]
        check(sum(occupied) == won[0].body["nights"], f"occupied nights {occupied}")
        outcomes.append(won[0].body["nights"])
    broken = sql(
        "SELECT count(*) FROM room_night n JOIN room_type t ON t.id = n.room_type_id WHERE n.available < 0"
    )
    return {
        "rounds": rounds,
        "requests": rounds * 20,
        "winners": rounds,
        "won_nights": outcomes,
        "broken": broken[0][0],
    }


@experiment("web2-idempotency", "О2.2", "Один ключ – одне бронювання")
def idempotency() -> dict[str, Any]:
    guest, key, stay = Guest(), new_key(), free_stay("kyiv-standard", 2)
    replies = in_parallel(lambda i=i: guest.book(stay, key, [APP_A, APP_B][i % 2]) for i in range(10))
    ids = {reply.body["id"] for reply in replies if reply.status == 201}
    in_progress = [reply for reply in replies if reply.problem == "key-in-progress"]
    check(len(ids) == 1, "one booking")
    check(all(reply.status in (201, 409) for reply in replies), "201 or 409")

    repeat = guest.book(stay, key)
    other_body = guest.book({**stay, "nights": 1}, key)
    no_key = guest("POST", "/v1/bookings", stay)
    check(repeat.status == 201 and repeat.body["id"] in ids, "a repeat returns the same booking")
    check((other_body.status, no_key.status) == (422, 400), "other body 422, no key 400")

    sql(f"UPDATE idempotency_key SET expires_at = now() - interval '1 minute' WHERE key = '{key}'")
    wait_for(
        lambda: sql(f"SELECT count(*) FROM idempotency_key WHERE key = '{key}'")[0] == ["0"], 20, "cleanup"
    )
    return {
        "simultaneous": len(replies),
        "created_or_same": len(replies) - len(in_progress),
        "409_in_progress": len(in_progress),
        "bookings": len(ids),
        "expired_key_deleted": True,
    }


@experiment(
    "web2-lost-response",
    "О2.3",
    "Відповідь втрачено після фіксації, повтор через інший екземпляр – той самий результат",
)
def lost_response() -> dict[str, Any]:
    guest, key, stay = Guest(), new_key(), free_stay("lviv-standard", 2)
    arm_fault("after_commit_before_response")
    lost = guest.book(stay, key, APP_A)
    check(lost.status == 0, f"the answer must be lost, got {lost.status}")
    repeat = guest.book(stay, key, APP_B)
    check(repeat.status == 201, f"repeat: {repeat.status}")
    booked = {night: night_state("lviv-standard", night)["booked"] for night in nights_of(stay)}
    check(set(booked.values()) == {1}, f"booked twice: {booked}")
    hits = logs("app-a", 30, "fault.hit")
    wait_healthy("app-a")
    return {"first": "connection closed", "repeat": repeat.status, "booked": booked, "fault_hits": len(hits)}


@experiment(
    "web3-access",
    "О3.1 О3.2 О3.3",
    "Чужий об'єкт – 404, функція персоналу – 403, чужий сайт нічого не змінює",
)
def access() -> dict[str, Any]:
    owner, stranger, staff = Guest("guest1"), Guest("guest2"), Guest("admin", "admin-pass")
    stay = free_stay("kyiv-standard")
    booking = owner.book(stay).body
    path = f"/v1/bookings/{booking['id']}"
    closing = {"from": stay["check_in"], "to": nights_of({**stay, "nights": 2})[1]}

    def count() -> str:
        return sql("SELECT count(*) FROM booking")[0][0]

    before = count()
    foreign = "http://localhost:8082"
    preflight = {"Access_Control_Request_Method": "POST", "Access_Control_Request_Headers": "idempotency-key"}
    answers = {
        "X-User-Id without a token": http("GET", f"{NGINX}/v1/me", X_User_Id="u-guest1").status,
        "foreign booking": stranger("GET", path).status,
        "foreign cancel": stranger("POST", f"{path}/cancel").status,
        "status in PATCH": owner("PATCH", path, {"status": "confirmed"}).status,
        "owner in PATCH": owner("PATCH", path, {"user_id": "u-guest2"}).status,
        "guest closes a room type": owner("POST", "/v1/room-types/kyiv-standard/close", closing).status,
        "foreign Origin": owner(
            "POST", "/v1/bookings", stay, Idempotency_Key=new_key(), Origin=foreign
        ).status,
        "cross-site form": owner(
            "POST", "/v1/bookings", stay, Idempotency_Key=new_key(), Sec_Fetch_Site="cross-site"
        ).status,
        "staff closes": staff(
            "POST", "/v1/room-types/warsaw-standard/close", {"from": "2028-12-30", "to": "2028-12-31"}
        ).status,
    }
    check(list(answers.values()) == [401, 404, 404, 422, 422, 403, 403, 403, 200], str(answers))
    check(count() == before, "a refused request has changed the data")

    allowed = {
        origin: http("OPTIONS", f"{NGINX}/v1/bookings", Origin=origin, **preflight).headers.get(
            "access-control-allow-origin"
        )
        for origin in (CLIENT_ORIGIN, foreign)
    }
    check(allowed == {CLIENT_ORIGIN: CLIENT_ORIGIN, foreign: None}, f"CORS {allowed}")

    second = Guest("guest1")
    second("POST", "/v1/auth/logout")
    check(second("GET", "/v1/me", base=APP_B).status == 401, "a closed session works")
    return {"answers": answers, "cors": allowed, "after_logout": 401}


def _effects(operation_id: str) -> int:
    found = http("GET", f"{SIMULATOR}/effects?key={operation_id}").body["effects"]
    return found.get(operation_id, {}).get("effects", 0)


def _prepay_once(guest: Guest, name: str) -> dict[str, Any]:
    booking = guest.book(free_stay("kyiv-standard")).body
    started = time.monotonic()
    accepted = guest.prepay(booking["id"])
    check(accepted.status == 202 and "retry-after" in accepted.headers, f"202 with Retry-After, {accepted}")
    operation = guest.wait_operation(accepted.body["id"])
    effects = _effects(operation["id"])
    status = guest("GET", f"/v1/bookings/{booking['id']}").body["status"]
    ok = operation["status"] == "succeeded"
    check(effects == int(ok), f"{name}: {effects} effects of a {operation['status']} operation")
    check(status == ("confirmed" if ok else "held"), f"{name}: booking {status}")
    return {
        "operation": operation["status"],
        "effects": effects,
        "seconds": round(time.monotonic() - started, 1),
    }


@experiment(
    "web4-prepayment",
    "О4.1-О4.4",
    "Після аварії публікатора чи обробника – один результат і щонайбільше одна оплата",
)
def prepayment() -> dict[str, Any]:
    guest, results = Guest(), {}

    def unavailable() -> None:
        http("POST", f"{SIMULATOR}/admin/unavailable?seconds=5")

    cases = {
        "без відмов": lambda: None,
        "publisher_before_send": lambda: arm_fault("publisher_before_send"),
        "after_external_before_commit": lambda: arm_fault("after_external_before_commit"),
        "шлюз недоступний 5 с": unavailable,
    }
    for name, prepare in cases.items():
        # A refused payment has no effect and proves nothing about repeats: take the next booking.
        refusals = 0
        while True:
            prepare()
            result = _prepay_once(guest, name)
            if result["effects"]:
                break
            refusals += 1
            check(refusals < 10, f"{name}: no payment was accepted")
        results[name] = {**result, "refused_before": refusals}
    hits = {line["place"] for service in ("publisher", "worker") for line in logs(service, 200, "fault.hit")}
    check(hits == {"publisher_before_send", "after_external_before_commit"}, f"faults {hits}")
    return {**results, "прибирання": _cleanup()}


def _cleanup() -> dict[str, Any]:
    """The worker removes old technical rows; the rows of this experiment and unpublished ones stay."""
    row = "'old', 'old', 'old', 1, '{}'"
    sql(f"""
        INSERT INTO outbox (seq, event_id, topic, message_key, type, entity_id, entity_version, payload,
                            published_at)
        OVERRIDING SYSTEM VALUE
        SELECT -n, gen_random_uuid(), 'cleanup', {row}, now() - interval '2 days'
        FROM generate_series(1, 20) n
    """)
    sql("""
        INSERT INTO processed_message (handler, event_id, processed_at)
        SELECT 'cleanup', gen_random_uuid(), now() - interval '31 days' FROM generate_series(1, 20)
    """)
    old = """SELECT (SELECT count(*) FROM outbox WHERE topic = 'cleanup')
                  + (SELECT count(*) FROM processed_message WHERE handler = 'cleanup')"""
    recent = "> now() - interval '5 minutes'"
    fresh = f"""SELECT (SELECT count(*) FROM outbox WHERE published_at {recent}),
                       (SELECT count(*) FROM processed_message WHERE processed_at {recent})"""
    before = sql(fresh)[0]
    wait_for(lambda: sql(old) == [["0"]], 30, "the removal of old rows")
    after = sql(fresh)[0]
    check(all(int(count) > 0 for count in after), f"recent rows are gone: {before} -> {after}")
    return {"old_rows_removed": 40, "recent_rows_kept": sum(map(int, after))}


# ---------- WebSocket


def listen(url: str, origin: str = CLIENT_ORIGIN, seconds: float = 20) -> subprocess.Popen:
    """A client inside the Compose network; its frames are lines of stdout."""
    command = ["docker", "compose", "exec", "-T", "app-b", "python", "-", url, origin, str(seconds)]
    process = subprocess.Popen(
        command,
        cwd=ROOT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
    )
    process.stdin.write((ROOT / "experiments/ws_client.py").read_text(encoding="utf-8"))
    process.stdin.close()
    return process


def ticket_url(guest: Guest, host: str) -> str:
    return f"ws://{host}/v1/ws?ticket={guest('POST', '/v1/ws-tickets').body['ticket']}"


def frames(process: subprocess.Popen) -> list[dict[str, Any]]:
    lines = [json.loads(line) for line in process.stdout]
    process.wait()
    check(process.returncode == 0, process.stderr.read()[-500:])
    return lines


def read_until_hello(process: subprocess.Popen) -> str:
    return json.loads(process.stdout.readline())["gateway"]


@experiment(
    "web5-notifications",
    "О5.1-О5.3",
    "Обидва шлюзи доставляють сповіщення, пропущене після аварії дочитується зі стрічки",
)
def notifications() -> dict[str, Any]:
    guest, staff = Guest("guest1"), Guest("admin", "admin-pass")
    stay = free_stay("bukovel-chalet")
    guest.book(stay)
    closing = {"from": stay["check_in"], "to": nights_of({**stay, "nights": 2})[1]}
    start = guest("GET", "/v1/me/notifications/head").body["position"]

    def notify(times: int) -> None:
        """Closing is repeated after opening the night again, each time the guest gets a message."""
        for _ in range(times):
            sql(
                f"""UPDATE room_night SET closed = false
                    WHERE room_type_id = 'bukovel-chalet' AND night = '{closing["from"]}'"""
            )
            check(staff("POST", "/v1/room-types/bukovel-chalet/close", closing).status == 200, "closing")

    # Both gateways, the one-time ticket and a foreign page.
    url_a = ticket_url(guest, "gateway-a:8000")
    a, b = listen(url_a, seconds=60), listen(ticket_url(guest, "gateway-b:8000"), seconds=60)
    check({read_until_hello(a), read_until_hello(b)} == {"gateway-a", "gateway-b"}, "two gateways")
    with ThreadPoolExecutor(2) as pool:
        used, foreign = pool.map(
            lambda args: frames(listen(*args, seconds=5)),
            [(url_a, CLIENT_ORIGIN), (ticket_url(guest, "gateway-a:8000"), "http://localhost:8082")],
        )
    check(used == [{"refused": 403}] and foreign == [{"refused": 403}], f"{used} {foreign}")

    notify(3)
    wait_for(lambda: guest("GET", "/v1/me/notifications/head").body["position"] == start + 3, 10, "feed")
    time.sleep(1)
    compose("kill", "gateway-a")  # no goodbye: messages sent now are lost for this client
    notify(3)
    compose("up", "-d", "--no-deps", "gateway-a")
    got_a = [frame["position"] for frame in frames(a) if frame.get("type") == "notification"]

    # What the client does after a break: connect again, then read the feed after its last position.
    resumed = guest("GET", f"/v1/me/notifications?after={max(got_a)}&limit=50").body["items"]
    all_positions = got_a + [item["position"] for item in resumed]
    expected = list(range(start + 1, start + 7))
    check(all_positions == expected, f"gaps or repeats: {all_positions}, expected {expected}")

    guest("POST", "/v1/auth/logout")
    got_b = frames(b)
    check(got_b[-1] == {"closed": 1008}, f"logout closes the socket: {got_b[-1]}")
    check([f["position"] for f in got_b[:-1]] == expected, "gateway-b delivers everything")
    wait_healthy("gateway-a")
    return {
        "live_before_the_crash": len(got_a),
        "read_from_the_feed": len(resumed),
        "gaps": 0,
        "repeats": 0,
        "used_ticket": 403,
        "foreign_origin": 403,
        "close_code_after_logout": 1008,
    }
