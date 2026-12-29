import * as api from "./api.js";
import {session} from "./http.js";
import {NotificationChannel} from "./notifications.js";

const $ = (id) => document.getElementById(id);

const STATUS = {held: "чекає передоплати", confirmed: "підтверджено", expired: "строк минув", cancelled: "скасовано"};
const NOTIFICATION = {
    "booking.confirmed": () => "Бронювання підтверджено",
    "booking.expired": () => "Строк передоплати минув, бронювання знято",
    "prepayment.failed": ({reason}) => `Передоплату відхилено: ${reason}`,
    "room.ready": ({room_number}) => `Номер ${room_number} готовий до заселення`,
    "room_type.closed": ({reason, alternative}) =>
        `Категорію закрито: ${reason}.` + (alternative ? ` Можемо запропонувати «${alternative.name}»` : ""),
};

const NOTICE = "notice"; // a message for the page after leave()

let channel = null;
let roomTypes = new Map();

// ---------- helpers

function el(tag, {text, className, onclick} = {}, ...children) {
    const node = document.createElement(tag); // textContent only: names of guests are not HTML
    if (text !== undefined) node.textContent = text;
    if (className) node.className = className;
    if (onclick) node.onclick = onclick;
    node.append(...children);
    return node;
}

const money = (minor, currency) =>
    (minor / 100).toLocaleString("uk-UA", {style: "currency", currency, maximumFractionDigits: 0});

const time = (moment) => new Date(moment).toLocaleTimeString("uk-UA", {hour: "2-digit", minute: "2-digit"});

function show(text, bad = false) {
    $("message").textContent = text;
    $("message").classList.toggle("bad", bad);
    $("message").hidden = !text;
}

function showError(error) {
    if (error.status === 401 && session.token) return leave("Сесію завершено, увійдіть знову");
    const fields = (error.errors ?? []).map(({field, message}) => `${field}: ${message}`).join("; ");
    const status = error.status ? ` (${error.status})` : "";
    show([error.message + status, error.detail, fields].filter(Boolean).join(". "), true);
}

/** One action at a time per button; every refusal ends up in the message line. */
async function run(button, action) {
    if (button) button.disabled = true;
    show("");
    try {
        await action();
    } catch (error) {
        showError(error);
    } finally {
        if (button) button.disabled = false;
    }
}

const onSubmit = (id, action) =>
    $(id).addEventListener("submit", (event) => {
        event.preventDefault();
        run(event.submitter, () => action(Object.fromEntries(new FormData(event.target)), event.target));
    });

const onRetry = ({attempt, pause}) =>
    show(`Спроба ${attempt} без відповіді, повтор із тим самим ключем через ${(pause / 1000).toFixed(1)} с`, true);

// ---------- bookings

let refreshTimer = null;

async function showBookings(cursor) {
    const {items, next_cursor} = await api.bookings(cursor);
    if (!cursor) $("bookings").replaceChildren();
    $("bookings").append(...items.map(bookingRow));
    if (!$("bookings").children.length) $("bookings").append(el("li", {text: "Ще немає жодного бронювання"}));
    $("more").hidden = !next_cursor;
    $("more").onclick = ({target}) => run(target, () => showBookings(next_cursor));
}

const refreshBookings = () => showBookings();

/** Notifications may come in a burst: one refresh serves all of them. */
function refreshSoon() {
    refreshTimer ??= setTimeout(() => {
        refreshTimer = null;
        if (session.token) refreshBookings().catch(showError);
    }, 500);
}

function services({packages = [], packages_total_minor, currency}) {
    if (packages.length === 0) return "";
    const names = packages.map(({name, quantity}) => `${name} ×${quantity}`).join(", ");
    return ` + ${money(packages_total_minor, currency)} (${names})`;
}

function bookingRow(item) {
    const name = roomTypes.get(item.room_type_id)?.label ?? item.room_type_id;
    const actions = el("span", {className: "actions"});
    if (item.status === "held") {
        actions.append(el("button", {text: "Передоплата", onclick: ({target}) => run(target, () => prepay(item))}));
    }
    if (["held", "confirmed"].includes(item.status)) {
        actions.append(
            el("button", {text: "Гість", className: "quiet", onclick: ({target}) => run(target, () => rename(item))}),
            el("button", {
                text: "Скасувати",
                className: "quiet",
                onclick: ({target}) => run(target, () => api.cancel(item.id).then(refreshBookings)),
            }),
        );
    }
    actions.append(
        el("button", {text: "Копіювати код", className: "quiet", onclick: ({target}) => run(target, () => copyId(item))}),
    );
    const info = el("span", {},
        el("strong", {text: `${name}, ${item.check_in}, ночей: ${item.nights}`}), el("br"),
        el("small", {text: `${item.guest_name ?? "без імені"} · ${money(item.total_minor, item.currency)}${services(item)} · `}),
        el("small", {text: STATUS[item.status] ?? item.status, className: item.status}));
    info.title = item.id;
    return el("li", {}, info, actions);
}

async function copyId({id}) {
    try {
        await navigator.clipboard.writeText(id);
        show(`Код бронювання скопійовано: ${id}`);
    } catch { // the browser may forbid the clipboard
        show(`Скопіюйте код вручну: ${id}`);
    }
}

async function prepay(item) {
    const operation = await api.prepay(item.id, ({status}) => show(`Передоплата: ${status}…`), onRetry);
    const ok = operation.status === "succeeded";
    show(ok ? "Передоплату прийнято" : `Передоплату відхилено: ${operation.result?.reason}`, !ok);
    await refreshBookings();
}

async function rename(item) {
    const name = prompt("Ім'я гостя", item.guest_name ?? "");
    if (name === null) return;
    await api.rename(item.id, name);
    await refreshBookings();
}

async function showNights() {
    const form = new FormData($("booking"));
    const from = form.get("check_in");
    const nights = Number(form.get("nights"));
    if (!from || !(nights > 0)) return;
    const to = new Date(Date.parse(from) + nights * 86_400_000).toISOString().slice(0, 10);
    const {nights: offers, currency} = await api.availability(form.get("room_type_id"), from, to);
    $("nights").replaceChildren(
        ...offers.map(({night, available, price_minor, closed}) => {
            const free = closed ? "закрито" : `вільно ${available}`;
            const className = closed || available === 0 ? "none" : "";
            return el("li", {text: `${night} · ${money(price_minor, currency)} · ${free}`, className});
        }),
    );
}

/** An older server does not send `packages`: the page then works without them. */
function showPackages() {
    const {hotel} = roomTypes.get(new FormData($("booking")).get("room_type_id"));
    const boxes = (hotel.packages ?? []).map(({id, name, price_minor, per_night}) => {
        const box = el("input");
        Object.assign(box, {type: "checkbox", name: "packages", value: id});
        const text = ` ${name}, ${money(price_minor, hotel.currency)}${per_night ? " за ніч" : ""}`;
        return el("label", {}, box, text);
    });
    $("packages").replaceChildren(el("legend", {text: "Послуги"}), ...boxes);
    $("packages").hidden = boxes.length === 0;
}

onSubmit("booking", async (fields, form) => {
    const body = {room_type_id: fields.room_type_id, check_in: fields.check_in, nights: Number(fields.nights)};
    if (fields.guest_name.trim()) body.guest_name = fields.guest_name;
    const packages = new FormData(form).getAll("packages");
    if (packages.length) body.packages = packages;
    const created = await api.book(body, onRetry);
    const total = created.total_minor + (created.packages_total_minor ?? 0);
    show(`Заброньовано на ${money(total, created.currency)}. ` +
        `Передоплата ${money(created.prepayment_minor, created.currency)} – до ${time(created.expires_at)}`);
    await Promise.all([refreshBookings(), showNights()]);
});
$("booking").addEventListener("change", ({target}) => {
    if (target.name === "room_type_id") showPackages();
    if (target.name !== "packages") showNights().catch(showError);
});

onSubmit("closing", async ({id, ...body}) => {
    const result = await api.closeRoomType(id, body);
    show(`Закрито ночей: ${result.closed_nights}, сповіщено гостей: ${result.notified_bookings}`);
});

onSubmit("lookup", async ({id}) => {
    $("found").hidden = true;
    $("found").textContent = JSON.stringify(await api.booking(id.trim()), null, 2);
    $("found").hidden = false;
});

// ---------- session

function showNotification(item, live) {
    const text = (NOTIFICATION[item.kind] ?? (() => item.kind))(item.payload);
    const time = new Date(item.created_at).toLocaleString("uk-UA");
    $("notifications").prepend(el("li", {}, el("span", {text}), el("small", {text: `№${item.position}, ${time}`})));
    if (live) refreshSoon();
}

async function enter() {
    const [user, hotels] = await Promise.all([api.me(), api.hotels()]);
    roomTypes = new Map(
        hotels.flatMap((hotel) => hotel.room_types.map((type) => [type.id, {label: `${hotel.name} – ${type.name}`, hotel}])),
    );
    for (const select of document.querySelectorAll("select")) {
        select.replaceChildren(...[...roomTypes].map(([id, {label}]) => new Option(label, id)));
    }
    $("user").textContent = `${user.name}${user.role === "staff" ? " (адміністратор)" : ""}`;
    showPackages();
    $("login").hidden = true;
    $("account").hidden = $("app").hidden = false;
    await refreshBookings();

    $("notifications").replaceChildren();
    channel = new NotificationChannel({
        onNotification: showNotification,
        onState: (state) => ($("channel").textContent = state),
        onSessionClosed: () => leave("Сесію завершено, увійдіть знову"),
    });
    channel.run();
}

/** The page is loaded anew: nothing of this user, late answers included, is left for the next one. */
function leave(text = "") {
    channel?.stop();
    session.close();
    $("account").hidden = $("app").hidden = true;
    for (const form of document.forms) form.reset(); // some browsers restore fields after a reload
    if (text) sessionStorage.setItem(NOTICE, text);
    location.reload();
}

onSubmit("login", async ({login, password}, form) => {
    await api.login(login, password);
    form.reset();
    await enter();
});
$("logout").onclick = ({target}) =>
    run(target, async () => {
        channel?.stop();
        const failure = await api.logout().then(() => "", (error) => error.status === 401 ? "" : error.message);
        leave(failure && `Вихід лише в цій вкладці, сервер не закрив сесію: ${failure}`);
    });

show(sessionStorage.getItem(NOTICE) ?? "", true);
sessionStorage.removeItem(NOTICE);
if (session.token) enter().catch(showError);
else $("login").hidden = false;
