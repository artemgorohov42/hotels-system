// Live notifications without gaps and repeats: the feed is the source, the socket only hurries it.
//
//   open the socket (messages wait in a buffer) ─► read `head` ─► read the feed up to it ─► apply the
//   buffer ─► live. Positions have no gaps, so a message after a gap means "read the feed first".

import {API, request} from "./http.js";
import {pauseMs, sleep} from "./retry.js";

const SESSION_CLOSED = 1008;
const HISTORY = 50; // older notifications are not shown

export class NotificationChannel {
    #position = 0;
    #work = Promise.resolve(); // messages are applied strictly one after another
    #stopped = false;
    #socket = null;

    constructor({onNotification, onState, onSessionClosed}) {
        this.onNotification = onNotification;
        this.onState = onState;
        this.onSessionClosed = onSessionClosed;
    }

    async run() {
        for (let attempt = 1; !this.#stopped; attempt++) {
            this.onState("з'єднання…");
            try {
                const {data} = await request("POST", "/v1/ws-tickets");
                const code = await this.#listen(data.ticket, () => (attempt = 1));
                if (code === SESSION_CLOSED) return this.#stopped || this.onSessionClosed();
            } catch (error) {
                if (error.status === 401) return this.#stopped || this.onSessionClosed();
            }
            if (this.#stopped) return;
            const pause = pauseMs(Math.min(attempt, 5)) + 200;
            this.onState(`з'єднання втрачено, спроба через ${(pause / 1000).toFixed(1)} с`);
            await sleep(pause);
        }
    }

    stop() {
        this.#stopped = true;
        this.#socket?.close();
    }

    #listen(ticket, onOpen) {
        return new Promise((resolve) => {
            const socket = new WebSocket(`${API.replace("http", "ws")}/v1/ws?ticket=${ticket}`);
            this.#socket = socket;
            socket.onclose = ({code}) => resolve(code);
            socket.onmessage = ({data}) => {
                const message = JSON.parse(data);
                this.#work = this.#work.then(() => this.#handle(message, onOpen)).catch(() => socket.close());
            };
        });
    }

    async #handle(message, onOpen) {
        if (message.type === "hello") {
            const {data: head} = await request("GET", "/v1/me/notifications/head");
            if (this.#position === 0) this.#position = Math.max(0, head.position - HISTORY);
            await this.#readFeed(head.position);
            onOpen();
            this.onState(`наживо через ${message.gateway}`);
        } else if (message.type === "notification") {
            if (message.position > this.#position + 1) await this.#readFeed(message.position);
            this.#apply(message, true);
        }
    }

    async #readFeed(until) {
        while (this.#position < until) {
            const {data} = await request("GET", `/v1/me/notifications?after=${this.#position}&limit=50`);
            if (data.items.length === 0) return;
            data.items.forEach((item) => this.#apply(item, false));
        }
    }

    #apply(item, live) {
        if (item.position <= this.#position) return; // already shown
        this.#position = item.position;
        this.onNotification(item, live);
    }
}
