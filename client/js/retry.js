// Repeats of a changing request: one Idempotency-Key, growing pauses with jitter, bounded time.

import {Problem, request} from "./http.js";

const MAX_ATTEMPTS = 5;
const MAX_TOTAL_MS = 30_000;
const BASE_PAUSE_MS = 500;
const TEMPORARY = new Set([429, 502, 503, 504]);

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class ResultUnknown extends Error {
    constructor() {
        super("Результат невідомий: сервер не відповів. Повторіть – дія не виконається двічі.");
    }
}

// The answer may have been lost after the action, so "no answer" is repeated too, with the same key.
const isTemporary = (error) =>
    !(error instanceof Problem) || TEMPORARY.has(error.status) || error.type === "key-in-progress";

/** Full jitter over an exponential limit, but never less than the server has asked for. */
export function pauseMs(attempt, retryAfterS = 0) {
    return Math.max(retryAfterS * 1000, Math.random() * BASE_PAUSE_MS * 2 ** attempt);
}

/**
 * The key is kept until there is a definite answer: pressing the button again after
 * ResultUnknown, or reloading the page, continues the same action instead of starting a new one.
 */
export async function act(path, body, onRetry = () => {}) {
    const slot = `pending:${path}:${JSON.stringify(body ?? null)}`;
    const key = sessionStorage.getItem(slot) ?? crypto.randomUUID();
    sessionStorage.setItem(slot, key);

    const deadline = Date.now() + MAX_TOTAL_MS;
    for (let attempt = 1; ; attempt++) {
        try {
            const reply = await request("POST", path, {body, key});
            sessionStorage.removeItem(slot);
            return reply;
        } catch (error) {
            if (!isTemporary(error)) {
                sessionStorage.removeItem(slot);
                throw error;
            }
            const pause = pauseMs(attempt, error.retryAfterS);
            if (attempt === MAX_ATTEMPTS || Date.now() + pause > deadline) throw new ResultUnknown();
            onRetry({attempt, pause});
            await sleep(pause);
        }
    }
}
