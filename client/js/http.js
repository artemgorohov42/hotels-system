// Calls to the server: address, session token, Problem Details.
// The token lives in sessionStorage: it is separate for each tab, disappears with it and, unlike a
// cookie, is never attached by the browser to requests of other sites.

export const API = "http://localhost:8080";
const TIMEOUT_MS = 10_000;

export class Problem extends Error {
    constructor(status, body, retryAfterS) {
        super(body.title ?? `HTTP ${status}`);
        this.status = status;
        this.type = body.type?.split("/").pop();
        this.detail = body.detail;
        this.errors = body.errors ?? [];
        this.retryAfterS = retryAfterS;
    }
}

export const session = {
    get token() {
        return sessionStorage.getItem("token");
    },
    open(token) {
        sessionStorage.setItem("token", token);
    },
    close() {
        sessionStorage.clear();
    },
};

export async function request(method, path, {body, key} = {}) {
    const headers = {};
    if (session.token) headers.Authorization = `Bearer ${session.token}`;
    if (body) headers["Content-Type"] = "application/json";
    if (key) headers["Idempotency-Key"] = key;

    const reply = await fetch(API + path, {
        method,
        headers,
        body: body && JSON.stringify(body),
        signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    const text = await reply.text();
    const isJson = reply.headers.get("Content-Type")?.includes("json");
    const data = isJson && text ? JSON.parse(text) : null;
    const retryAfterS = Number(reply.headers.get("Retry-After")) || 0;

    if (!reply.ok) throw new Problem(reply.status, data ?? {}, retryAfterS);
    return {data, retryAfterS, location: reply.headers.get("Location")};
}
