// Operations of the API. Only the fields the page needs are read, new ones do not break it.

import {request, session} from "./http.js";
import {act, sleep} from "./retry.js";

const data = async (promise) => (await promise).data;

export async function login(name, password) {
    const {access_token} = await data(request("POST", "/v1/auth/login", {body: {login: name, password}}));
    session.open(access_token);
}

export const logout = () => request("POST", "/v1/auth/logout");
export const me = () => data(request("GET", "/v1/me"));
export const hotels = async () => (await data(request("GET", "/v1/hotels"))).items;
export const booking = (id) => data(request("GET", `/v1/bookings/${encodeURIComponent(id)}`));

export function availability(roomTypeId, from, to) {
    const range = new URLSearchParams({from, to});
    return data(request("GET", `/v1/room-types/${encodeURIComponent(roomTypeId)}/availability?${range}`));
}

export function bookings(cursor) {
    const query = new URLSearchParams({limit: 20, ...(cursor && {cursor})});
    return data(request("GET", `/v1/bookings?${query}`));
}

export const book = (body, onRetry) => data(act("/v1/bookings", body, onRetry));
export const cancel = (id) => data(request("POST", `/v1/bookings/${id}/cancel`));
export const rename = (id, name) => data(request("PATCH", `/v1/bookings/${id}`, {body: {guest_name: name}}));
export const closeRoomType = (id, body) =>
    data(request("POST", `/v1/room-types/${encodeURIComponent(id)}/close`, {body}));

/** Start the prepayment and ask for its state not more often than the server allows. */
export async function prepay(bookingId, onState, onRetry) {
    let {data: operation, location, retryAfterS} = await act(`/v1/bookings/${bookingId}/prepayments`, undefined, onRetry);
    while (["pending", "running"].includes(operation.status)) {
        onState(operation);
        await sleep(Math.max(retryAfterS, 1) * 1000);
        try {
            ({data: operation, retryAfterS} = await request("GET", location));
        } catch (error) {
            if (error.status && error.status < 500) throw error;
            retryAfterS = error.retryAfterS || 2; // the operation goes on without this page
        }
    }
    return operation;
}
