import { decodeGatewayResponse } from "./http.js";
/** Fetch read-only customer portal snapshot using a short-lived `cses_...` session token. */
export async function fetchCustomerSession(baseUrl, sessionToken, opts) {
    const fetchFn = opts?.fetch ?? globalThis.fetch;
    const url = `${baseUrl.replace(/\/+$/, "")}/v1/customers.session.get`;
    const res = await fetchFn(url, {
        method: "POST",
        headers: {
            authorization: `Bearer ${sessionToken}`,
            "content-type": "application/json",
        },
        body: "{}",
        signal: opts?.signal,
    });
    const body = await res.json().catch(() => ({}));
    return decodeGatewayResponse(res.status, body);
}
/**
 * Fetch an exact-decimal customer credit burn-down & audit statement using a
 * short-lived `cses_...` session token carrying `ledger:read` scope.
 */
export async function fetchCustomerStatement(baseUrl, sessionToken, req, opts) {
    const fetchFn = opts?.fetch ?? globalThis.fetch;
    const url = `${baseUrl.replace(/\/+$/, "")}/v1/customers.session.statement`;
    const res = await fetchFn(url, {
        method: "POST",
        headers: {
            authorization: `Bearer ${sessionToken}`,
            "content-type": "application/json",
        },
        body: JSON.stringify(req),
        signal: opts?.signal,
    });
    const body = await res.json().catch(() => ({}));
    return decodeGatewayResponse(res.status, body);
}
/**
 * Subscribe to live balance updates for a single customer over WebSocket using a
 * short-lived `cses_...` token carrying `stream:read` scope.
 */
export function subscribeCustomerBalance(opts) {
    const httpBase = opts.baseUrl.replace(/\/+$/, "");
    const wsBase = httpBase.replace(/^http/i, "ws");
    const wsUrl = `${wsBase}/v1/stream?token=${encodeURIComponent(opts.sessionToken)}`;
    const factory = opts.webSocketFactory ?? ((url) => new WebSocket(url));
    const ws = factory(wsUrl);
    let closed = false;
    const onOpen = () => {
        if (closed)
            return;
        ws.send(JSON.stringify({ type: "subscribe", customer_ids: [opts.customerId] }));
    };
    const onMessage = (ev) => {
        if (closed)
            return;
        const raw = typeof ev.data === "string" ? ev.data : "";
        if (!raw)
            return;
        try {
            const frame = JSON.parse(raw);
            if (frame["type"] === "snapshot" && frame["customer"] && typeof frame["customer"] === "object") {
                opts.onSnapshot(frame["customer"]);
            }
            else if (frame["type"] === "error") {
                opts.onError?.(frame);
            }
        }
        catch (err) {
            opts.onError?.(err);
        }
    };
    const onError = (err) => {
        if (!closed) {
            opts.onError?.(err);
        }
    };
    ws.addEventListener("open", onOpen);
    ws.addEventListener("message", onMessage);
    ws.addEventListener("error", onError);
    return {
        close() {
            if (closed)
                return;
            closed = true;
            ws.removeEventListener?.("open", onOpen);
            ws.removeEventListener?.("message", onMessage);
            ws.removeEventListener?.("error", onError);
            try {
                ws.close();
            }
            catch {
                // Ignore close errors.
            }
        },
    };
}
