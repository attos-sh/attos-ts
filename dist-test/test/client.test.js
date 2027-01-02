import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { CustomerStreamCache, AttosApiError, AttosClient, ShadowParityClient, StreamConnection, createJsonlFileSink, } from "../src/index.js";
class FakeWebSocket {
    url;
    headers;
    readyState = 0;
    onopen = null;
    onmessage = null;
    onerror = null;
    onclose = null;
    sent = [];
    constructor(url, headers) {
        this.url = url;
        this.headers = headers;
    }
    open() {
        this.readyState = 1;
        this.onopen?.({});
    }
    emit(frame) {
        this.onmessage?.({ data: JSON.stringify(frame) });
    }
    send(data) {
        this.sent.push(JSON.parse(data));
    }
    close() {
        if (this.readyState === 3) {
            return;
        }
        this.readyState = 3;
        this.onclose?.({});
    }
}
function makeSnapshot(overrides = {}) {
    return {
        recording_id: 7,
        event_seq: 10,
        customer_idx: 100,
        id: "c1",
        fingerprint: null,
        stripe_customer_id: null,
        updated_event_seq: 10,
        valid_until_ms: null,
        subscriptions: [],
        entities: [],
        grants: [],
        balances: [
            {
                feature_idx: 1,
                feature_id: "api_calls",
                entity_idx: 0,
                entity_id: null,
                local_check_eligible: true,
                ineligible_reason: null,
                granted: "100",
                usage: "0",
                held: "0",
                remaining: "100",
            },
        ],
        ...overrides,
    };
}
test("AttosClient lazy WS cache, read-your-own-writes min_seq, LRU unsubscribe, and error decoding", async () => {
    const httpCalls = [];
    const sockets = [];
    let nowMs = 1_000;
    let nextTrackSeq = 12;
    const mockFetch = async (input, init) => {
        const url = typeof input === "string" ? input : input.toString();
        const path = new URL(url).pathname;
        const rawHeaders = (init?.headers ?? {});
        const body = init?.body ? JSON.parse(String(init.body)) : undefined;
        httpCalls.push({ method: init?.method ?? "GET", path, headers: rawHeaders, body });
        if (path === "/v1/balances.check") {
            if (body.customer_id === "rejected") {
                return new Response(JSON.stringify({ error: "command_rejected", reason_code: 3003, detail_code: 7 }), { status: 402 });
            }
            return new Response(JSON.stringify({
                allowed: true,
                unlimited: false,
                granted: "100",
                usage: "0",
                remaining: "100",
                credit_system_idx: 0,
                replayed: false,
                event_seq: body.send_event ? 11 : 10,
                served_by: body.consistency === "eventual" ? "replica" : undefined,
            }), { status: 200 });
        }
        if (path === "/v1/balances.track") {
            return new Response(JSON.stringify({
                credited_feature_idx: 1,
                deducted: "15",
                remaining_after: "85",
                replayed: false,
                event_seq: nextTrackSeq,
            }), { status: 200 });
        }
        if (path === "/v1/customers.get") {
            return new Response(JSON.stringify({
                customer_idx: 100,
                id: body.id,
                fingerprint: null,
                stripe_customer_id: null,
                updated_event_seq: 10,
                subscriptions: [],
                grants: [],
                invoices: [{ id: 9, sub_idx: 1, invoice_digest_hex: "aa", stripe_invoice_id: null, total_amount: "49", event_seq: 5, line_items: [] }],
            }), { status: 200 });
        }
        return new Response(JSON.stringify({ error: "not_found", message: "unknown" }), { status: 404 });
    };
    const client = new AttosClient({
        baseUrl: "http://127.0.0.1:8080",
        apiKey: "sk_live_test",
        fetch: mockFetch,
        now: () => nowMs,
        webSocketFactory: (url, headers) => {
            const ws = new FakeWebSocket(url, headers);
            sockets.push(ws);
            return ws;
        },
        cache: { maxCustomers: 2, reconnectBaseMs: 25, reconnectMaxMs: 100 },
    });
    // 1. Lazy cache miss hits HTTP and opens WS subscription.
    const first = await client.check({ customer_id: "c1", feature_id: "api_calls", required: "5" });
    assert.equal(first.allowed, true);
    assert.equal(httpCalls.length, 1);
    assert.equal(sockets.length, 1);
    assert.equal(sockets[0].url, "ws://127.0.0.1:8080/v1/stream");
    assert.equal(sockets[0].headers["authorization"], "Bearer sk_live_test");
    sockets[0].open();
    sockets[0].emit({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 10,
        max_watched_customers: 10_000,
    });
    sockets[0].emit({ type: "snapshot", customer: makeSnapshot({ valid_until_ms: 5_000 }) });
    // 2. Subsequent read-only checks hit local cache (zero HTTP calls).
    const hit = await client.check({ customer_id: "c1", feature_id: "api_calls", required: "100" });
    assert.equal(hit.served_by, "cache");
    assert.equal(hit.allowed, true);
    assert.equal(httpCalls.length, 1);
    // 3. send_event: true bypasses cache, forwards Idempotency-Key, and bumps min_seq.
    await client.check({ customer_id: "c1", feature_id: "api_calls", required: "1", send_event: true }, { idempotencyKey: "idem-1" });
    assert.equal(httpCalls.length, 2);
    assert.equal(httpCalls[1].headers["idempotency-key"], "idem-1");
    // Cached snapshot at seq 10 now fails min_seq=11; check falls back with consistency=eventual + min_seq=11.
    await client.check({ customer_id: "c1", feature_id: "api_calls", required: "1" });
    assert.equal(httpCalls.length, 3);
    assert.equal(httpCalls[2].body?.consistency, "eventual");
    assert.equal(httpCalls[2].body?.min_seq, 11);
    // send_event: true after a prior write never injects read-consistency fields.
    await client.check({ customer_id: "c1", feature_id: "api_calls", required: "1", send_event: true });
    assert.equal(httpCalls.length, 4);
    assert.equal(httpCalls[3].body?.min_seq, undefined);
    assert.equal(httpCalls[3].body?.consistency, undefined);
    // consistency: "strong" never injects min_seq.
    await client.check({
        customer_id: "c1",
        feature_id: "api_calls",
        required: "1",
        consistency: "strong",
    });
    assert.equal(httpCalls.length, 5);
    assert.equal(httpCalls[4].body?.min_seq, undefined);
    assert.equal(httpCalls[4].body?.consistency, "strong");
    // track() bumps min_seq=12; snapshot at 12 restores local hit.
    await client.track({ customer_id: "c1", feature_id: "api_calls", value: "15" });
    assert.equal(httpCalls.length, 6);
    sockets[0].emit({
        type: "snapshot",
        customer: makeSnapshot({
            event_seq: 12,
            valid_until_ms: 5_000,
            balances: [
                {
                    feature_idx: 1,
                    feature_id: "api_calls",
                    entity_idx: 0,
                    entity_id: null,
                    local_check_eligible: true,
                    ineligible_reason: null,
                    granted: "100",
                    usage: "15",
                    held: "0",
                    remaining: "85",
                },
            ],
        }),
    });
    const hitAfterTrack = await client.check({
        customer_id: "c1",
        feature_id: "api_calls",
        required: "85",
    });
    assert.equal(hitAfterTrack.served_by, "cache");
    assert.equal(hitAfterTrack.remaining, "85");
    assert.equal(httpCalls.length, 6);
    // 4. valid_until_ms expiry forces HTTP fallback.
    nowMs = 5_000;
    await client.check({ customer_id: "c1", feature_id: "api_calls", required: "1" });
    assert.equal(httpCalls.length, 7);
    // 5. getCustomer populates watch list while returning authoritative HTTP invoices untouched.
    const custResp = await client.getCustomer({ id: "c2" });
    assert.equal(custResp.invoices.length, 1);
    assert.equal(httpCalls.length, 8);
    // Watching c3 evicts c1 (LRU capacity = 2) and sends unsubscribe.
    client.watch(["c3"]);
    assert.deepEqual(client.cache.watchedIds(), ["c2", "c3"]);
    assert.ok(sockets[0].sent.some((f) => typeof f === "object" &&
        f !== null &&
        f.type === "unsubscribe" &&
        JSON.stringify(f.customer_ids) === JSON.stringify(["c1"])));
    // 6. command_rejected error decoding.
    await assert.rejects(() => client.check({
        customer_id: "rejected",
        feature_id: "api_calls",
        required: "1",
        consistency: "strong",
    }), (err) => err instanceof AttosApiError &&
        err.status === 402 &&
        err.code === "command_rejected" &&
        err.reasonCode === 3003 &&
        err.detailCode === 7);
    client.close();
});
test("StreamConnection splits >256 watched customers into 256-sized subscribe chunks on open", () => {
    const cache = new CustomerStreamCache({ maxCustomers: 500 });
    const ids = Array.from({ length: 300 }, (_, i) => `c_${i}`);
    cache.watch(ids);
    const sockets = [];
    const conn = new StreamConnection({
        baseUrl: "https://api.example.com",
        apiKey: "sk_live_chunk",
        cache,
        webSocketFactory: (url, headers) => {
            const ws = new FakeWebSocket(url, headers);
            sockets.push(ws);
            return ws;
        },
    });
    conn.ensureConnected();
    assert.equal(sockets[0].url, "wss://api.example.com/v1/stream");
    sockets[0].open();
    const subs = sockets[0].sent.filter((m) => m.type === "subscribe");
    assert.deepEqual(subs.map((s) => s.customer_ids.length), [256, 44]);
    conn.close();
});
function encodeWsTextFrame(payload) {
    if (payload.length <= 125) {
        return Buffer.concat([Buffer.from([0x81, payload.length]), payload]);
    }
    if (payload.length <= 0xffff) {
        const hdr = Buffer.from([
            0x81,
            126,
            (payload.length >> 8) & 0xff,
            payload.length & 0xff,
        ]);
        return Buffer.concat([hdr, payload]);
    }
    throw new RangeError("mock frame too large");
}
test("StreamConnection sends Authorization header on real RFC 6455 loopback handshake in Node 24", async () => {
    let receivedAuth;
    const upgraded = new Set();
    const server = http.createServer((_req, res) => {
        res.writeHead(404);
        res.end();
    });
    server.on("upgrade", (req, socket) => {
        upgraded.add(socket);
        socket.on("close", () => upgraded.delete(socket));
        receivedAuth = req.headers.authorization;
        const key = req.headers["sec-websocket-key"];
        assert.ok(typeof key === "string" && key.length > 0);
        const accept = createHash("sha1")
            .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
            .digest("base64");
        socket.write([
            "HTTP/1.1 101 Switching Protocols",
            "Upgrade: websocket",
            "Connection: Upgrade",
            `Sec-WebSocket-Accept: ${accept}`,
            "",
            "",
        ].join("\r\n"));
        const hello = Buffer.from(JSON.stringify({
            type: "hello",
            protocol_version: 1,
            org_idx: 1,
            env: "sandbox",
            recording_id: 1,
            event_seq: 1,
            max_watched_customers: 10000,
        }));
        socket.write(encodeWsTextFrame(hello));
        socket.on("error", () => { });
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    assert.ok(addr && typeof addr !== "string");
    const cache = new CustomerStreamCache();
    const conn = new StreamConnection({
        baseUrl: `http://127.0.0.1:${addr.port}`,
        apiKey: "sk_test_ws_hdr",
        cache,
    });
    try {
        conn.ensureConnected();
        const deadline = Date.now() + 3_000;
        while (!cache.isConnected() && Date.now() < deadline) {
            await new Promise((r) => setTimeout(r, 15));
        }
        assert.equal(cache.isConnected(), true);
        assert.equal(receivedAuth, "Bearer sk_test_ws_hdr");
    }
    finally {
        conn.close();
        for (const s of upgraded) {
            s.destroy();
        }
        server.closeAllConnections();
        await new Promise((resolve) => server.close(() => resolve()));
    }
});
test("ShadowParityClient returns primary immediately without blocking and writes valid JSONL traces", async () => {
    const dir = mkdtempSync(join(tmpdir(), "attos-parity-"));
    const tracePath = join(dir, "trace.jsonl");
    const parity = new ShadowParityClient({
        sink: createJsonlFileSink(tracePath),
        idFactory: () => "req-fixed",
    });
    try {
        let candidateSettled = false;
        const primaryRes = {
            allowed: true,
            unlimited: false,
            granted: "100",
            usage: "10",
            remaining: "90.0",
            credit_system_idx: 0,
            replayed: false,
            event_seq: 5,
        };
        const got = await parity.shadowCheck({ customer_id: "c1", feature_id: "api_calls", required: "5" }, async () => primaryRes, async () => {
            await new Promise((r) => setTimeout(r, 40));
            candidateSettled = true;
            throw new AttosApiError({
                status: 503,
                code: "service_unavailable",
                message: "shadow down",
                body: null,
            });
        });
        assert.deepEqual(got, primaryRes);
        assert.equal(candidateSettled, false);
        await parity.shadowTrack({ customer_id: "c1", feature_id: "api_calls", value: "5" }, async () => ({
            credited_feature_idx: 1,
            deducted: "5",
            remaining_after: "85",
            replayed: false,
            event_seq: 6,
        }), async () => ({
            credited_feature_idx: 1,
            deducted: "5",
            remaining_after: "85.000",
            replayed: false,
            event_seq: 6,
        }));
        // Early candidate rejection while primaryFn is delayed must not trigger unhandledRejection.
        const slowPrimary = await parity.shadowTrack({ customer_id: "c1", feature_id: "api_calls", value: "2" }, async () => {
            await new Promise((r) => setTimeout(r, 20));
            return {
                credited_feature_idx: 1,
                deducted: "2",
                remaining_after: "83",
                replayed: false,
                event_seq: 7,
            };
        }, async () => {
            throw new Error("early candidate boom");
        });
        assert.equal(slowPrimary.remaining_after, "83");
        await parity.flush();
        const records = readFileSync(tracePath, "utf8")
            .trim()
            .split("\n")
            .map((line) => JSON.parse(line));
        assert.equal(records.length, 3);
        const checkRec = records.find((r) => r.kind === "check");
        assert.ok(checkRec);
        assert.equal(checkRec.request_id, "req-fixed");
        assert.equal(checkRec.primary.allowed, true);
        assert.equal(checkRec.primary.remaining, "90.0");
        assert.equal(checkRec.primary.status_code, 200);
        assert.equal(checkRec.candidate?.status_code, 503);
        const trackRec = records.find((r) => r.kind === "track" && r.primary.remaining === "85");
        assert.ok(trackRec);
        assert.equal(trackRec.request_id, "req-fixed");
        assert.equal(trackRec.candidate?.remaining, "85.000");
        assert.equal(trackRec.candidate?.status_code, 200);
        const earlyFailTrack = records.find((r) => r.kind === "track" && r.primary.remaining === "83");
        assert.ok(earlyFailTrack);
        assert.equal(earlyFailTrack.candidate?.status_code, 500);
    }
    finally {
        rmSync(dir, { recursive: true, force: true });
    }
});
test("StreamConnection handles catalog_changed, replica recovery, chunked unsubscribe, watch overflow, and stale sockets", () => {
    // Single-call watch() overflow must neither report unsubscribed overflow IDs in added nor evicted.
    const overflowCache = new CustomerStreamCache({ maxCustomers: 2 });
    const overflow = overflowCache.watch(["c_old", "c_keep1", "c_keep2"]);
    assert.deepEqual(overflow.added, ["c_keep1", "c_keep2"]);
    assert.deepEqual(overflow.evicted, []);
    assert.deepEqual(overflowCache.watchedIds(), ["c_keep1", "c_keep2"]);
    const cache = new CustomerStreamCache({ maxCustomers: 500 });
    cache.watch(["c_watch"]);
    const sockets = [];
    const conn = new StreamConnection({
        baseUrl: "https://api.example.com",
        apiKey: "sk_live_resync",
        cache,
        webSocketFactory: (url, headers) => {
            const ws = new FakeWebSocket(url, headers);
            sockets.push(ws);
            return ws;
        },
    });
    conn.ensureConnected();
    const ws = sockets[0];
    ws.open();
    ws.emit({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 1,
        max_watched_customers: 10_000,
    });
    // catalog_changed re-subscribes watched customers.
    ws.sent.length = 0;
    ws.emit({ type: "catalog_changed", recording_id: 7, event_seq: 2 });
    assert.deepEqual(ws.sent, [{ type: "subscribe", customer_ids: ["c_watch"] }]);
    // replica_unavailable marks disconnected; replica_recovered restores connection & re-subscribes.
    ws.sent.length = 0;
    ws.emit({ type: "resync_required", reason: "replica_unavailable", recording_id: 7, event_seq: 2 });
    assert.equal(cache.isConnected(), false);
    assert.deepEqual(ws.sent, []);
    ws.emit({ type: "resync_required", reason: "replica_recovered", recording_id: 7, event_seq: 4 });
    assert.equal(cache.isConnected(), true);
    assert.deepEqual(ws.sent, [{ type: "subscribe", customer_ids: ["c_watch"] }]);
    // sendUnsubscribe splits >256 IDs into 256-sized frames.
    ws.sent.length = 0;
    conn.sendUnsubscribe(Array.from({ length: 300 }, (_, i) => `u_${i}`));
    const unsubs = ws.sent;
    assert.equal(unsubs.every((u) => u.type === "unsubscribe"), true);
    assert.deepEqual(unsubs.map((u) => u.customer_ids.length), [256, 44]);
    // Stale socket callbacks cannot mark cache disconnected after conn.close() clears this.socket.
    ws.emit({ type: "hello", protocol_version: 1, org_idx: 1, env: "live", recording_id: 7, event_seq: 5, max_watched_customers: 10_000 });
    conn.close();
    cache.applyServerFrame({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 6,
        max_watched_customers: 10_000,
    });
    ws.onclose?.({});
    assert.equal(cache.isConnected(), true);
});
test("leased track (event_seq=0, lease_pending=true) does not advance min_seq while event_seq > 0 does", async () => {
    const httpCalls = [];
    const mockFetch = async (input, init) => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        const path = new URL(url).pathname;
        const body = init?.body ? JSON.parse(String(init.body)) : {};
        httpCalls.push({ path, body });
        if (path === "/v1/balances.track") {
            const leased = body.consistency === "leased" || body.lease === true;
            return new Response(JSON.stringify(leased
                ? {
                    credited_feature_idx: 1,
                    deducted: "5",
                    remaining: "95",
                    remaining_after: "95",
                    replayed: false,
                    event_seq: 0,
                    lease_id: "edge_lease:edge-1:1:1:1:0:1:1",
                    lease_pending: true,
                    served_by: "edge_lease",
                }
                : {
                    credited_feature_idx: 1,
                    deducted: "5",
                    remaining_after: "90",
                    replayed: false,
                    event_seq: 42,
                }), { status: 200 });
        }
        if (path === "/v1/balances.check") {
            return new Response(JSON.stringify({
                allowed: true,
                unlimited: false,
                granted: "100",
                usage: "5",
                remaining: "95",
                credit_system_idx: 0,
                replayed: false,
                event_seq: 40,
                served_by: "replica",
            }), { status: 200 });
        }
        return new Response(JSON.stringify({ error: "not_found", message: "unknown" }), { status: 404 });
    };
    const client = new AttosClient({
        baseUrl: "http://127.0.0.1:8080",
        apiKey: "sk_live_test",
        fetch: mockFetch,
        cache: { enabled: false },
    });
    const leasedRes = await client.track({
        customer_id: "c_lease",
        feature_id: "api_calls",
        value: "5",
        consistency: "leased",
    });
    assert.equal(leasedRes.event_seq, 0);
    assert.equal(leasedRes.lease_pending, true);
    assert.equal(client.cache.requiredMinSeq("c_lease"), 0);
    await client.check({ customer_id: "c_lease", feature_id: "api_calls", required: "1" });
    assert.equal(httpCalls[1].body.min_seq, undefined);
    const raftRes = await client.track({
        customer_id: "c_lease",
        feature_id: "api_calls",
        value: "5",
        consistency: "strong",
    });
    assert.equal(raftRes.event_seq, 42);
    assert.equal(client.cache.requiredMinSeq("c_lease"), 42);
    await client.check({ customer_id: "c_lease", feature_id: "api_calls", required: "1" });
    assert.equal(httpCalls[3].body.min_seq, 42);
    assert.equal(httpCalls[3].body.consistency, "eventual");
    client.close();
});
test("AttosClient WS RPC multiplexing, RYOW, fallback, disconnect safety, and opt-out/opt-in", async () => {
    const httpCalls = [];
    const sockets = [];
    const mockFetch = async (input, init) => {
        const url = typeof input === "string" ? input : input.toString();
        const path = new URL(url).pathname;
        const rawHeaders = (init?.headers ?? {});
        const body = init?.body ? JSON.parse(String(init.body)) : undefined;
        httpCalls.push({ method: init?.method ?? "GET", path, headers: rawHeaders, body });
        if (path === "/v1/balances.check") {
            return new Response(JSON.stringify({
                allowed: true,
                unlimited: false,
                granted: "100",
                usage: "0",
                remaining: "100",
                credit_system_idx: 0,
                replayed: false,
                event_seq: 10,
                served_by: "replica",
            }), { status: 200 });
        }
        if (path === "/v1/balances.track") {
            return new Response(JSON.stringify({
                credited_feature_idx: 1,
                deducted: "1",
                remaining_after: "99",
                replayed: false,
                event_seq: 15,
            }), { status: 200 });
        }
        return new Response(JSON.stringify({ ok: true, event_seq: 20 }), { status: 200 });
    };
    const client = new AttosClient({
        baseUrl: "http://127.0.0.1:8080",
        apiKey: "sk_live_ws_rpc",
        fetch: mockFetch,
        webSocketFactory: (url, headers) => {
            const ws = new FakeWebSocket(url, headers);
            sockets.push(ws);
            return ws;
        },
        cache: { eagerConnect: true, maxCustomers: 16 },
    });
    assert.equal(sockets.length, 1);
    sockets[0].open();
    sockets[0].emit({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 10,
        max_watched_customers: 10_000,
        rpc_enabled: true,
        max_in_flight_requests: 2,
    });
    // 1. Pipelined concurrent WS RPCs + idempotency_key + command_rejected error decoding.
    const pCheck = client.check({ customer_id: "c1", feature_id: "api_calls", required: "5" });
    const pTrack = client.track({ customer_id: "c1", feature_id: "api_calls", value: "3" }, { idempotencyKey: "ws-idem-1" });
    // 3rd request exceeds max_in_flight_requests=2 -> transparent HTTP fallback without hitting WS.
    const pOverflow = client.check({ customer_id: "c2", feature_id: "api_calls", required: "1" });
    assert.equal((await pOverflow).served_by, "replica");
    assert.equal(httpCalls.length, 1);
    assert.equal(httpCalls[0].path, "/v1/balances.check");
    const reqFrames = sockets[0].sent.filter((m) => m.type === "request");
    assert.equal(reqFrames.length, 2);
    assert.equal(reqFrames[0].path, "/v1/balances.check");
    assert.equal(reqFrames[1].path, "/v1/balances.track");
    assert.equal(reqFrames[1].idempotency_key, "ws-idem-1");
    // Out-of-order responses matched by request id.
    sockets[0].emit({
        type: "response",
        id: reqFrames[1].id,
        status: 200,
        body: {
            credited_feature_idx: 1,
            deducted: "3",
            remaining_after: "97",
            replayed: false,
            event_seq: 14,
        },
    });
    sockets[0].emit({
        type: "response",
        id: reqFrames[0].id,
        status: 200,
        body: {
            allowed: true,
            unlimited: false,
            granted: "100",
            usage: "0",
            remaining: "100",
            credit_system_idx: 0,
            replayed: false,
            event_seq: 10,
            served_by: "replica",
        },
    });
    const [checkRes, trackRes] = await Promise.all([pCheck, pTrack]);
    assert.equal(checkRes.allowed, true);
    assert.equal(trackRes.remaining_after, "97");
    assert.equal(client.cache.requiredMinSeq("c1"), 14);
    assert.equal(httpCalls.length, 1);
    // 2. command_rejected error parity over WS RPC.
    const pRej = client.track({ customer_id: "c1", feature_id: "api_calls", value: "999" });
    const rejReq = sockets[0].sent.at(-1);
    sockets[0].emit({
        type: "response",
        id: rejReq.id,
        status: 402,
        body: { error: "command_rejected", reason_code: 3003, detail_code: 9 },
    });
    await assert.rejects(() => pRej, (err) => err instanceof AttosApiError &&
        err.status === 402 &&
        err.code === "command_rejected" &&
        err.reasonCode === 3003 &&
        err.detailCode === 9);
    // 3. Server 429 ws_in_flight_limit triggers transparent HTTP fallback.
    const pLimit = client.check({ customer_id: "c1", feature_id: "api_calls", required: "1" });
    const limitReq = sockets[0].sent.at(-1);
    sockets[0].emit({
        type: "response",
        id: limitReq.id,
        status: 429,
        body: { error: "ws_in_flight_limit", message: "busy" },
    });
    const limitRes = await pLimit;
    assert.equal(limitRes.allowed, true);
    assert.equal(httpCalls.length, 2);
    // 4. Oversized frame (> 256 KiB) skips WS and falls back to HTTP.
    const hugeProps = { big: "x".repeat(260 * 1024) };
    await client.check({
        customer_id: "c1",
        feature_id: "api_calls",
        required: "1",
        properties: hugeProps,
    });
    assert.equal(httpCalls.length, 3);
    // 5. resync_required(replica_unavailable) disables cache but keeps WS RPC active.
    sockets[0].emit({
        type: "resync_required",
        reason: "replica_unavailable",
        recording_id: 7,
        event_seq: 14,
    });
    assert.equal(client.cache.isConnected(), false);
    const pWhileNoRep = client.check({ customer_id: "c1", feature_id: "api_calls", required: "1" });
    const noRepReq = sockets[0].sent.at(-1);
    sockets[0].emit({
        type: "response",
        id: noRepReq.id,
        status: 200,
        body: {
            allowed: true,
            unlimited: false,
            granted: "100",
            usage: "3",
            remaining: "97",
            credit_system_idx: 0,
            replayed: false,
            event_seq: 14,
            served_by: "fallback",
        },
    });
    const whileNoRep = await pWhileNoRep;
    assert.equal(whileNoRep.served_by, "fallback");
    assert.equal(httpCalls.length, 3);
    // 6. Mid-flight disconnect safety:
    //    - read-only check retries on HTTP
    //    - keyed track retries on HTTP
    //    - un-keyed track fails closed (never double-debits!)
    const pReadDisc = client.check({ customer_id: "c1", feature_id: "api_calls", required: "1" });
    const pKeyedDisc = client.track({ customer_id: "c1", feature_id: "api_calls", value: "1" }, { idempotencyKey: "safe-retry-1" });
    sockets[0].close();
    const [readDiscRes, keyedDiscRes] = await Promise.all([pReadDisc, pKeyedDisc]);
    assert.equal(readDiscRes.allowed, true);
    assert.equal(keyedDiscRes.event_seq, 15);
    assert.equal(httpCalls.length, 5);
    // Reopen socket and test un-keyed mutation disconnect -> fail closed.
    client.watch(["c1"]);
    const ws2 = sockets[1];
    ws2.open();
    ws2.emit({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 15,
        max_watched_customers: 10_000,
        rpc_enabled: true,
    });
    const pUnkeyedDisc = client.track({ customer_id: "c1", feature_id: "api_calls", value: "2" });
    ws2.close();
    await assert.rejects(() => pUnkeyedDisc, /closed while request was in flight/);
    assert.equal(httpCalls.length, 5);
    // 7. Explicit per-call apiKey override always uses HTTP.
    await client.createFeature({ id: "feat", kind: "metered" });
    // Not sent over closed ws2 anyway, verify with open ws3:
    client.watch(["c1"]);
    const ws3 = sockets[2];
    ws3.open();
    ws3.emit({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 15,
        max_watched_customers: 10_000,
        rpc_enabled: true,
    });
    const beforeCalls = httpCalls.length;
    await client.track({ customer_id: "c1", feature_id: "api_calls", value: "1" }, { apiKey: "sk_override" });
    assert.equal(httpCalls.length, beforeCalls + 1);
    assert.equal(httpCalls.at(-1).headers["authorization"], "Bearer sk_override");
    client.close();
    // 8. wsRpc: false keeps RPCs on HTTP while cache WS remains active;
    //    cache: { enabled: false }, wsRpc: true opens WS RPC without customer watches.
    const optOutSockets = [];
    const optOutClient = new AttosClient({
        baseUrl: "http://127.0.0.1:8080",
        apiKey: "sk_live_opt_out",
        fetch: mockFetch,
        wsRpc: false,
        webSocketFactory: (url, headers) => {
            const ws = new FakeWebSocket(url, headers);
            optOutSockets.push(ws);
            return ws;
        },
        cache: { eagerConnect: true },
    });
    optOutSockets[0].open();
    optOutSockets[0].emit({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 1,
        max_watched_customers: 10_000,
        rpc_enabled: true,
    });
    const beforeOptOut = httpCalls.length;
    await optOutClient.track({ customer_id: "c1", feature_id: "api_calls", value: "1" });
    assert.equal(httpCalls.length, beforeOptOut + 1);
    assert.equal(optOutSockets[0].sent.some((m) => m.type === "request"), false);
    optOutClient.close();
    const rpcOnlySockets = [];
    const rpcOnlyClient = new AttosClient({
        baseUrl: "http://127.0.0.1:8080",
        apiKey: "sk_live_rpc_only",
        fetch: mockFetch,
        wsRpc: true,
        cache: { enabled: false, eagerConnect: true },
        webSocketFactory: (url, headers) => {
            const ws = new FakeWebSocket(url, headers);
            rpcOnlySockets.push(ws);
            return ws;
        },
    });
    rpcOnlySockets[0].open();
    rpcOnlySockets[0].emit({
        type: "hello",
        protocol_version: 1,
        org_idx: 1,
        env: "live",
        recording_id: 7,
        event_seq: 1,
        max_watched_customers: 10_000,
        rpc_enabled: true,
    });
    const pRpcOnly = rpcOnlyClient.track({ customer_id: "c_rpc", feature_id: "api_calls", value: "2" });
    const rpcOnlyReq = rpcOnlySockets[0].sent.find((m) => m.type === "request");
    assert.ok(rpcOnlyReq);
    assert.equal(rpcOnlySockets[0].sent.some((m) => m.type === "subscribe"), false);
    rpcOnlySockets[0].emit({
        type: "response",
        id: rpcOnlyReq.id,
        status: 200,
        body: {
            credited_feature_idx: 1,
            deducted: "2",
            remaining_after: "98",
            replayed: false,
            event_seq: 50,
        },
    });
    const rpcOnlyRes = await pRpcOnly;
    assert.equal(rpcOnlyRes.deducted, "2");
    rpcOnlyClient.close();
});
function decodeMaskedWsTextFrames(chunk) {
    const out = [];
    let pos = 0;
    while (pos + 2 <= chunk.length) {
        const lenByte = chunk[pos + 1] & 0x7f;
        let hdrLen = 2;
        let len = lenByte;
        if (lenByte === 126) {
            len = chunk.readUInt16BE(pos + 2);
            hdrLen = 4;
        }
        const mask = chunk.subarray(pos + hdrLen, pos + hdrLen + 4);
        const payload = Buffer.alloc(len);
        for (let i = 0; i < len; i++) {
            payload[i] = chunk[pos + hdrLen + 4 + i] ^ mask[i % 4];
        }
        out.push(payload.toString("utf8"));
        pos += hdrLen + 4 + len;
    }
    return out;
}
test("AttosClient executes real RFC 6455 loopback WS RPC end-to-end", async () => {
    const upgraded = new Set();
    let httpCount = 0;
    const server = http.createServer((_req, res) => {
        httpCount += 1;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
    });
    server.on("upgrade", (req, socket) => {
        upgraded.add(socket);
        socket.on("close", () => upgraded.delete(socket));
        const key = req.headers["sec-websocket-key"];
        const accept = createHash("sha1")
            .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
            .digest("base64");
        socket.write([
            "HTTP/1.1 101 Switching Protocols",
            "Upgrade: websocket",
            "Connection: Upgrade",
            `Sec-WebSocket-Accept: ${accept}`,
            "",
            "",
        ].join("\r\n"));
        socket.write(encodeWsTextFrame(Buffer.from(JSON.stringify({
            type: "hello",
            protocol_version: 1,
            org_idx: 1,
            env: "sandbox",
            recording_id: 1,
            event_seq: 1,
            max_watched_customers: 10000,
            rpc_enabled: true,
            max_in_flight_requests: 64,
        }))));
        socket.on("data", (buf) => {
            for (const raw of decodeMaskedWsTextFrames(buf)) {
                const msg = JSON.parse(raw);
                if (msg.type === "request" && msg.id) {
                    socket.write(encodeWsTextFrame(Buffer.from(JSON.stringify({
                        type: "response",
                        id: msg.id,
                        status: 200,
                        body: {
                            credited_feature_idx: 1,
                            deducted: "4",
                            remaining_after: "96",
                            replayed: false,
                            event_seq: 77,
                        },
                    }))));
                }
            }
        });
        socket.on("error", () => { });
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    assert.ok(addr && typeof addr !== "string");
    const client = new AttosClient({
        baseUrl: `http://127.0.0.1:${addr.port}`,
        apiKey: "sk_test_loopback_rpc",
        cache: { eagerConnect: true },
    });
    try {
        const deadline = Date.now() + 3_000;
        while (!client.cache.isConnected() && Date.now() < deadline) {
            await new Promise((r) => setTimeout(r, 10));
        }
        const res = await client.track({
            customer_id: "c_loop",
            feature_id: "api_calls",
            value: "4",
        });
        assert.equal(res.deducted, "4");
        assert.equal(res.event_seq, 77);
        assert.equal(httpCount, 0);
    }
    finally {
        client.close();
        for (const s of upgraded) {
            s.destroy();
        }
        server.closeAllConnections();
        await new Promise((resolve) => server.close(() => resolve()));
    }
});
test("AttosClient analytics methods and withReservation/runOutcome handle confirm, override, release, and errors", async () => {
    const calls = [];
    let checkAllowed = true;
    const client = new AttosClient({
        baseUrl: "https://api.example.com",
        apiKey: "sk_test_outcome",
        cache: { enabled: false },
        fetch: async (input, init) => {
            const path = new URL(String(input)).pathname;
            const body = JSON.parse(String(init?.body ?? "{}"));
            const hdrs = new Headers(init?.headers);
            calls.push({ path, body, idem: hdrs.get("idempotency-key") });
            if (path === "/v1/balances.check") {
                return new Response(JSON.stringify({
                    allowed: checkAllowed,
                    unlimited: false,
                    granted: checkAllowed ? "100" : "0",
                    usage: "0",
                    remaining: checkAllowed ? "100" : "0",
                    credit_system_idx: 0,
                    replayed: false,
                    event_seq: 0,
                    served_by: "core",
                }), { status: 200 });
            }
            if (path === "/v1/balances.reserve") {
                return new Response(JSON.stringify({
                    lock_id: 9,
                    credited_feature_idx: 1,
                    reserved_grant: String(body.required ?? "10"),
                    expires_at_ms: Number(body.expires_at_ms ?? 0),
                    replayed: false,
                    event_seq: 11,
                }), { status: 200 });
            }
            if (path === "/v1/balances.track_tokens") {
                return new Response(JSON.stringify({
                    credited_feature_idx: 1,
                    deducted: "2",
                    remaining_after: "98",
                    replayed: false,
                    event_seq: 12,
                }), { status: 200 });
            }
            if (path === "/v1/balances.finalize") {
                return new Response(JSON.stringify({
                    lock_id: 9,
                    reason: body.action === "release" ? "released" : "confirmed",
                    credited_feature_idx: 1,
                    confirmed_grant: body.action === "release" ? "0" : String(body.override_value ?? "10"),
                    released_grant: body.action === "release" ? "10" : "0",
                    replayed: false,
                    event_seq: 13,
                }), { status: 200 });
            }
            return new Response(JSON.stringify({ ok: true, path }), { status: 200 });
        },
    });
    // 1. withReservation confirms with token tracking and deterministic idempotency keys
    const receipt = await client.withReservation({
        customer_id: "c1",
        feature_id: "ai_credits",
        lock_key: "lk_1",
        required: "10",
        precheck: true,
    }, async (ctx) => {
        await ctx.trackTokens({ model_id: "gpt-4o", input_tokens: 100, output_tokens: 50 });
        return "resolved";
    });
    assert.equal(receipt.value, "resolved");
    assert.equal(receipt.tokenUsages.length, 1);
    assert.deepEqual(calls.map((c) => [c.path, c.idem]), [
        ["/v1/balances.check", null],
        ["/v1/balances.reserve", "outcome:lk_1:reserve"],
        ["/v1/balances.track_tokens", "outcome:lk_1:tokens:1"],
        ["/v1/balances.finalize", "outcome:lk_1:finalize"],
    ]);
    assert.equal(calls[3].body.action, "confirm");
    // 2. runOutcome supports override_value and non-billable release
    calls.length = 0;
    const ov = await client.runOutcome({ customer_id: "c1", feature_id: "ai_credits", lock_key: "lk_2", required: "10" }, () => ({ value: 42, override_value: "3" }));
    assert.equal(ov.value, 42);
    assert.equal(calls[1].body.override_value, "3");
    calls.length = 0;
    const rel = await client.runOutcome({ customer_id: "c1", feature_id: "ai_credits", lock_key: "lk_3", required: "10" }, () => ({ value: "escalated", billable: false }));
    assert.equal(rel.value, "escalated");
    assert.equal(calls[1].body.action, "release");
    const plainObj = await client.runOutcome({ customer_id: "c1", feature_id: "ai_credits", lock_key: "lk_4", required: "10" }, () => ({ value: "plain" }));
    assert.equal(plainObj.value, "plain");
    // 3. Thrown error automatically releases lock and rethrows
    calls.length = 0;
    await assert.rejects(() => client.withReservation({ customer_id: "c1", feature_id: "ai_credits", lock_key: "lk_err", required: "10" }, () => {
        throw new Error("agent_failed");
    }), /agent_failed/);
    assert.equal(calls.length, 2);
    assert.equal(calls[1].body.action, "release");
    // 4. Precheck denial throws OutcomeDeniedError without reserve
    calls.length = 0;
    checkAllowed = false;
    await assert.rejects(() => client.withReservation({
        customer_id: "c1",
        feature_id: "ai_credits",
        lock_key: "lk_denied",
        required: "10",
        precheck: true,
    }, () => "unreachable"), (err) => err instanceof Error && err.name === "OutcomeDeniedError");
    assert.equal(calls.length, 1);
    // 5. Analytics methods hit the 5 new routes
    calls.length = 0;
    await client.upsertAnalyticsRates({
        rates: [{ kind: "provider_cost", feature_id: "tokens", unit_amount: "0.5" }],
    });
    await client.listAnalyticsRates({});
    await client.queryMargin({ from_ms: 1, to_ms: 2 });
    await client.queryRunway({});
    await client.runBacktest({ candidates: [] });
    await client.previewChangePlan({ customer_id: "c1", sub_idx: 1, plan_id: "pro" });
    await client.settleInvoice({
        customer_id: "c1",
        invoice_id: 42,
        outcome: "paid",
        settlement_rail: "ach",
        settlement_reference: "ACH-123",
    });
    await client.getTrustTiers();
    await client.setTrustTiers({ enabled: true, tiers: [] });
    await client.receivables({ limit: 10 });
    await client.listSettlementProviders();
    await client.connectSettlementProvider({
        provider: "showback",
        config: { auto_settle_showback: true },
    });
    await client.disconnectSettlementProvider({ provider: "showback" });
    await client.setSettlementSettings({ default_provider: "stripe" });
    await client.setCustomerBillingProfile({
        customer_id: "c1",
        settlement_provider: "invoice_bank",
    });
    await client.exportErpJournal({ from_ms: 0, to_ms: 1000, format: "csv" });
    await client.exportRevRec({ from_ms: 0, to_ms: 1000, breakage_policy: "on_expiry", format: "csv" });
    await client.getCustomerStatement({ customer_id: "c1", from_ms: 0, to_ms: 1000, format: "csv" });
    await client.getRoutingPolicy();
    await client.setRoutingPolicy({
        policy: {
            enabled: true,
            objective: "max_net_revenue",
            failover_enabled: true,
            max_failover_attempts: 2,
            default_auth_rate_bps: 9600,
            auth_rate_prior_weight: 20,
            rules: [],
            fee_schedules: [],
            fallback_order: ["stripe", "whop", "adyen", "invoice_bank"],
        },
    });
    await client.simulateRouting({ amount: "50", currency: "USD", rail: "card" });
    await client.routingSavings({ limit: 10 });
    await client.createCheckoutSession({
        customer_id: "c1",
        mode: "subscription",
        plan_id: "pro",
        success_url: "https://app.example.com/ok",
        cancel_url: "https://app.example.com/cancel",
    });
    await client.createPortalSession({
        customer_id: "c1",
        return_url: "https://app.example.com/billing",
    });
    await client.createCustomerSessionToken({ customer_id: "c1" });
    await client.listWebhooks();
    await client.createWebhook({ url: "https://example.com/hook", events: ["invoice.settled"] });
    await client.deleteWebhook({ webhook_id: "whk_1" });
    await client.listWebhookDeliveries({});
    await client.createAdjustment({
        customer_id: "c1",
        feature_id: "ai_credits",
        kind: "credit_memo",
        amount: "10",
        reason: "SLA credit",
    });
    await client.listAdjustments({});
    assert.deepEqual(calls.map((c) => c.path), [
        "/v1/analytics.rates.upsert",
        "/v1/analytics.rates.list",
        "/v1/analytics.margin",
        "/v1/analytics.runway",
        "/v1/analytics.backtest",
        "/v1/billing.preview_change_plan",
        "/v1/invoices.settle",
        "/v1/billing.trust_tiers.get",
        "/v1/billing.trust_tiers.set",
        "/v1/analytics.receivables",
        "/v1/org.settlement.list",
        "/v1/org.settlement.connect",
        "/v1/org.settlement.disconnect",
        "/v1/org.settlement.settings.set",
        "/v1/customers.billing_profile.set",
        "/v1/analytics.erp_journal",
        "/v1/analytics.rev_rec",
        "/v1/customers.statement",
        "/v1/org.routing.get",
        "/v1/org.routing.set",
        "/v1/org.routing.simulate",
        "/v1/analytics.routing_savings",
        "/v1/billing.checkout_session",
        "/v1/billing.portal_session",
        "/v1/customers.session_token",
        "/v1/org.webhooks.list",
        "/v1/org.webhooks.create",
        "/v1/org.webhooks.delete",
        "/v1/org.webhooks.deliveries",
        "/v1/billing.adjustments.create",
        "/v1/billing.adjustments.list",
    ]);
});
test("new 14 SDK methods, binary invoice PDF, and Stripe/Lago compat shims with flush", async () => {
    const seen = [];
    const pdfBytes = new Uint8Array([0x25, 0x50, 0x44, 0x46, 0xff, 0x00, 0xfe]);
    const fakeFetch = async (input, init) => {
        const url = new URL(String(input));
        seen.push(`${init?.method ?? "GET"} ${url.pathname}`);
        if (url.pathname.endsWith("/pdf")) {
            return new Response(pdfBytes, { status: 200, headers: { "content-type": "application/pdf" } });
        }
        return new Response(JSON.stringify({ ok: true, event_seq: 1, vaults: [], instruments: [], payment_methods: [], items: [], features: [], plans: [], accepted: 1, replayed: 0, failed: 0, results: [] }), {
            status: 200,
            headers: { "content-type": "application/json" },
        });
    };
    const { createStripeCompatClient, createLagoCompatClient } = await import("../src/index.js");
    const client = new AttosClient({ baseUrl: "http://127.0.0.1:1", apiKey: "sk_test", cache: { enabled: false }, fetch: fakeFetch });
    await client.getCatalog();
    await client.adoptBilling({ customer_id: "c1", plan_id: "p1", period_start_ms: 1 });
    await client.cancelBilling({ customer_id: "c1", sub_idx: 2, mode: "immediate" });
    await client.changePlan({ customer_id: "c1", sub_idx: 2, plan_id: "p2", timing: "immediate", mode: "immediate" });
    const gotPdf = await client.getInvoicePdf("inv/1");
    assert.deepEqual(gotPdf, pdfBytes);
    await client.listDisplayNames();
    await client.setDisplayName({ resource_kind: "customer", resource_id: "c1", display_name: "Acme" });
    await client.listVaultProviders();
    await client.connectVaultProvider({ provider: "vgs", credentials: { api_key: "k" } });
    await client.disconnectVaultProvider({ provider: "vgs" });
    await client.upsertCustomerVaultInstrument({ customer_id: "c1", vault_provider: "vgs", vault_token_id: "tok_1" });
    await client.listCustomerVaultInstruments({ customer_id: "c1" });
    await client.upsertCustomerPaymentMethod({ customer_id: "c1", provider: "adyen", external_customer_id: "sh_1", external_payment_method_id: "pm_1" });
    await client.listCustomerPaymentMethods({ customer_id: "c1" });
    assert.equal(seen.includes("GET /v1/invoices/inv%2F1/pdf"), true);
    assert.equal(seen.length, 14);
    const stripeCompat = createStripeCompatClient(client, {
        featureIdMap: { tokens: "llm_tokens" },
        primary: { billing: { meterEvents: { create: async () => ({ id: "me_1" }) } } },
    });
    await stripeCompat.billing.meterEvents.create({ event_name: "tokens", payload: { customer_id: "c1", value: "5" } });
    await stripeCompat.flush();
    const lagoCompat = createLagoCompatClient(client, {
        featureIdMap: { calls: "api_calls" },
        primary: { events: { create: async () => ({ ok: true }) } },
    });
    await lagoCompat.events.create({ event: { transaction_id: "t1", external_customer_id: "c1", code: "calls" } });
    await lagoCompat.flush();
    assert.equal(seen.includes("POST /compat/stripe/v1/billing/meter_events"), true);
    assert.equal(seen.includes("POST /compat/lago/api/v1/events"), true);
});
test("StreamConnection handles numeric timer IDs via Deno.unrefTimer and without Deno", async () => {
    const origSetTimeout = globalThis.setTimeout;
    const origClearTimeout = globalThis.clearTimeout;
    const g = globalThis;
    const hadDeno = Object.prototype.hasOwnProperty.call(g, "Deno");
    const origDeno = g.Deno;
    const cleared = [];
    let nextTimerId = 101;
    globalThis.setTimeout = ((_fn, _ms) => {
        return nextTimerId++;
    });
    globalThis.clearTimeout = ((id) => {
        if (typeof id === "number") {
            cleared.push(id);
        }
    });
    try {
        // Case A: Deno runtime (numeric timer IDs + Deno.unrefTimer)
        const unreffed = [];
        g.Deno = {
            unrefTimer: (id) => {
                unreffed.push(id);
            },
        };
        const socketsA = [];
        const connA = new StreamConnection({
            baseUrl: "http://127.0.0.1:8080",
            apiKey: "sk_test_deno",
            cache: new CustomerStreamCache(),
            webSocketFactory: (url, headers) => {
                const ws = new FakeWebSocket(url, headers);
                socketsA.push(ws);
                return ws;
            },
        });
        connA.ensureConnected();
        const wsA = socketsA[0];
        wsA.open();
        wsA.emit({
            type: "hello",
            protocol_version: 1,
            org_idx: 1,
            env: "sandbox",
            recording_id: 1,
            event_seq: 1,
            max_watched_customers: 100,
            rpc_enabled: true,
            max_in_flight_requests: 8,
        });
        const reqPromiseA = connA.sendRequest("/v1/balances.check", {}, undefined, 5_000);
        wsA.close();
        const attemptA = await reqPromiseA;
        assert.equal(attemptA.kind, "disconnected");
        assert.deepEqual(unreffed, [101, 102]);
        connA.close();
        assert.deepEqual(cleared, [101, 102]);
        // Case B: Browser/Worker runtime (numeric timer IDs, no Deno global)
        delete g.Deno;
        const socketsB = [];
        const connB = new StreamConnection({
            baseUrl: "http://127.0.0.1:8080",
            apiKey: "sk_test_browser",
            cache: new CustomerStreamCache(),
            webSocketFactory: (url, headers) => {
                const ws = new FakeWebSocket(url, headers);
                socketsB.push(ws);
                return ws;
            },
        });
        connB.ensureConnected();
        const wsB = socketsB[0];
        wsB.open();
        wsB.emit({
            type: "hello",
            protocol_version: 1,
            org_idx: 1,
            env: "sandbox",
            recording_id: 1,
            event_seq: 1,
            max_watched_customers: 100,
            rpc_enabled: true,
            max_in_flight_requests: 8,
        });
        const reqPromiseB = connB.sendRequest("/v1/balances.check", {}, undefined, 5_000);
        wsB.close();
        const attemptB = await reqPromiseB;
        assert.equal(attemptB.kind, "disconnected");
        connB.close();
        assert.deepEqual(cleared, [101, 102, 103, 104]);
    }
    finally {
        globalThis.setTimeout = origSetTimeout;
        globalThis.clearTimeout = origClearTimeout;
        if (hadDeno) {
            g.Deno = origDeno;
        }
        else {
            delete g.Deno;
        }
    }
});
