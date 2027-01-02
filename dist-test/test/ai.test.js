import assert from "node:assert/strict";
import test from "node:test";
import { AttosApiError, AttosClient, attosVercelAiMiddleware, computeTokenCredits, fetchCustomerSession, fetchCustomerStatement, formatQuanta, subscribeCustomerBalance, wrapMcpTool, } from "../src/index.js";
test("formatQuanta formats exact 10^9 BigInt values without floats", () => {
    assert.equal(formatQuanta(0n), "0");
    assert.equal(formatQuanta(1000000000n), "1");
    assert.equal(formatQuanta(1500000000n), "1.5");
    assert.equal(formatQuanta(-1234567890n), "-1.23456789");
});
test("computeTokenCredits uses exact integer math and rejects invalid inputs", () => {
    assert.equal(computeTokenCredits({ inputTokens: 1_000, outputTokens: 2_000, cachedInputTokens: 500, reasoningTokens: 100 }, {
        inputPerMillion: "1000",
        outputPerMillion: "3000",
        cachedInputPerMillion: "200",
        reasoningPerMillion: "5000",
    }), "7.6");
    assert.throws(() => computeTokenCredits({ inputTokens: -1 }, { inputPerMillion: "1000", outputPerMillion: "3000" }));
});
test("attosVercelAiMiddleware reserves, settles generate/stream usage, and releases on error", async () => {
    const calls = [];
    const client = new AttosClient({
        baseUrl: "https://api.example.com",
        apiKey: "sk_test",
        cache: { enabled: false },
        wsRpc: false,
        fetch: async (input, init) => {
            const path = new URL(String(input)).pathname;
            const body = JSON.parse(String(init?.body ?? "{}"));
            calls.push({ path, body });
            if (path === "/v1/balances.reserve") {
                return new Response(JSON.stringify({
                    lock_id: 1,
                    reserved_grant: "20",
                    expires_at_ms: Date.now() + 60_000,
                    replayed: false,
                    event_seq: 1,
                }), { status: 200 });
            }
            return new Response(JSON.stringify({
                lock_id: 1,
                reason: "confirmed",
                confirmed_grant: "0",
                released_grant: "0",
                replayed: false,
                event_seq: 2,
            }), { status: 200 });
        },
    });
    let seq = 0;
    const mw = attosVercelAiMiddleware({
        client,
        customerId: "ws_1",
        featureId: "ai_credits",
        estimatedCredits: "20",
        pricing: { inputPerMillion: "1000", outputPerMillion: "3000" },
        lockKeyFactory: () => `lk_${++seq}`,
    });
    // wrapGenerate confirm
    await mw.wrapGenerate({
        doGenerate: async () => ({ usage: { inputTokens: 1_000, outputTokens: 2_000 } }),
    });
    assert.equal(calls[0]?.path, "/v1/balances.reserve");
    assert.equal(calls[1]?.path, "/v1/balances.finalize");
    assert.equal(calls[1]?.body["action"], "confirm");
    assert.equal(calls[1]?.body["override_value"], "7");
    // wrapGenerate error -> release
    await assert.rejects(() => mw.wrapGenerate({
        doGenerate: async () => {
            throw new Error("provider boom");
        },
    }));
    assert.equal(calls[3]?.body["action"], "release");
    // wrapStream confirm on finish chunk
    const streamRes = await mw.wrapStream({
        doStream: async () => ({
            stream: new ReadableStream({
                start(controller) {
                    controller.enqueue({ type: "text-delta", text: "hi" });
                    controller.enqueue({
                        type: "finish",
                        usage: { promptTokens: 2_000, completionTokens: 1_000 },
                    });
                    controller.close();
                },
            }),
        }),
    });
    const reader = streamRes.stream.getReader();
    while (!(await reader.read()).done) {
        // Drain stream.
    }
    assert.equal(calls[5]?.body["action"], "confirm");
    assert.equal(calls[5]?.body["override_value"], "5");
    // Eagerly reject invalid pricing without issuing reserve.
    const callsBefore = calls.length;
    assert.throws(() => attosVercelAiMiddleware({
        client,
        customerId: "ws_1",
        featureId: "ai_credits",
        estimatedCredits: "20",
        pricing: { inputPerMillion: "-1", outputPerMillion: "3000" },
    }));
    assert.equal(calls.length, callsBefore);
    // wrapStream cancel propagates upstream cancellation and releases hold.
    let upstreamCanceled = false;
    const cancelRes = await mw.wrapStream({
        doStream: async () => ({
            stream: new ReadableStream({
                pull(controller) {
                    controller.enqueue({ type: "text-delta", text: "chunk" });
                },
                cancel() {
                    upstreamCanceled = true;
                },
            }),
        }),
    });
    const cancelReader = cancelRes.stream.getReader();
    await cancelReader.read();
    await cancelReader.cancel("client_abort");
    assert.equal(upstreamCanceled, true);
    assert.equal(calls[calls.length - 1]?.body["action"], "release");
});
test("wrapMcpTool returns isError on 402 and confirms on success", async () => {
    let rejectReserve = true;
    const client = new AttosClient({
        baseUrl: "https://api.example.com",
        apiKey: "sk_test",
        cache: { enabled: false },
        wsRpc: false,
        fetch: async (input) => {
            const path = new URL(String(input)).pathname;
            if (path === "/v1/balances.reserve" && rejectReserve) {
                return new Response(JSON.stringify({ error: "insufficient_balance" }), { status: 402 });
            }
            if (path === "/v1/balances.reserve") {
                return new Response(JSON.stringify({
                    lock_id: 7,
                    reserved_grant: "2",
                    expires_at_ms: Date.now() + 60_000,
                    replayed: false,
                    event_seq: 1,
                }), { status: 200 });
            }
            return new Response(JSON.stringify({
                lock_id: 7,
                reason: "confirmed",
                confirmed_grant: "2",
                released_grant: "0",
                replayed: false,
                event_seq: 2,
            }), { status: 200 });
        },
    });
    const wrapped = wrapMcpTool({
        client,
        customerId: "ws_1",
        featureId: "ai_credits",
        cost: "2",
        deniedMessage: "Top up required.",
    }, async (args) => ({ content: [{ type: "text", text: `ok:${args.q}` }] }));
    const denied = await wrapped({ q: "hello" });
    assert.deepEqual(denied, {
        isError: true,
        content: [{ type: "text", text: "Top up required." }],
    });
    rejectReserve = false;
    const allowed = await wrapped({ q: "hello" });
    assert.deepEqual(allowed, { content: [{ type: "text", text: "ok:hello" }] });
});
test("embed helpers fetch customer session and subscribe over scoped WebSocket", async () => {
    const snap = await fetchCustomerSession("https://api.example.com", "cses_abc", {
        fetch: async (input, init) => {
            assert.equal(String(input), "https://api.example.com/v1/customers.session.get");
            assert.equal(new Headers(init?.headers).get("authorization"), "Bearer cses_abc");
            return new Response(JSON.stringify({
                customer_id: "ws_1",
                scopes: ["balances:read"],
                subscriptions: [],
                balances: [],
                invoices: [],
                plans: [],
            }), { status: 200 });
        },
    });
    assert.equal(snap.customer_id, "ws_1");
    const listeners = new Map();
    let urlSeen = "";
    const sent = [];
    let receivedId = "";
    const sub = subscribeCustomerBalance({
        baseUrl: "https://api.example.com",
        sessionToken: "cses_abc",
        customerId: "ws_1",
        onSnapshot: (cust) => {
            receivedId = cust.id;
        },
        webSocketFactory: (url) => {
            urlSeen = url;
            return {
                readyState: 1,
                addEventListener: (t, fn) => listeners.set(t, [...(listeners.get(t) ?? []), fn]),
                send: (d) => sent.push(d),
                close: () => { },
            };
        },
    });
    assert.equal(urlSeen, "wss://api.example.com/v1/stream?token=cses_abc");
    for (const fn of listeners.get("open") ?? [])
        fn({});
    assert.equal(sent[0], JSON.stringify({ type: "subscribe", customer_ids: ["ws_1"] }));
    for (const fn of listeners.get("message") ?? []) {
        fn({ data: JSON.stringify({ type: "snapshot", customer: { id: "ws_1" } }) });
    }
    assert.equal(receivedId, "ws_1");
    sub.close();
    await assert.rejects(() => fetchCustomerSession("https://api.example.com", "cses_bad", {
        fetch: async () => new Response(JSON.stringify({ error: "unauthorized" }), { status: 401 }),
    }), AttosApiError);
    const stmt = await fetchCustomerStatement("https://api.example.com", "cses_abc", { from_ms: 1000, to_ms: 5000, format: "csv" }, {
        fetch: async (input, init) => {
            assert.equal(String(input), "https://api.example.com/v1/customers.session.statement");
            assert.equal(new Headers(init?.headers).get("authorization"), "Bearer cses_abc");
            assert.deepEqual(JSON.parse(String(init?.body)), {
                from_ms: 1000,
                to_ms: 5000,
                format: "csv",
            });
            return new Response(JSON.stringify({
                customer_id: "ws_1",
                from_ms: 1000,
                to_ms: 5000,
                format: "csv",
                balance_source: "replica",
                as_of_event_seq: 10,
                conservation_ok: true,
                truncated: false,
                total_in_window: 0,
                summary: [],
                entries: [],
                next_before_seq: null,
                next_before_slice_idx: null,
                checksum_sha256: "abc123",
                csv: "timestamp_ms\n",
            }), { status: 200 });
        },
    });
    assert.equal(stmt.conservation_ok, true);
    assert.equal(stmt.checksum_sha256, "abc123");
});
