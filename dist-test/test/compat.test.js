import assert from "node:assert/strict";
import test from "node:test";
import { createMetronomeCompatClient, createOrbCompatClient } from "../src/compat.js";
test("createMetronomeCompatClient remaps ids, passes value property header, and mirrors without blocking primary", async () => {
    const calls = [];
    const fakeAttos = {
        async postRaw(path, body, opts) {
            calls.push({ path, body, headers: opts?.headers });
            return {
                provider: "metronome",
                accepted: 1,
                replayed: 0,
                failed: 0,
                results: [],
            };
        },
    };
    const cutover = createMetronomeCompatClient(fakeAttos, {
        valueProperty: "tokens",
        customerIdMap: { m_cust_1: "acme" },
        featureIdMap: { llm_usage: "ai_tokens" },
    });
    const res = await cutover.v1.usage.ingest([
        {
            customer_id: "m_cust_1",
            event_type: "llm_usage",
            transaction_id: "tx_1",
            properties: { tokens: 500 },
        },
    ]);
    assert.equal(res.accepted, 1);
    assert.equal(calls[0]?.path, "/compat/metronome/v1/ingest");
    assert.deepEqual(calls[0]?.headers, { "x-attos-value-property": "tokens" });
    const sent = calls[0]?.body;
    assert.equal(sent[0]?.customer_id, "acme");
    assert.equal(sent[0]?.event_type, "ai_tokens");
    let shadowErr;
    const failingAttos = {
        async postRaw() {
            throw new Error("shadow down");
        },
    };
    const shadow = createMetronomeCompatClient(failingAttos, {
        onShadowError: (err) => {
            shadowErr = err;
        },
        primary: {
            v1: {
                usage: {
                    async ingest() {
                        return { ok: true };
                    },
                },
            },
        },
    });
    const primaryOut = await shadow.v1.usage.ingest([
        { customer_id: "c", event_type: "e", transaction_id: "tx_2" },
    ]);
    await new Promise((r) => setTimeout(r, 10));
    assert.deepEqual(primaryOut, { ok: true });
    assert.equal(shadowErr.message, "shadow down");
});
test("createOrbCompatClient sends mapped events to /compat/orb/v1/events", async () => {
    let capturedPath = "";
    let capturedBody;
    const fakeAttos = {
        async postRaw(path, body) {
            capturedPath = path;
            capturedBody = body;
            return {
                provider: "orb",
                accepted: 1,
                replayed: 0,
                failed: 0,
                validation_failed: [],
                results: [],
            };
        },
    };
    const orb = createOrbCompatClient(fakeAttos, {
        customerIdMap: { orb_1: "acme" },
        featureIdMap: { req: "api_requests" },
    });
    await orb.events.ingest({
        events: [
            { idempotency_key: "k1", external_customer_id: "orb_1", event_name: "req", properties: { quantity: 3 } },
        ],
    });
    assert.equal(capturedPath, "/compat/orb/v1/events");
    const payload = capturedBody;
    assert.equal(payload.events[0]?.external_customer_id, "acme");
    assert.equal(payload.events[0]?.event_name, "api_requests");
});
test("createMetronomeCompatClient isolates sync throws and throwing onShadowError callbacks", async () => {
    const throwingAttos = {
        postRaw() {
            throw new Error("sync boom");
        },
    };
    const client = createMetronomeCompatClient(throwingAttos, {
        primary: {
            v1: {
                usage: {
                    async ingest() {
                        return "primary-ok";
                    },
                },
            },
        },
        onShadowError: () => {
            throw new Error("callback boom");
        },
    });
    const out = await client.v1.usage.ingest([
        { customer_id: "c1", event_type: "e1", transaction_id: "tx1" },
    ]);
    assert.equal(out, "primary-ok");
});
