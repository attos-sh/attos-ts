import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  CustomerStreamCache,
  parseQuanta,
  type BalancesCheckReq,
  type StreamServerFrame,
} from "../src/index.js";

interface QuantaCases {
  valid: [string, string][];
  invalid: string[];
}

type ConformanceStep =
  | { op: "frame"; frame: StreamServerFrame }
  | { op: "watch"; customer_ids: string[]; expect_evicted?: string[] }
  | { op: "watch_range"; prefix: string; count: number }
  | { op: "mutation"; customer_id: string; event_seq: number }
  | {
      op: "check";
      now_ms: number;
      idempotency_key?: string;
      request: BalancesCheckReq;
      expect:
        | { hit: false }
        | { hit: true; allowed: boolean; remaining: string; event_seq: number };
    }
  | { op: "get_cached"; now_ms: number; customer_id: string; expect_hit: boolean }
  | { op: "expect_watched"; customer_ids: string[] }
  | { op: "expect_min_seq"; customer_id: string; min_seq: number }
  | { op: "expect_subscribe_chunks"; sizes: number[]; first: string; last: string }
  | { op: "disconnect" }
  | { op: "expect_reconnect_query"; query: string };

interface ConformanceScenario {
  name: string;
  max_customers: number;
  steps: ConformanceStep[];
}

interface ConformanceSuite {
  version: number;
  quanta_cases: QuantaCases;
  scenarios: ConformanceScenario[];
}

function loadConformanceSuite(): ConformanceSuite {
  const candidates = [
    fileURLToPath(new URL("../../../conformance/stream-cache.json", import.meta.url)),
    fileURLToPath(new URL("../../conformance/stream-cache.json", import.meta.url)),
  ];
  const path = candidates.find((p) => existsSync(p));
  assert.ok(path, `unable to locate sdks/conformance/stream-cache.json in ${candidates.join(", ")}`);
  return JSON.parse(readFileSync(path, "utf8")) as ConformanceSuite;
}

const suite = loadConformanceSuite();

test("conformance: quanta_cases exact BigInt parsing", () => {
  assert.equal(suite.version, 1);
  for (const [raw, expectedScaled] of suite.quanta_cases.valid) {
    assert.equal(parseQuanta(raw), BigInt(expectedScaled), `expected valid quanta for '${raw}'`);
  }
  for (const bad of suite.quanta_cases.invalid) {
    assert.equal(parseQuanta(bad), null, `expected null for invalid quanta '${bad}'`);
  }
});

for (const scenario of suite.scenarios) {
  test(`conformance scenario: ${scenario.name}`, () => {
    const cache = new CustomerStreamCache({ maxCustomers: scenario.max_customers });
    for (const [idx, step] of scenario.steps.entries()) {
      const ctx = `${scenario.name} step[${idx}] (${step.op})`;
      switch (step.op) {
        case "frame":
          cache.applyServerFrame(step.frame);
          break;
        case "watch": {
          const res = cache.watch(step.customer_ids);
          if (step.expect_evicted !== undefined) {
            assert.deepEqual(res.evicted, step.expect_evicted, ctx);
          }
          break;
        }
        case "watch_range": {
          const ids = Array.from({ length: step.count }, (_, i) => `${step.prefix}${i}`);
          cache.watch(ids);
          break;
        }
        case "mutation":
          cache.noteMutationSeq(step.customer_id, step.event_seq);
          break;
        case "check": {
          const got = cache.evaluateLocalCheck(
            step.request,
            step.idempotency_key !== undefined
              ? { idempotencyKey: step.idempotency_key }
              : undefined,
            step.now_ms,
          );
          if (!step.expect.hit) {
            assert.equal(got, null, ctx);
          } else {
            assert.ok(got !== null, ctx);
            assert.equal(got.allowed, step.expect.allowed, ctx);
            assert.equal(got.remaining, step.expect.remaining, ctx);
            assert.equal(got.event_seq, step.expect.event_seq, ctx);
            assert.equal(got.served_by, "cache", ctx);
          }
          break;
        }
        case "get_cached": {
          const snap = cache.getCachedCustomer(step.customer_id, step.now_ms);
          assert.equal(snap !== null, step.expect_hit, ctx);
          break;
        }
        case "expect_watched":
          assert.deepEqual(cache.watchedIds(), step.customer_ids, ctx);
          break;
        case "expect_min_seq":
          assert.equal(cache.requiredMinSeq(step.customer_id), step.min_seq, ctx);
          break;
        case "expect_subscribe_chunks": {
          const chunks = cache.subscribeChunks();
          assert.deepEqual(
            chunks.map((c) => c.length),
            step.sizes,
            ctx,
          );
          assert.equal(chunks[0]?.[0], step.first, ctx);
          const lastChunk = chunks[chunks.length - 1];
          assert.equal(lastChunk?.[lastChunk.length - 1], step.last, ctx);
          break;
        }
        case "disconnect":
          cache.markDisconnected();
          break;
        case "expect_reconnect_query":
          assert.equal(cache.reconnectQuery(), step.query, ctx);
          break;
      }
    }
  });
}
