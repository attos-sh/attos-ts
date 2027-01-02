import assert from "node:assert/strict";
import test from "node:test";
import {
  createMigrationShadowBridge,
  type BalancesCheckResponse,
  type BalancesTrackResponse,
  type ParityTraceRecord,
} from "../src/index.js";

test("MigrationShadowBridge switches from shadow to cutover and optional rollback shadow", async () => {
  const records: ParityTraceRecord[] = [];
  const bridge = createMigrationShadowBridge({
    sink: (_line, rec) => {
      records.push(rec);
    },
    idFactory: () => "req-1",
  });

  const legacyCheck: BalancesCheckResponse = {
    allowed: true,
    unlimited: false,
    granted: "100",
    usage: "10",
    remaining: "90",
    credit_system_idx: 1,
    replayed: false,
    event_seq: 1,
  };
  const attosCheck: BalancesCheckResponse = {
    allowed: true,
    unlimited: false,
    granted: "100",
    usage: "12",
    remaining: "88",
    credit_system_idx: 1,
    replayed: false,
    event_seq: 2,
  };

  assert.equal(bridge.phase, "shadow");
  const shadowRes = await bridge.check(
    { customer_id: "c1", feature_id: "api_calls", required: "1" },
    async () => legacyCheck,
    async () => attosCheck,
  );
  await bridge.flush();
  assert.equal(shadowRes.remaining, "90");
  assert.equal(records.length, 1);
  assert.equal(records[0]?.primary.remaining, "90");
  assert.equal(records[0]?.candidate?.remaining, "88");

  let legacyCalls = 0;
  bridge.setPhase("cutover");
  assert.equal(bridge.phase, "cutover");
  const cutoverRes = await bridge.check(
    { customer_id: "c1", feature_id: "api_calls", required: "1" },
    async () => {
      legacyCalls += 1;
      return legacyCheck;
    },
    async () => attosCheck,
  );
  assert.equal(cutoverRes.remaining, "88");
  assert.equal(legacyCalls, 0);

  const trackRes: BalancesTrackResponse = {
    credited_feature_idx: 1,
    deducted: "1",
    remaining_after: "87",
    replayed: false,
    event_seq: 3,
  };
  const rollbackBridge = createMigrationShadowBridge({
    phase: "cutover",
    shadowLegacyOnCutover: true,
    sink: (_line, rec) => {
      records.push(rec);
    },
    idFactory: () => "req-2",
  });
  const gotTrack = await rollbackBridge.track(
    { customer_id: "c1", feature_id: "api_calls", value: "1" },
    async () => ({ ...trackRes, remaining_after: "89" }),
    async () => trackRes,
  );
  await rollbackBridge.flush();
  assert.equal(gotTrack.remaining_after, "87");
  assert.equal(records.length, 2);
  assert.equal(records[1]?.primary.remaining, "87");
  assert.equal(records[1]?.candidate?.remaining, "89");
});
