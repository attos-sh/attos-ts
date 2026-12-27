# Attos TypeScript SDK (`@attos-sh/sdk`)

Deterministic sub-millisecond credit, entitlement, and usage metering client for [Attos](https://attos.sh) (`Node >= 22.0.0`, zero runtime dependencies, exact `BigInt` `10^9` quanta arithmetic, lazy WebSocket cache + fail-closed HTTP fallback).

- Docs & Agent Reference: https://attos.sh · https://docs.attos.sh/sdks/typescript/ · https://attos.sh/llms.txt
- Source Mirror: https://github.com/attos-sh/attos-ts

## Install

```sh
npm install @attos-sh/sdk
```

## Quickstart

```ts
import { AttosClient } from "@attos-sh/sdk";

const client = new AttosClient({
  baseUrl: process.env.ATTOS_GATEWAY_URL ?? "https://api.attos.sh",
  apiKey: process.env.ATTOS_API_KEY!,
  cache: { enabled: true },
});

const access = await client.check({
  customer_id: "cust_123",
  feature_id: "api_calls",
  required: "1",
});

if (access.allowed) {
  await client.track({
    customer_id: "cust_123",
    feature_id: "api_calls",
    value: "1",
  });
}

await client.runOutcome(
  { customer_id: "cust_123", feature_id: "ai_credits", hold: "5" },
  async (ctx) => {
    await ctx.trackTokens({ model: "gpt-4o", input_tokens: 1200, output_tokens: 300 });
    return { billable: true };
  },
);

client.close();
```
