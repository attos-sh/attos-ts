# Attos TypeScript SDK (`@attos-sh/sdk`)

Deterministic sub-millisecond credit, entitlement, and usage metering client for [Attos](https://attos.sh) (`Node >= 22.0.0`, zero runtime dependencies, exact `BigInt` `10^9` quanta arithmetic, lazy WebSocket cache + fail-closed HTTP fallback).

- Docs & Agent Reference: https://attos.sh · https://docs.attos.sh/sdks/typescript/ · https://attos.sh/llms.txt
- Source Mirror: https://github.com/attos-sh/attos-ts
- Instant Sandbox & MCP: `POST https://api.attos.sh/v1/agent.provision` (`{}`) · Hosted MCP: `https://api.attos.sh/mcp` · Agent rules: `attos init --agent-rules`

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
  { customer_id: "cust_123", feature_id: "ai_credits", lock_key: "job_01", required: "5" },
  async () => ({ value: { ok: true }, billable: true, override_value: "1.25" }),
);

client.close();
```

## Credit Lines, Routing, Contracts, Settlement & Compat Shims

- **Credit lines, invoicing & receivables:** `previewChangePlan`, `settleInvoice`, `getTrustTiers`, `setTrustTiers`, `receivables`.
- **Catalog, billing & invoices:** `getCatalog`, `listDisplayNames`, `cancelBilling`, `changePlan`, `getInvoicePdf`.
- **Multi-rail settlement, routing, ERP & ASC 606 exports:** `listSettlementProviders`, `connectSettlementProvider`, `disconnectSettlementProvider`, `setSettlementSettings`, `setCustomerBillingProfile`, `getRoutingPolicy`, `setRoutingPolicy`, `simulateRouting`, `routingSavings`, `exportErpJournal`, `exportRevRec`, `getCustomerStatement`.
- **BYO PCI vaults & external PSP payment methods:** `listVaultProviders`, `connectVaultProvider`, `disconnectVaultProvider`, `upsertCustomerVaultInstrument`, `listCustomerVaultInstruments`, `upsertCustomerPaymentMethod`, `listCustomerPaymentMethods`.
- **Enterprise contracts:** `createCommit`, `cancelCommit`, `listCommits`, `setCustomerRateCard`, `getCustomerRateCard`.
- **Drop-in compat shims (`@attos-sh/sdk/compat`):** `createMetronomeCompatClient`, `createOrbCompatClient` (direct cutover and non-blocking shadow mirroring).
