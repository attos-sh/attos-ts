import type { AttosClient } from "./client.js";
import type { components } from "./generated/openapi.js";
import { AttosApiError } from "./http.js";
import { OutcomeDeniedError } from "./outcome.js";
import { formatQuanta, parseQuanta } from "./quanta.js";
export { formatQuanta };

type Schemas = components["schemas"];

const MILLION = 1_000_000n;
const HALF_MILLION = 500_000n;

export interface TokenCreditPricing {
  inputPerMillion: string;
  outputPerMillion: string;
  cachedInputPerMillion?: string;
  reasoningPerMillion?: string;
}

export interface TokenUsageCounts {
  inputTokens?: number;
  outputTokens?: number;
  cachedInputTokens?: number;
  reasoningTokens?: number;
  promptTokens?: number;
  completionTokens?: number;
}

export interface AttosVercelAiMiddlewareOptions {
  client: AttosClient;
  customerId: string | ((params: unknown) => string);
  entityId?: string | null | ((params: unknown) => string | null | undefined);
  featureId: string;
  estimatedCredits: string | ((params: unknown) => string);
  pricing: TokenCreditPricing;
  ttlMs?: number;
  overageBehavior?: Schemas["OverageBehavior"];
  lockKeyFactory?: () => string;
  onUsageFinalized?: (info: {
    lockKey: string;
    actualCredits: string;
    usage: TokenUsageCounts;
  }) => void;
}

export interface WrapMcpToolOptions {
  client: AttosClient;
  customerId: string | ((args: unknown) => string);
  entityId?: string | null | ((args: unknown) => string | null | undefined);
  featureId: string;
  cost: string | ((args: unknown) => string);
  ttlMs?: number;
  overageBehavior?: Schemas["OverageBehavior"];
  precheck?: boolean;
  lockKeyFactory?: () => string;
  deniedMessage?: string;
}

export interface McpErrorToolResult {
  isError: true;
  content: Array<{ type: "text"; text: string }>;
}

function parseRate(raw: string | undefined, label: string): bigint {
  if (raw === undefined) {
    return 0n;
  }
  const parsed = parseQuanta(raw.trim());
  if (parsed === null || parsed < 0n) {
    throw new RangeError(`${label} must be a non-negative decimal string (got "${raw}")`);
  }
  return parsed;
}

function toTokenBigInt(value: number | undefined, label: string): bigint {
  if (value === undefined) {
    return 0n;
  }
  if (!Number.isFinite(value) || !Number.isInteger(value) || value < 0) {
    throw new RangeError(`${label} must be a non-negative integer (got ${String(value)})`);
  }
  return BigInt(value);
}

interface ParsedPricing {
  inputRate: bigint;
  outputRate: bigint;
  cachedRate: bigint;
  reasoningRate: bigint;
}

function parsePricing(pricing: TokenCreditPricing): ParsedPricing {
  return {
    inputRate: parseRate(pricing.inputPerMillion, "pricing.inputPerMillion"),
    outputRate: parseRate(pricing.outputPerMillion, "pricing.outputPerMillion"),
    cachedRate: parseRate(pricing.cachedInputPerMillion, "pricing.cachedInputPerMillion"),
    reasoningRate: parseRate(pricing.reasoningPerMillion, "pricing.reasoningPerMillion"),
  };
}

/**
 * Compute exact 10^9-scaled credit charges for token usage using BigInt math only.
 * Rounds half-up to the nearest quantum (10^-9 credit).
 */
export function computeTokenCredits(
  usage: TokenUsageCounts,
  pricing: TokenCreditPricing,
): string {
  const inputTokens = toTokenBigInt(usage.inputTokens ?? usage.promptTokens, "inputTokens");
  const outputTokens = toTokenBigInt(usage.outputTokens ?? usage.completionTokens, "outputTokens");
  const cachedTokens = toTokenBigInt(usage.cachedInputTokens, "cachedInputTokens");
  const reasoningTokens = toTokenBigInt(usage.reasoningTokens, "reasoningTokens");
  const rates = parsePricing(pricing);

  const totalScaled =
    inputTokens * rates.inputRate +
    outputTokens * rates.outputRate +
    cachedTokens * rates.cachedRate +
    reasoningTokens * rates.reasoningRate;
  const roundedQuanta = (totalScaled + HALF_MILLION) / MILLION;
  return formatQuanta(roundedQuanta);
}

function defaultLockKey(prefix: string): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return `${prefix}_${globalThis.crypto.randomUUID()}`;
  }
  return `${prefix}_${Date.now()}_${Math.floor(Math.random() * 1_000_000_000)}`;
}

function resolveValue<T, P>(val: T | ((param: P) => T), param: P): T {
  return typeof val === "function" ? (val as (param: P) => T)(param) : val;
}

function normalizeUsage(raw: unknown): TokenUsageCounts | null {
  if (raw === null || typeof raw !== "object") {
    return null;
  }
  const obj = raw as Record<string, unknown>;
  const num = (key: string): number | undefined => {
    const v = obj[key];
    return typeof v === "number" && Number.isFinite(v) && Number.isInteger(v) && v >= 0
      ? v
      : undefined;
  };
  const inputTokens = num("inputTokens") ?? num("promptTokens");
  const outputTokens = num("outputTokens") ?? num("completionTokens");
  const cachedInputTokens = num("cachedInputTokens") ?? num("cacheReadInputTokens");
  const reasoningTokens = num("reasoningTokens");
  if (
    inputTokens === undefined &&
    outputTokens === undefined &&
    cachedInputTokens === undefined &&
    reasoningTokens === undefined
  ) {
    return null;
  }
  return { inputTokens, outputTokens, cachedInputTokens, reasoningTokens };
}

/**
 * Zero-dependency Vercel AI SDK (v4/v5) compatible middleware that reserves credits before
 * calling the model, settles exact token usage on completion, and releases on error or abort.
 */
export function attosVercelAiMiddleware(opts: AttosVercelAiMiddlewareOptions) {
  parsePricing(opts.pricing);
  const ttlMs = opts.ttlMs ?? 60_000;
  const overageBehavior: Schemas["OverageBehavior"] = opts.overageBehavior ?? "cap_or_reject";
  const makeLockKey = opts.lockKeyFactory ?? (() => defaultLockKey("ai"));

  async function reserveHold(params: unknown) {
    const customerId = resolveValue(opts.customerId, params);
    const entityId =
      opts.entityId === undefined ? null : (resolveValue(opts.entityId, params) ?? null);
    const required = resolveValue(opts.estimatedCredits, params);
    const lockKey = makeLockKey();

    await opts.client.reserve(
      {
        customer_id: customerId,
        entity_id: entityId,
        feature_id: opts.featureId,
        lock_key: lockKey,
        required,
        expires_at_ms: Date.now() + ttlMs,
        on_timeout: "release",
        overage_behavior: overageBehavior,
      },
      { idempotencyKey: `reserve:${lockKey}` },
    );

    let settled = false;
    const confirm = async (usage: TokenUsageCounts) => {
      if (settled) return;
      const actualCredits = computeTokenCredits(usage, opts.pricing);
      settled = true;
      await opts.client.finalize(
        {
          customer_id: customerId,
          lock_key: lockKey,
          action: "confirm",
          override_value: actualCredits,
        },
        { idempotencyKey: `finalize:${lockKey}` },
      );
      opts.onUsageFinalized?.({ lockKey, actualCredits, usage });
    };
    const release = async () => {
      if (settled) return;
      settled = true;
      try {
        await opts.client.finalize(
          {
            customer_id: customerId,
            lock_key: lockKey,
            action: "release",
          },
          { idempotencyKey: `finalize:${lockKey}` },
        );
      } catch {
        // Best-effort release; TTL expiry acts as safety net.
      }
    };
    return { confirm, release };
  }

  return {
    async wrapGenerate<T extends { usage?: unknown }, P>(args: {
      doGenerate: () => Promise<T>;
      params?: P;
    }): Promise<T> {
      const hold = await reserveHold(args.params);
      try {
        const result = await args.doGenerate();
        const usage = normalizeUsage(result.usage);
        if (usage) {
          await hold.confirm(usage);
        } else {
          await hold.release();
        }
        return result;
      } catch (err) {
        await hold.release();
        throw err;
      }
    },

    async wrapStream<T extends { stream: ReadableStream<unknown> }, P>(args: {
      doStream: () => Promise<T>;
      params?: P;
    }): Promise<T> {
      const hold = await reserveHold(args.params);
      let result: T;
      try {
        result = await args.doStream();
      } catch (err) {
        await hold.release();
        throw err;
      }

      let finishUsage: TokenUsageCounts | null = null;
      const reader = result.stream.getReader();
      const safeStream = new ReadableStream<unknown>({
        async pull(controller) {
          try {
            const { done, value } = await reader.read();
            if (done) {
              if (finishUsage) {
                await hold.confirm(finishUsage);
              } else {
                await hold.release();
              }
              controller.close();
              return;
            }
            if (value !== null && typeof value === "object") {
              const c = value as Record<string, unknown>;
              if (c["type"] === "finish") {
                finishUsage = normalizeUsage(c["usage"] ?? c["totalUsage"]) ?? finishUsage;
              }
            }
            controller.enqueue(value);
          } catch (err) {
            await hold.release();
            controller.error(err);
          }
        },
        async cancel(reason) {
          try {
            await reader.cancel(reason);
          } finally {
            await hold.release();
          }
        },
      });

      return { ...result, stream: safeStream };
    },
  };
}

/**
 * Wrap an MCP tool handler with atomic Attos credit holds.
 * Returns `{ isError: true, content: [...] }` when a customer has insufficient credits (HTTP 402).
 */
export function wrapMcpTool<TArgs, TResult>(
  opts: WrapMcpToolOptions,
  handler: (args: TArgs) => Promise<TResult> | TResult,
): (args: TArgs) => Promise<TResult | McpErrorToolResult> {
  const ttlMs = opts.ttlMs ?? 60_000;
  const overageBehavior: Schemas["OverageBehavior"] = opts.overageBehavior ?? "cap_or_reject";
  const makeLockKey = opts.lockKeyFactory ?? (() => defaultLockKey("mcp"));
  const deniedMessage = opts.deniedMessage ?? "Insufficient credits to run this tool.";

  return async (args: TArgs): Promise<TResult | McpErrorToolResult> => {
    const customerId = resolveValue(opts.customerId, args);
    const entityId =
      opts.entityId === undefined ? null : (resolveValue(opts.entityId, args) ?? null);
    const required = resolveValue(opts.cost, args);
    const lockKey = makeLockKey();

    try {
      const receipt = await opts.client.withReservation(
        {
          customer_id: customerId,
          entity_id: entityId,
          feature_id: opts.featureId,
          lock_key: lockKey,
          required,
          ttl_ms: ttlMs,
          on_timeout: "release",
          overage_behavior: overageBehavior,
          precheck: opts.precheck,
        },
        () => handler(args),
      );
      return receipt.value;
    } catch (err) {
      if (err instanceof OutcomeDeniedError || (err instanceof AttosApiError && err.status === 402)) {
        return {
          isError: true,
          content: [{ type: "text", text: deniedMessage }],
        };
      }
      throw err;
    }
  };
}
