import type { AttosClient } from "./client.js";
import type { components } from "./generated/openapi.js";
import { formatQuanta } from "./quanta.js";
export { formatQuanta };
type Schemas = components["schemas"];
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
    content: Array<{
        type: "text";
        text: string;
    }>;
}
/**
 * Compute exact 10^9-scaled credit charges for token usage using BigInt math only.
 * Rounds half-up to the nearest quantum (10^-9 credit).
 */
export declare function computeTokenCredits(usage: TokenUsageCounts, pricing: TokenCreditPricing): string;
/**
 * Zero-dependency Vercel AI SDK (v4/v5) compatible middleware that reserves credits before
 * calling the model, settles exact token usage on completion, and releases on error or abort.
 */
export declare function attosVercelAiMiddleware(opts: AttosVercelAiMiddlewareOptions): {
    wrapGenerate<T extends {
        usage?: unknown;
    }, P>(args: {
        doGenerate: () => Promise<T>;
        params?: P;
    }): Promise<T>;
    wrapStream<T extends {
        stream: ReadableStream<unknown>;
    }, P>(args: {
        doStream: () => Promise<T>;
        params?: P;
    }): Promise<T>;
};
/**
 * Wrap an MCP tool handler with atomic Attos credit holds.
 * Returns `{ isError: true, content: [...] }` when a customer has insufficient credits (HTTP 402).
 */
export declare function wrapMcpTool<TArgs, TResult>(opts: WrapMcpToolOptions, handler: (args: TArgs) => Promise<TResult> | TResult): (args: TArgs) => Promise<TResult | McpErrorToolResult>;
