import type { CheckCallResponse, AttosClient } from "./client.js";
import type { components } from "./generated/openapi.js";
import type { RequestCallOptions } from "./http.js";
type Schemas = components["schemas"];
export declare class OutcomeDeniedError extends Error {
    readonly checkResponse: CheckCallResponse;
    constructor(checkResponse: CheckCallResponse);
}
export type OutcomeTrackTokensInput = Omit<Schemas["BalancesTrackTokensReq"], "customer_id" | "feature_id" | "entity_id"> & {
    customer_id?: string;
    entity_id?: string | null;
    feature_id?: string;
};
export interface OutcomeOptions {
    customer_id: string;
    entity_id?: string | null;
    feature_id: string;
    lock_key: string;
    required: Schemas["DecimalQuanta"];
    ttl_ms?: number;
    on_timeout?: Schemas["LockTimeoutAction"];
    overage_behavior?: Schemas["OverageBehavior"];
    properties?: Schemas["PropertiesMap"] | null;
    precheck?: boolean;
    idempotency_key_prefix?: string;
}
export interface OutcomeResult<T> {
    value: T;
    billable?: boolean;
    action?: Schemas["FinalizeLockAction"];
    override_value?: string | null;
}
export interface OutcomeContext {
    readonly lockId: number;
    readonly lockKey: string;
    readonly reservedGrant: string;
    readonly expiresAtMs: number;
    readonly tokenUsages: Schemas["BalancesTrackResponse"][];
    trackTokens(req: OutcomeTrackTokensInput, opts?: RequestCallOptions): Promise<Schemas["BalancesTrackResponse"]>;
}
export interface OutcomeReceipt<T> {
    value: T;
    reservation: Schemas["BalancesReserveResponse"];
    finalization: Schemas["BalancesFinalizeResponse"];
    tokenUsages: Schemas["BalancesTrackResponse"][];
}
export declare function runOutcome<T>(client: AttosClient, opts: OutcomeOptions, fn: (ctx: OutcomeContext) => Promise<OutcomeResult<T>> | OutcomeResult<T>): Promise<OutcomeReceipt<T>>;
export declare function withReservation<T>(client: AttosClient, opts: OutcomeOptions, fn: (ctx: OutcomeContext) => Promise<T> | T): Promise<OutcomeReceipt<T>>;
export {};
