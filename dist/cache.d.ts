import type { components } from "./generated/openapi.js";
export declare const MAX_SUBSCRIBE_IDS_PER_FRAME = 256;
export declare const DEFAULT_MAX_CACHED_CUSTOMERS = 1000;
export type BalancesCheckReq = components["schemas"]["BalancesCheckReq"];
export type BalancesCheckResponse = components["schemas"]["BalancesCheckResponse"];
export type StreamServerFrame = components["schemas"]["StreamServerFrame"];
export type StreamCustomerSnapshot = components["schemas"]["StreamCustomerSnapshot"];
export type LocalCheckResult = Omit<BalancesCheckResponse, "served_by"> & {
    served_by: "cache";
};
export interface StreamCacheOptions {
    maxCustomers?: number;
    maxMinSeqEntries?: number;
}
export declare class CustomerStreamCache {
    readonly maxCustomers: number;
    readonly maxMinSeqEntries: number;
    private connected;
    private hasCursor;
    private recordingId;
    private lastEventSeq;
    private readonly watched;
    private readonly minSeq;
    constructor(opts?: StreamCacheOptions);
    isConnected(): boolean;
    watchedIds(): string[];
    watch(customerIds: readonly string[]): {
        added: string[];
        evicted: string[];
    };
    unwatch(customerIds: readonly string[]): string[];
    subscribeChunks(ids?: readonly string[]): string[][];
    noteMutationSeq(customerId: string, eventSeq: number): void;
    requiredMinSeq(customerId: string, explicitMinSeq?: number | null): number;
    getCachedCustomer(customerId: string, nowMs: number, explicitMinSeq?: number | null): StreamCustomerSnapshot | null;
    evaluateLocalCheck(req: BalancesCheckReq, opts: {
        idempotencyKey?: string;
    } | undefined, nowMs: number): LocalCheckResult | null;
    applyServerFrame(frame: StreamServerFrame): void;
    markDisconnected(): void;
    reconnectQuery(): string;
    private clearSnapshots;
}
