import type { BalancesCheckReq, BalancesCheckResponse } from "./cache.js";
import type { components } from "./generated/openapi.js";
export type BalancesTrackReq = components["schemas"]["BalancesTrackReq"];
export type BalancesTrackResponse = components["schemas"]["BalancesTrackResponse"];
export type ParityKind = "check" | "track";
export interface ParityObservation {
    allowed?: boolean;
    remaining?: string;
    usage?: string;
    status_code?: number;
}
export interface ParityTraceRecord {
    request_id: string;
    kind: ParityKind;
    request: unknown;
    primary: ParityObservation;
    candidate?: ParityObservation;
}
export type ParityRecordSink = (line: string, record: ParityTraceRecord) => void | Promise<void>;
export declare function formatParityTraceLine(record: ParityTraceRecord): string;
/**
 * Create an append-only JSONL file sink that serializes writes in order so concurrent
 * shadow traces never interleave mid-line.
 */
export declare function createJsonlFileSink(filePath: string): ParityRecordSink;
export interface ShadowParityOptions {
    sink: ParityRecordSink;
    maxInFlight?: number;
    onError?: (err: unknown) => void;
    onDrop?: (record: ParityTraceRecord) => void;
    idFactory?: () => string;
}
/**
 * Fire-and-forget shadow parity dual-write helper producing ParityTraceRecord JSONL
 * compatible with `attos parity`.
 */
export declare class ShadowParityClient {
    private readonly sink;
    private readonly maxInFlight;
    private readonly onError?;
    private readonly onDrop?;
    private readonly idFactory;
    private readonly inFlight;
    constructor(opts: ShadowParityOptions);
    shadowCheck(req: BalancesCheckReq, primaryFn: () => Promise<BalancesCheckResponse>, candidateFn: () => Promise<BalancesCheckResponse>): Promise<BalancesCheckResponse>;
    shadowTrack(req: BalancesTrackReq, primaryFn: () => Promise<BalancesTrackResponse>, candidateFn: () => Promise<BalancesTrackResponse>): Promise<BalancesTrackResponse>;
    private runShadow;
    flush(): Promise<void>;
    private enqueueTrace;
}
