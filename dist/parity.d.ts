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
export type MigrationPhase = "shadow" | "cutover";
export interface MigrationShadowBridgeOptions extends ShadowParityOptions {
    /** Initial phase: "shadow" keeps legacy authoritative; "cutover" makes Attos authoritative. */
    phase?: MigrationPhase;
    /** When true in "cutover" phase, continues shadow-calling legacy for rollback telemetry. */
    shadowLegacyOnCutover?: boolean;
}
/**
 * Two-phase migration wrapper over ShadowParityClient:
 * - "shadow": legacy is authoritative, Attos runs in shadow and traces are emitted.
 * - "cutover": Attos is authoritative, legacy is skipped unless shadowLegacyOnCutover is true.
 */
export declare class MigrationShadowBridge {
    private readonly parity;
    private readonly shadowLegacyOnCutover;
    private currentPhase;
    constructor(opts: MigrationShadowBridgeOptions);
    get phase(): MigrationPhase;
    setPhase(next: MigrationPhase): void;
    check(req: BalancesCheckReq, legacyFn: () => Promise<BalancesCheckResponse>, attosFn: () => Promise<BalancesCheckResponse>): Promise<BalancesCheckResponse>;
    track(req: BalancesTrackReq, legacyFn: () => Promise<BalancesTrackResponse>, attosFn: () => Promise<BalancesTrackResponse>): Promise<BalancesTrackResponse>;
    flush(): Promise<void>;
}
export declare function createMigrationShadowBridge(opts: MigrationShadowBridgeOptions): MigrationShadowBridge;
