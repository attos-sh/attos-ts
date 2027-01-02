import { appendFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { AttosApiError } from "./http.js";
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

export function formatParityTraceLine(record: ParityTraceRecord): string {
  return JSON.stringify(record);
}

/**
 * Create an append-only JSONL file sink that serializes writes in order so concurrent
 * shadow traces never interleave mid-line.
 */
export function createJsonlFileSink(filePath: string): ParityRecordSink {
  let chain: Promise<void> = Promise.resolve();
  return (line: string) => {
    const next = chain.then(() => appendFile(filePath, `${line}\n`, "utf8"));
    chain = next.catch(() => {});
    return next;
  };
}

export interface ShadowParityOptions {
  sink: ParityRecordSink;
  maxInFlight?: number;
  onError?: (err: unknown) => void;
  onDrop?: (record: ParityTraceRecord) => void;
  idFactory?: () => string;
}

function errorToStatus(err: unknown): number {
  return err instanceof AttosApiError ? err.status : 500;
}

function extractCheckObservation(res: BalancesCheckResponse): ParityObservation {
  return {
    allowed: res.allowed,
    remaining: res.remaining,
    usage: res.usage,
    status_code: 200,
  };
}

function extractTrackObservation(res: BalancesTrackResponse): ParityObservation {
  return {
    remaining: res.remaining_after,
    status_code: 200,
  };
}

/**
 * Fire-and-forget shadow parity dual-write helper producing ParityTraceRecord JSONL
 * compatible with `attos parity`.
 */
export class ShadowParityClient {
  private readonly sink: ParityRecordSink;
  private readonly maxInFlight: number;
  private readonly onError?: (err: unknown) => void;
  private readonly onDrop?: (record: ParityTraceRecord) => void;
  private readonly idFactory: () => string;
  private readonly inFlight = new Set<Promise<void>>();

  constructor(opts: ShadowParityOptions) {
    this.sink = opts.sink;
    this.maxInFlight = Math.max(1, opts.maxInFlight ?? 256);
    this.onError = opts.onError;
    this.onDrop = opts.onDrop;
    this.idFactory = opts.idFactory ?? randomUUID;
  }

  shadowCheck(
    req: BalancesCheckReq,
    primaryFn: () => Promise<BalancesCheckResponse>,
    candidateFn: () => Promise<BalancesCheckResponse>,
  ): Promise<BalancesCheckResponse> {
    return this.runShadow("check", req, primaryFn, candidateFn, extractCheckObservation);
  }

  shadowTrack(
    req: BalancesTrackReq,
    primaryFn: () => Promise<BalancesTrackResponse>,
    candidateFn: () => Promise<BalancesTrackResponse>,
  ): Promise<BalancesTrackResponse> {
    return this.runShadow("track", req, primaryFn, candidateFn, extractTrackObservation);
  }

  private async runShadow<Req, Resp>(
    kind: ParityKind,
    req: Req,
    primaryFn: () => Promise<Resp>,
    candidateFn: () => Promise<Resp>,
    mapObservation: (res: Resp) => ParityObservation,
  ): Promise<Resp> {
    const requestId = this.idFactory();
    const candidatePromise = candidateFn();
    candidatePromise.catch(() => {});
    let primaryRes: Resp;
    try {
      primaryRes = await primaryFn();
    } catch (primaryErr) {
      this.enqueueTrace(
        requestId,
        kind,
        req,
        { status_code: errorToStatus(primaryErr) },
        candidatePromise,
        mapObservation,
      );
      throw primaryErr;
    }
    this.enqueueTrace(
      requestId,
      kind,
      req,
      mapObservation(primaryRes),
      candidatePromise,
      mapObservation,
    );
    return primaryRes;
  }

  async flush(): Promise<void> {
    while (this.inFlight.size > 0) {
      await Promise.all(Array.from(this.inFlight));
    }
  }

  private enqueueTrace<Resp>(
    requestId: string,
    kind: ParityKind,
    request: unknown,
    primary: ParityObservation,
    candidatePromise: Promise<Resp>,
    mapCandidate: (res: Resp) => ParityObservation,
  ): void {
    if (this.inFlight.size >= this.maxInFlight) {
      candidatePromise.catch(() => {});
      this.onDrop?.({ request_id: requestId, kind, request, primary });
      return;
    }

    const task = (async () => {
      let candidate: ParityObservation;
      try {
        const res = await candidatePromise;
        candidate = mapCandidate(res);
      } catch (err) {
        candidate = { status_code: errorToStatus(err) };
      }
      const record: ParityTraceRecord = {
        request_id: requestId,
        kind,
        request,
        primary,
        candidate,
      };
      await this.sink(formatParityTraceLine(record), record);
    })()
      .catch((err) => {
        this.onError?.(err);
      })
      .finally(() => {
        this.inFlight.delete(task);
      });

    this.inFlight.add(task);
  }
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
export class MigrationShadowBridge {
  private readonly parity: ShadowParityClient;
  private readonly shadowLegacyOnCutover: boolean;
  private currentPhase: MigrationPhase;

  constructor(opts: MigrationShadowBridgeOptions) {
    this.parity = new ShadowParityClient(opts);
    this.currentPhase = opts.phase ?? "shadow";
    this.shadowLegacyOnCutover = opts.shadowLegacyOnCutover ?? false;
  }

  get phase(): MigrationPhase {
    return this.currentPhase;
  }

  setPhase(next: MigrationPhase): void {
    this.currentPhase = next;
  }

  check(
    req: BalancesCheckReq,
    legacyFn: () => Promise<BalancesCheckResponse>,
    attosFn: () => Promise<BalancesCheckResponse>,
  ): Promise<BalancesCheckResponse> {
    if (this.currentPhase === "shadow") {
      return this.parity.shadowCheck(req, legacyFn, attosFn);
    }
    if (this.shadowLegacyOnCutover) {
      return this.parity.shadowCheck(req, attosFn, legacyFn);
    }
    return attosFn();
  }

  track(
    req: BalancesTrackReq,
    legacyFn: () => Promise<BalancesTrackResponse>,
    attosFn: () => Promise<BalancesTrackResponse>,
  ): Promise<BalancesTrackResponse> {
    if (this.currentPhase === "shadow") {
      return this.parity.shadowTrack(req, legacyFn, attosFn);
    }
    if (this.shadowLegacyOnCutover) {
      return this.parity.shadowTrack(req, attosFn, legacyFn);
    }
    return attosFn();
  }

  flush(): Promise<void> {
    return this.parity.flush();
  }
}

export function createMigrationShadowBridge(
  opts: MigrationShadowBridgeOptions,
): MigrationShadowBridge {
  return new MigrationShadowBridge(opts);
}
