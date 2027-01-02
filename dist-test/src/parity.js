import { appendFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { AttosApiError } from "./http.js";
export function formatParityTraceLine(record) {
    return JSON.stringify(record);
}
/**
 * Create an append-only JSONL file sink that serializes writes in order so concurrent
 * shadow traces never interleave mid-line.
 */
export function createJsonlFileSink(filePath) {
    let chain = Promise.resolve();
    return (line) => {
        const next = chain.then(() => appendFile(filePath, `${line}\n`, "utf8"));
        chain = next.catch(() => { });
        return next;
    };
}
function errorToStatus(err) {
    return err instanceof AttosApiError ? err.status : 500;
}
function extractCheckObservation(res) {
    return {
        allowed: res.allowed,
        remaining: res.remaining,
        usage: res.usage,
        status_code: 200,
    };
}
function extractTrackObservation(res) {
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
    sink;
    maxInFlight;
    onError;
    onDrop;
    idFactory;
    inFlight = new Set();
    constructor(opts) {
        this.sink = opts.sink;
        this.maxInFlight = Math.max(1, opts.maxInFlight ?? 256);
        this.onError = opts.onError;
        this.onDrop = opts.onDrop;
        this.idFactory = opts.idFactory ?? randomUUID;
    }
    shadowCheck(req, primaryFn, candidateFn) {
        return this.runShadow("check", req, primaryFn, candidateFn, extractCheckObservation);
    }
    shadowTrack(req, primaryFn, candidateFn) {
        return this.runShadow("track", req, primaryFn, candidateFn, extractTrackObservation);
    }
    async runShadow(kind, req, primaryFn, candidateFn, mapObservation) {
        const requestId = this.idFactory();
        const candidatePromise = candidateFn();
        candidatePromise.catch(() => { });
        let primaryRes;
        try {
            primaryRes = await primaryFn();
        }
        catch (primaryErr) {
            this.enqueueTrace(requestId, kind, req, { status_code: errorToStatus(primaryErr) }, candidatePromise, mapObservation);
            throw primaryErr;
        }
        this.enqueueTrace(requestId, kind, req, mapObservation(primaryRes), candidatePromise, mapObservation);
        return primaryRes;
    }
    async flush() {
        while (this.inFlight.size > 0) {
            await Promise.all(Array.from(this.inFlight));
        }
    }
    enqueueTrace(requestId, kind, request, primary, candidatePromise, mapCandidate) {
        if (this.inFlight.size >= this.maxInFlight) {
            candidatePromise.catch(() => { });
            this.onDrop?.({ request_id: requestId, kind, request, primary });
            return;
        }
        const task = (async () => {
            let candidate;
            try {
                const res = await candidatePromise;
                candidate = mapCandidate(res);
            }
            catch (err) {
                candidate = { status_code: errorToStatus(err) };
            }
            const record = {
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
/**
 * Two-phase migration wrapper over ShadowParityClient:
 * - "shadow": legacy is authoritative, Attos runs in shadow and traces are emitted.
 * - "cutover": Attos is authoritative, legacy is skipped unless shadowLegacyOnCutover is true.
 */
export class MigrationShadowBridge {
    parity;
    shadowLegacyOnCutover;
    currentPhase;
    constructor(opts) {
        this.parity = new ShadowParityClient(opts);
        this.currentPhase = opts.phase ?? "shadow";
        this.shadowLegacyOnCutover = opts.shadowLegacyOnCutover ?? false;
    }
    get phase() {
        return this.currentPhase;
    }
    setPhase(next) {
        this.currentPhase = next;
    }
    check(req, legacyFn, attosFn) {
        if (this.currentPhase === "shadow") {
            return this.parity.shadowCheck(req, legacyFn, attosFn);
        }
        if (this.shadowLegacyOnCutover) {
            return this.parity.shadowCheck(req, attosFn, legacyFn);
        }
        return attosFn();
    }
    track(req, legacyFn, attosFn) {
        if (this.currentPhase === "shadow") {
            return this.parity.shadowTrack(req, legacyFn, attosFn);
        }
        if (this.shadowLegacyOnCutover) {
            return this.parity.shadowTrack(req, attosFn, legacyFn);
        }
        return attosFn();
    }
    flush() {
        return this.parity.flush();
    }
}
export function createMigrationShadowBridge(opts) {
    return new MigrationShadowBridge(opts);
}
