import type { components } from "./generated/openapi.js";
import { parseQuanta } from "./quanta.js";

export const MAX_SUBSCRIBE_IDS_PER_FRAME = 256;
export const DEFAULT_MAX_CACHED_CUSTOMERS = 1_000;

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

function touchLru<V>(map: Map<string, V>, key: string, value: V): void {
  map.delete(key);
  map.set(key, value);
}

export class CustomerStreamCache {
  readonly maxCustomers: number;
  readonly maxMinSeqEntries: number;

  private connected = false;
  private hasCursor = false;
  private recordingId: number | null = null;
  private lastEventSeq = 0;
  private readonly watched = new Map<string, StreamCustomerSnapshot | null>();
  private readonly minSeq = new Map<string, number>();

  constructor(opts?: StreamCacheOptions) {
    this.maxCustomers = Math.max(0, opts?.maxCustomers ?? DEFAULT_MAX_CACHED_CUSTOMERS);
    this.maxMinSeqEntries = Math.max(
      1,
      opts?.maxMinSeqEntries ?? Math.max(this.maxCustomers * 4, 1_024),
    );
  }

  isConnected(): boolean {
    return this.connected;
  }

  watchedIds(): string[] {
    return Array.from(this.watched.keys());
  }

  watch(customerIds: readonly string[]): { added: string[]; evicted: string[] } {
    if (this.maxCustomers === 0) {
      return { added: [], evicted: [] };
    }
    const added = new Set<string>();
    const evicted: string[] = [];
    for (const cid of customerIds) {
      if (this.watched.has(cid)) {
        touchLru(this.watched, cid, this.watched.get(cid) ?? null);
      } else {
        this.watched.set(cid, null);
        added.add(cid);
      }
    }
    while (this.watched.size > this.maxCustomers) {
      const oldest = this.watched.keys().next().value;
      if (oldest === undefined) {
        break;
      }
      this.watched.delete(oldest);
      if (!added.delete(oldest)) {
        evicted.push(oldest);
      }
    }
    return { added: Array.from(added), evicted };
  }

  unwatch(customerIds: readonly string[]): string[] {
    const removed: string[] = [];
    for (const cid of customerIds) {
      if (this.watched.delete(cid)) {
        removed.push(cid);
      }
    }
    return removed;
  }

  subscribeChunks(ids?: readonly string[]): string[][] {
    const list = ids ?? this.watchedIds();
    const out: string[][] = [];
    for (let i = 0; i < list.length; i += MAX_SUBSCRIBE_IDS_PER_FRAME) {
      out.push(list.slice(i, i + MAX_SUBSCRIBE_IDS_PER_FRAME));
    }
    return out;
  }

  noteMutationSeq(customerId: string, eventSeq: number): void {
    if (!Number.isFinite(eventSeq) || eventSeq <= 0) {
      return;
    }
    const prev = this.minSeq.get(customerId) ?? 0;
    const next = Math.max(prev, eventSeq);
    touchLru(this.minSeq, customerId, next);
    while (this.minSeq.size > this.maxMinSeqEntries) {
      const oldest = this.minSeq.keys().next().value;
      if (oldest === undefined) {
        break;
      }
      this.minSeq.delete(oldest);
    }
  }

  requiredMinSeq(customerId: string, explicitMinSeq?: number | null): number {
    const tracked = this.minSeq.get(customerId) ?? 0;
    const explicit = explicitMinSeq ?? 0;
    return Math.max(tracked, explicit);
  }

  getCachedCustomer(
    customerId: string,
    nowMs: number,
    explicitMinSeq?: number | null,
  ): StreamCustomerSnapshot | null {
    if (!this.connected) {
      return null;
    }
    const snap = this.watched.get(customerId);
    if (!snap) {
      return null;
    }
    if (snap.valid_until_ms !== null && nowMs >= snap.valid_until_ms) {
      return null;
    }
    if (snap.event_seq < this.requiredMinSeq(customerId, explicitMinSeq)) {
      return null;
    }
    touchLru(this.watched, customerId, snap);
    return snap;
  }

  evaluateLocalCheck(
    req: BalancesCheckReq,
    opts: { idempotencyKey?: string } | undefined,
    nowMs: number,
  ): LocalCheckResult | null {
    if (req.send_event === true) {
      return null;
    }
    if (req.consistency === "strong") {
      return null;
    }
    if (opts?.idempotencyKey !== undefined) {
      return null;
    }
    if (
      req.overage_behavior !== undefined &&
      req.overage_behavior !== null &&
      req.overage_behavior !== "cap_or_reject"
    ) {
      return null;
    }
    if (
      req.properties !== undefined &&
      req.properties !== null &&
      Object.keys(req.properties).length > 0
    ) {
      return null;
    }
    if (req.entity_id === "") {
      return null;
    }

    const requiredQ = parseQuanta(req.required);
    if (requiredQ === null || requiredQ < 0n) {
      return null;
    }

    const snap = this.getCachedCustomer(req.customer_id, nowMs, req.min_seq);
    if (!snap) {
      return null;
    }

    const matches =
      req.entity_id !== undefined && req.entity_id !== null
        ? snap.balances.filter(
            (b) => b.feature_id === req.feature_id && b.entity_id === req.entity_id,
          )
        : snap.balances.filter((b) => b.feature_id === req.feature_id && b.entity_idx === 0);

    if (matches.length !== 1) {
      return null;
    }
    const bal = matches[0]!;
    if (!bal.local_check_eligible) {
      return null;
    }
    const remainingQ = parseQuanta(bal.remaining);
    if (remainingQ === null) {
      return null;
    }

    return {
      allowed: remainingQ >= requiredQ,
      unlimited: false,
      granted: bal.granted,
      usage: bal.usage,
      remaining: bal.remaining,
      credit_system_idx: 0,
      replayed: false,
      event_seq: snap.event_seq,
      served_by: "cache",
    };
  }

  applyServerFrame(frame: StreamServerFrame): void {
    switch (frame.type) {
      case "hello": {
        const recordingChanged = this.hasCursor && frame.recording_id !== this.recordingId;
        const seqRegressed = this.hasCursor && frame.event_seq < this.lastEventSeq;
        if (recordingChanged || seqRegressed) {
          this.clearSnapshots();
          this.minSeq.clear();
        }
        this.connected = true;
        this.hasCursor = true;
        this.recordingId = frame.recording_id;
        this.lastEventSeq = frame.event_seq;
        return;
      }
      case "snapshot": {
        const cust = frame.customer;
        if (this.hasCursor && cust.recording_id !== this.recordingId) {
          return;
        }
        if (!this.hasCursor) {
          this.hasCursor = true;
          this.recordingId = cust.recording_id;
        }
        this.lastEventSeq = Math.max(this.lastEventSeq, cust.event_seq);
        if (!this.watched.has(cust.id)) {
          return;
        }
        const existing = this.watched.get(cust.id);
        if (existing && existing.event_seq > cust.event_seq) {
          return;
        }
        touchLru(this.watched, cust.id, cust);
        return;
      }
      case "invalidate": {
        this.lastEventSeq = Math.max(this.lastEventSeq, frame.event_seq);
        if (this.watched.has(frame.customer_id)) {
          this.watched.set(frame.customer_id, null);
        }
        return;
      }
      case "catalog_changed": {
        this.lastEventSeq = Math.max(this.lastEventSeq, frame.event_seq);
        this.clearSnapshots();
        return;
      }
      case "resync_required": {
        this.clearSnapshots();
        const recordingChanged = this.hasCursor && frame.recording_id !== this.recordingId;
        const seqRegressed = this.hasCursor && frame.event_seq < this.lastEventSeq;
        if (recordingChanged || (frame.reason === "replica_reset" && seqRegressed)) {
          this.minSeq.clear();
        }
        if (frame.reason === "replica_unavailable") {
          this.connected = false;
          this.hasCursor = false;
        } else {
          if (frame.reason !== "lagged") {
            this.connected = true;
          }
          this.hasCursor = this.connected;
        }
        this.recordingId = frame.recording_id;
        this.lastEventSeq = frame.event_seq;
        return;
      }
      case "unsubscribed":
      case "pong":
      case "error":
      case "response":
        return;
    }
  }

  markDisconnected(): void {
    this.connected = false;
    this.clearSnapshots();
  }

  reconnectQuery(): string {
    if (!this.hasCursor) {
      return "";
    }
    if (this.recordingId !== null) {
      return `recording_id=${this.recordingId}&last_event_seq=${this.lastEventSeq}`;
    }
    return `last_event_seq=${this.lastEventSeq}`;
  }

  private clearSnapshots(): void {
    for (const id of this.watched.keys()) {
      this.watched.set(id, null);
    }
  }
}
