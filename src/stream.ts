import type { CustomerStreamCache, StreamServerFrame } from "./cache.js";
import type { RequestCallOptions } from "./http.js";

export const MAX_WS_FRAME_BYTES = 256 * 1024;
export const DEFAULT_MAX_IN_FLIGHT_RPCS = 64;

export type WsRpcAttempt =
  | { kind: "not_sent" }
  | { kind: "response"; status: number; body: unknown }
  | { kind: "disconnected"; error: Error };

interface PendingRpc {
  resolve: (attempt: WsRpcAttempt) => void;
  cleanup: () => void;
}

export interface WebSocketLike {
  readonly readyState: number;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onerror: ((ev: unknown) => void) | null;
  onclose: ((ev: unknown) => void) | null;
  send(data: string): void;
  close(code?: number, reason?: string): void;
}

export type WebSocketFactory = (url: string, headers: Record<string, string>) => WebSocketLike;

export interface StreamConnectionOptions {
  baseUrl: string;
  apiKey: string;
  cache: CustomerStreamCache;
  webSocketFactory?: WebSocketFactory;
  reconnectBaseMs?: number;
  reconnectMaxMs?: number;
  jitterFn?: () => number;
  onError?: (err: unknown) => void;
}

const WS_OPEN = 1;
const UTF8_ENCODER = new TextEncoder();

function defaultWebSocketFactory(url: string, headers: Record<string, string>): WebSocketLike {
  const Ctor = globalThis.WebSocket as unknown as new (
    url: string,
    init: { headers: Record<string, string> },
  ) => WebSocketLike;
  return new Ctor(url, { headers });
}

function unrefTimer(timer: ReturnType<typeof setTimeout>): void {
  if (typeof timer === "object" && timer !== null && typeof timer.unref === "function") {
    timer.unref();
    return;
  }
  if (typeof timer === "number") {
    const deno = (globalThis as { Deno?: { unrefTimer?: (id: number) => void } }).Deno;
    if (typeof deno?.unrefTimer === "function") {
      deno.unrefTimer(timer);
    }
  }
}

export class StreamConnection {
  private readonly wsBaseUrl: string;
  private readonly apiKey: string;
  private readonly cache: CustomerStreamCache;
  private readonly factory: WebSocketFactory;
  private readonly reconnectBaseMs: number;
  private readonly reconnectMaxMs: number;
  private readonly jitterFn: () => number;
  private readonly onError?: (err: unknown) => void;

  private socket: WebSocketLike | null = null;
  private closed = false;
  private reconnectAttempts = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private rpcEnabled = false;
  private maxInFlight = DEFAULT_MAX_IN_FLIGHT_RPCS;
  private nextReqId = 1;
  private readonly pending = new Map<string, PendingRpc>();

  constructor(opts: StreamConnectionOptions) {
    const trimmed = opts.baseUrl.replace(/\/+$/, "");
    if (trimmed.startsWith("https://")) {
      this.wsBaseUrl = `wss://${trimmed.slice("https://".length)}`;
    } else if (trimmed.startsWith("http://")) {
      this.wsBaseUrl = `ws://${trimmed.slice("http://".length)}`;
    } else {
      this.wsBaseUrl = trimmed;
    }
    this.apiKey = opts.apiKey;
    this.cache = opts.cache;
    this.factory = opts.webSocketFactory ?? defaultWebSocketFactory;
    this.reconnectBaseMs = opts.reconnectBaseMs ?? 250;
    this.reconnectMaxMs = opts.reconnectMaxMs ?? 30_000;
    this.jitterFn = opts.jitterFn ?? Math.random;
    this.onError = opts.onError;
  }

  isRpcReady(): boolean {
    return !this.closed && this.socket !== null && this.socket.readyState === WS_OPEN && this.rpcEnabled;
  }

  ensureConnected(): void {
    if (this.closed || this.socket !== null) {
      return;
    }
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    const query = this.cache.reconnectQuery();
    const url = query.length > 0 ? `${this.wsBaseUrl}/v1/stream?${query}` : `${this.wsBaseUrl}/v1/stream`;
    const ws = this.factory(url, { authorization: `Bearer ${this.apiKey}` });
    this.socket = ws;

    ws.onopen = () => {
      if (this.socket !== ws) {
        return;
      }
      this.reconnectAttempts = 0;
      this.sendSubscribe(this.cache.watchedIds());
    };

    ws.onmessage = (ev) => {
      if (this.socket !== ws || typeof ev.data !== "string") {
        return;
      }
      let frame: StreamServerFrame;
      try {
        frame = JSON.parse(ev.data) as StreamServerFrame;
      } catch (err) {
        this.onError?.(err);
        return;
      }
      if (frame.type === "response") {
        const entry = this.pending.get(frame.id);
        if (entry) {
          this.pending.delete(frame.id);
          entry.cleanup();
          entry.resolve({ kind: "response", status: frame.status, body: frame.body });
        }
        return;
      }
      if (frame.type === "hello") {
        this.rpcEnabled = frame.rpc_enabled === true;
        if (
          typeof frame.max_in_flight_requests === "number" &&
          Number.isInteger(frame.max_in_flight_requests) &&
          frame.max_in_flight_requests > 0
        ) {
          this.maxInFlight = frame.max_in_flight_requests;
        } else {
          this.maxInFlight = DEFAULT_MAX_IN_FLIGHT_RPCS;
        }
      }
      this.cache.applyServerFrame(frame);
      if (
        this.cache.isConnected() &&
        (frame.type === "resync_required" || frame.type === "catalog_changed")
      ) {
        this.sendSubscribe(this.cache.watchedIds());
      }
    };

    ws.onerror = (err) => {
      this.onError?.(err);
    };

    ws.onclose = () => {
      if (this.socket !== ws) {
        return;
      }
      this.socket = null;
      this.rpcEnabled = false;
      this.failPendingDisconnect("WebSocket stream closed while request was in flight");
      this.cache.markDisconnected();
      if (!this.closed) {
        this.scheduleReconnect();
      }
    };
  }

  sendRequest(
    path: string,
    body: unknown,
    opts: RequestCallOptions | undefined,
    timeoutMs: number,
  ): Promise<WsRpcAttempt> {
    if (opts?.signal?.aborted) {
      return Promise.reject(
        opts.signal.reason ?? new DOMException("The operation was aborted", "AbortError"),
      );
    }
    const ws = this.socket;
    if (!this.isRpcReady() || ws === null || this.pending.size >= this.maxInFlight) {
      return Promise.resolve({ kind: "not_sent" });
    }

    const id = `r_${this.nextReqId++}`;
    const payload: Record<string, unknown> = {
      type: "request",
      id,
      path,
      body: body ?? {},
    };
    if (opts?.idempotencyKey !== undefined) {
      payload["idempotency_key"] = opts.idempotencyKey;
    }
    const encoded = JSON.stringify(payload);
    if (UTF8_ENCODER.encode(encoded).byteLength > MAX_WS_FRAME_BYTES) {
      return Promise.resolve({ kind: "not_sent" });
    }

    return new Promise<WsRpcAttempt>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | null = null;
      let onAbort: (() => void) | null = null;

      const cleanup = (): void => {
        if (timer !== null) {
          clearTimeout(timer);
          timer = null;
        }
        if (onAbort !== null && opts?.signal) {
          opts.signal.removeEventListener("abort", onAbort);
          onAbort = null;
        }
      };

      if (timeoutMs > 0) {
        timer = setTimeout(() => {
          this.pending.delete(id);
          cleanup();
          reject(new Error(`WebSocket RPC timed out after ${timeoutMs}ms (${path})`));
        }, timeoutMs);
        unrefTimer(timer);
      }

      if (opts?.signal) {
        const signal = opts.signal;
        onAbort = () => {
          this.pending.delete(id);
          cleanup();
          reject(signal.reason ?? new DOMException("The operation was aborted", "AbortError"));
        };
        signal.addEventListener("abort", onAbort, { once: true });
      }

      this.pending.set(id, { resolve, cleanup });
      try {
        ws.send(encoded);
      } catch (err) {
        this.pending.delete(id);
        cleanup();
        resolve({
          kind: "disconnected",
          error: err instanceof Error ? err : new Error(String(err)),
        });
      }
    });
  }

  sendSubscribe(customerIds: readonly string[], minSeq?: number): void {
    if (customerIds.length === 0 || !this.socket || this.socket.readyState !== WS_OPEN) {
      return;
    }
    for (const chunk of this.cache.subscribeChunks(customerIds)) {
      const payload =
        minSeq !== undefined
          ? { type: "subscribe", customer_ids: chunk, min_seq: minSeq }
          : { type: "subscribe", customer_ids: chunk };
      this.socket.send(JSON.stringify(payload));
    }
  }

  sendUnsubscribe(customerIds: readonly string[]): void {
    if (customerIds.length === 0 || !this.socket || this.socket.readyState !== WS_OPEN) {
      return;
    }
    for (const chunk of this.cache.subscribeChunks(customerIds)) {
      this.socket.send(JSON.stringify({ type: "unsubscribe", customer_ids: chunk }));
    }
  }

  close(): void {
    this.closed = true;
    this.rpcEnabled = false;
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.failPendingDisconnect("AttosClient WebSocket closed while request was in flight");
    const ws = this.socket;
    this.socket = null;
    if (ws) {
      ws.close();
    }
    this.cache.markDisconnected();
  }

  private failPendingDisconnect(message: string): void {
    if (this.pending.size === 0) {
      return;
    }
    const entries = Array.from(this.pending.values());
    this.pending.clear();
    for (const entry of entries) {
      entry.cleanup();
      entry.resolve({ kind: "disconnected", error: new Error(message) });
    }
  }

  private scheduleReconnect(): void {
    if (this.closed || this.reconnectTimer !== null) {
      return;
    }
    const exp = Math.min(
      this.reconnectMaxMs,
      this.reconnectBaseMs * Math.pow(2, Math.min(this.reconnectAttempts, 16)),
    );
    this.reconnectAttempts += 1;
    const jitter = Math.floor(exp * 0.2 * this.jitterFn());
    const delay = Math.min(this.reconnectMaxMs, exp + jitter);
    const timer = setTimeout(() => {
      this.reconnectTimer = null;
      this.ensureConnected();
    }, delay);
    unrefTimer(timer);
    this.reconnectTimer = timer;
  }
}
