import type { components } from "./generated/openapi.js";
import { decodeGatewayResponse } from "./http.js";

type Schemas = components["schemas"];

export interface BrowserWebSocketLike {
  readyState: number;
  addEventListener(type: string, listener: (ev: { data?: unknown }) => void): void;
  removeEventListener?(type: string, listener: (ev: { data?: unknown }) => void): void;
  send(data: string): void;
  close(): void;
}

export type BrowserWebSocketFactory = (url: string) => BrowserWebSocketLike;

export interface FetchCustomerSessionOptions {
  fetch?: typeof globalThis.fetch;
  signal?: AbortSignal;
}

/** Fetch read-only customer portal snapshot using a short-lived `cses_...` session token. */
export async function fetchCustomerSession(
  baseUrl: string,
  sessionToken: string,
  opts?: FetchCustomerSessionOptions,
): Promise<Schemas["CustomerSessionSnapshotResponse"]> {
  const fetchFn = opts?.fetch ?? globalThis.fetch;
  const url = `${baseUrl.replace(/\/+$/, "")}/v1/customers.session.get`;
  const res = await fetchFn(url, {
    method: "POST",
    headers: {
      authorization: `Bearer ${sessionToken}`,
      "content-type": "application/json",
    },
    body: "{}",
    signal: opts?.signal,
  });
  const body: unknown = await res.json().catch(() => ({}));
  return decodeGatewayResponse<Schemas["CustomerSessionSnapshotResponse"]>(res.status, body);
}

/**
 * Fetch an exact-decimal customer credit burn-down & audit statement using a
 * short-lived `cses_...` session token carrying `ledger:read` scope.
 */
export async function fetchCustomerStatement(
  baseUrl: string,
  sessionToken: string,
  req: Schemas["CustomerSessionStatementRequest"],
  opts?: FetchCustomerSessionOptions,
): Promise<Schemas["CustomerStatementResponse"]> {
  const fetchFn = opts?.fetch ?? globalThis.fetch;
  const url = `${baseUrl.replace(/\/+$/, "")}/v1/customers.session.statement`;
  const res = await fetchFn(url, {
    method: "POST",
    headers: {
      authorization: `Bearer ${sessionToken}`,
      "content-type": "application/json",
    },
    body: JSON.stringify(req),
    signal: opts?.signal,
  });
  const body: unknown = await res.json().catch(() => ({}));
  return decodeGatewayResponse<Schemas["CustomerStatementResponse"]>(res.status, body);
}

export interface SubscribeCustomerBalanceOptions {
  baseUrl: string;
  sessionToken: string;
  customerId: string;
  onSnapshot: (customer: Schemas["StreamCustomerSnapshot"]) => void;
  onError?: (err: unknown) => void;
  webSocketFactory?: BrowserWebSocketFactory;
}

/**
 * Subscribe to live balance updates for a single customer over WebSocket using a
 * short-lived `cses_...` token carrying `stream:read` scope.
 */
export function subscribeCustomerBalance(
  opts: SubscribeCustomerBalanceOptions,
): { close: () => void } {
  const httpBase = opts.baseUrl.replace(/\/+$/, "");
  const wsBase = httpBase.replace(/^http/i, "ws");
  const wsUrl = `${wsBase}/v1/stream?token=${encodeURIComponent(opts.sessionToken)}`;
  const factory: BrowserWebSocketFactory =
    opts.webSocketFactory ?? ((url: string) => new WebSocket(url));
  const ws = factory(wsUrl);
  let closed = false;

  const onOpen = () => {
    if (closed) return;
    ws.send(JSON.stringify({ type: "subscribe", customer_ids: [opts.customerId] }));
  };
  const onMessage = (ev: { data?: unknown }) => {
    if (closed) return;
    const raw = typeof ev.data === "string" ? ev.data : "";
    if (!raw) return;
    try {
      const frame = JSON.parse(raw) as Record<string, unknown>;
      if (frame["type"] === "snapshot" && frame["customer"] && typeof frame["customer"] === "object") {
        opts.onSnapshot(frame["customer"] as Schemas["StreamCustomerSnapshot"]);
      } else if (frame["type"] === "error") {
        opts.onError?.(frame);
      }
    } catch (err) {
      opts.onError?.(err);
    }
  };
  const onError = (err: unknown) => {
    if (!closed) {
      opts.onError?.(err);
    }
  };

  ws.addEventListener("open", onOpen);
  ws.addEventListener("message", onMessage);
  ws.addEventListener("error", onError);

  return {
    close() {
      if (closed) return;
      closed = true;
      ws.removeEventListener?.("open", onOpen);
      ws.removeEventListener?.("message", onMessage);
      ws.removeEventListener?.("error", onError);
      try {
        ws.close();
      } catch {
        // Ignore close errors.
      }
    },
  };
}
