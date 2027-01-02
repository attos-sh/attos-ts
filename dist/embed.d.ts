import type { components } from "./generated/openapi.js";
type Schemas = components["schemas"];
export interface BrowserWebSocketLike {
    readyState: number;
    addEventListener(type: string, listener: (ev: {
        data?: unknown;
    }) => void): void;
    removeEventListener?(type: string, listener: (ev: {
        data?: unknown;
    }) => void): void;
    send(data: string): void;
    close(): void;
}
export type BrowserWebSocketFactory = (url: string) => BrowserWebSocketLike;
export interface FetchCustomerSessionOptions {
    fetch?: typeof globalThis.fetch;
    signal?: AbortSignal;
}
/** Fetch read-only customer portal snapshot using a short-lived `cses_...` session token. */
export declare function fetchCustomerSession(baseUrl: string, sessionToken: string, opts?: FetchCustomerSessionOptions): Promise<Schemas["CustomerSessionSnapshotResponse"]>;
/**
 * Fetch an exact-decimal customer credit burn-down & audit statement using a
 * short-lived `cses_...` session token carrying `ledger:read` scope.
 */
export declare function fetchCustomerStatement(baseUrl: string, sessionToken: string, req: Schemas["CustomerSessionStatementRequest"], opts?: FetchCustomerSessionOptions): Promise<Schemas["CustomerStatementResponse"]>;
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
export declare function subscribeCustomerBalance(opts: SubscribeCustomerBalanceOptions): {
    close: () => void;
};
export {};
