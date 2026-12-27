import type { CustomerStreamCache } from "./cache.js";
import type { RequestCallOptions } from "./http.js";
export declare const MAX_WS_FRAME_BYTES: number;
export declare const DEFAULT_MAX_IN_FLIGHT_RPCS = 64;
export type WsRpcAttempt = {
    kind: "not_sent";
} | {
    kind: "response";
    status: number;
    body: unknown;
} | {
    kind: "disconnected";
    error: Error;
};
export interface WebSocketLike {
    readonly readyState: number;
    onopen: ((ev: unknown) => void) | null;
    onmessage: ((ev: {
        data: unknown;
    }) => void) | null;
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
export declare class StreamConnection {
    private readonly wsBaseUrl;
    private readonly apiKey;
    private readonly cache;
    private readonly factory;
    private readonly reconnectBaseMs;
    private readonly reconnectMaxMs;
    private readonly jitterFn;
    private readonly onError?;
    private socket;
    private closed;
    private reconnectAttempts;
    private reconnectTimer;
    private rpcEnabled;
    private maxInFlight;
    private nextReqId;
    private readonly pending;
    constructor(opts: StreamConnectionOptions);
    isRpcReady(): boolean;
    ensureConnected(): void;
    sendRequest(path: string, body: unknown, opts: RequestCallOptions | undefined, timeoutMs: number): Promise<WsRpcAttempt>;
    sendSubscribe(customerIds: readonly string[], minSeq?: number): void;
    sendUnsubscribe(customerIds: readonly string[]): void;
    close(): void;
    private failPendingDisconnect;
    private scheduleReconnect;
}
