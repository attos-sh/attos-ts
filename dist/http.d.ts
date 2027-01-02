import type { components } from "./generated/openapi.js";
export type ApiErrorBody = components["schemas"]["ApiError"];
export type CommandRejectedBody = components["schemas"]["CommandRejectedError"];
export type GatewayErrorBody = components["schemas"]["GatewayError"];
export interface HttpTransportOptions {
    baseUrl: string;
    apiKey?: string;
    timeoutMs?: number;
    fetch?: typeof globalThis.fetch;
}
export interface RequestCallOptions {
    apiKey?: string;
    idempotencyKey?: string;
    headers?: Record<string, string>;
    signal?: AbortSignal;
}
export declare class AttosApiError extends Error {
    readonly status: number;
    readonly code: string;
    readonly reasonCode?: number;
    readonly detailCode?: number;
    readonly body: unknown;
    constructor(params: {
        status: number;
        code: string;
        message: string;
        reasonCode?: number;
        detailCode?: number;
        body: unknown;
    });
}
export declare function decodeGatewayResponse<Resp>(status: number, parsed: unknown): Resp;
export declare class HttpTransport {
    readonly baseUrl: string;
    readonly timeoutMs: number;
    private readonly defaultApiKey?;
    private readonly fetchImpl;
    constructor(opts: HttpTransportOptions);
    get<Resp>(path: string, opts?: RequestCallOptions): Promise<Resp>;
    getBytes(path: string, opts?: RequestCallOptions): Promise<Uint8Array>;
    post<Req, Resp>(path: string, body: Req, opts?: RequestCallOptions): Promise<Resp>;
    private sendRaw;
    private parseJsonBody;
    private request;
}
