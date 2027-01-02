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

export class AttosApiError extends Error {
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
  }) {
    super(params.message);
    this.name = "AttosApiError";
    this.status = params.status;
    this.code = params.code;
    this.reasonCode = params.reasonCode;
    this.detailCode = params.detailCode;
    this.body = params.body;
  }
}

export function decodeGatewayResponse<Resp>(status: number, parsed: unknown): Resp {
  if (status >= 200 && status < 300) {
    return parsed as Resp;
  }
  const obj =
    parsed !== null && typeof parsed === "object"
      ? (parsed as Record<string, unknown>)
      : undefined;
  if (obj?.error === "command_rejected" && typeof obj.reason_code === "number") {
    const reasonCode = obj.reason_code;
    const detailCode = typeof obj.detail_code === "number" ? obj.detail_code : 0;
    throw new AttosApiError({
      status,
      code: "command_rejected",
      message: `command_rejected (reason_code=${reasonCode}, detail_code=${detailCode})`,
      reasonCode,
      detailCode,
      body: parsed,
    });
  }
  const code = typeof obj?.error === "string" ? obj.error : `http_${status}`;
  const message =
    typeof obj?.message === "string"
      ? obj.message
      : typeof obj?.raw === "string" && obj.raw.length > 0
        ? obj.raw
        : `HTTP ${status}`;
  throw new AttosApiError({
    status,
    code,
    message,
    body: parsed,
  });
}

export class HttpTransport {
  readonly baseUrl: string;
  readonly timeoutMs: number;
  private readonly defaultApiKey?: string;
  private readonly fetchImpl: typeof globalThis.fetch;

  constructor(opts: HttpTransportOptions) {
    this.baseUrl = opts.baseUrl.replace(/\/+$/, "");
    this.defaultApiKey = opts.apiKey;
    this.timeoutMs = opts.timeoutMs ?? 10_000;
    this.fetchImpl = opts.fetch ?? globalThis.fetch;
  }

  async get<Resp>(path: string, opts?: RequestCallOptions): Promise<Resp> {
    return this.request<Resp>("GET", path, undefined, opts);
  }

  async getBytes(path: string, opts?: RequestCallOptions): Promise<Uint8Array> {
    const resp = await this.sendRaw("GET", path, undefined, opts);
    if (resp.status >= 200 && resp.status < 300) {
      return new Uint8Array(await resp.arrayBuffer());
    }
    return decodeGatewayResponse<never>(resp.status, await this.parseJsonBody(resp));
  }

  async post<Req, Resp>(path: string, body: Req, opts?: RequestCallOptions): Promise<Resp> {
    return this.request<Resp>("POST", path, body, opts);
  }

  private async sendRaw(
    method: "GET" | "POST",
    path: string,
    body: unknown,
    opts?: RequestCallOptions,
  ): Promise<Response> {
    const headers: Record<string, string> = {};
    if (opts?.headers) {
      for (const [k, v] of Object.entries(opts.headers)) {
        headers[k.toLowerCase()] = v;
      }
    }
    const bearer = opts?.apiKey ?? this.defaultApiKey;
    if (bearer !== undefined && bearer.length > 0) {
      headers["authorization"] = `Bearer ${bearer}`;
    }
    if (opts?.idempotencyKey !== undefined) {
      headers["idempotency-key"] = opts.idempotencyKey;
    }
    let encodedBody: string | undefined;
    if (method === "POST" && body !== undefined) {
      headers["content-type"] = "application/json";
      encodedBody = JSON.stringify(body);
    }

    const signals: AbortSignal[] = [];
    if (this.timeoutMs > 0) {
      signals.push(AbortSignal.timeout(this.timeoutMs));
    }
    if (opts?.signal) {
      signals.push(opts.signal);
    }
    const signal =
      signals.length === 0
        ? undefined
        : signals.length === 1
          ? signals[0]
          : AbortSignal.any(signals);

    return this.fetchImpl(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: encodedBody,
      signal,
    });
  }

  private async parseJsonBody(resp: Response): Promise<unknown> {
    const text = await resp.text();
    if (text.length === 0) {
      return null;
    }
    try {
      return JSON.parse(text);
    } catch {
      return { raw: text };
    }
  }

  private async request<Resp>(
    method: "GET" | "POST",
    path: string,
    body: unknown,
    opts?: RequestCallOptions,
  ): Promise<Resp> {
    const resp = await this.sendRaw(method, path, body, opts);
    return decodeGatewayResponse<Resp>(resp.status, await this.parseJsonBody(resp));
  }
}
