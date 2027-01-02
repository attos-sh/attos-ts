export class AttosApiError extends Error {
    status;
    code;
    reasonCode;
    detailCode;
    body;
    constructor(params) {
        super(params.message);
        this.name = "AttosApiError";
        this.status = params.status;
        this.code = params.code;
        this.reasonCode = params.reasonCode;
        this.detailCode = params.detailCode;
        this.body = params.body;
    }
}
export function decodeGatewayResponse(status, parsed) {
    if (status >= 200 && status < 300) {
        return parsed;
    }
    const obj = parsed !== null && typeof parsed === "object"
        ? parsed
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
    const message = typeof obj?.message === "string"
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
    baseUrl;
    timeoutMs;
    defaultApiKey;
    fetchImpl;
    constructor(opts) {
        this.baseUrl = opts.baseUrl.replace(/\/+$/, "");
        this.defaultApiKey = opts.apiKey;
        this.timeoutMs = opts.timeoutMs ?? 10_000;
        this.fetchImpl = opts.fetch ?? globalThis.fetch;
    }
    async get(path, opts) {
        return this.request("GET", path, undefined, opts);
    }
    async getBytes(path, opts) {
        const resp = await this.sendRaw("GET", path, undefined, opts);
        if (resp.status >= 200 && resp.status < 300) {
            return new Uint8Array(await resp.arrayBuffer());
        }
        return decodeGatewayResponse(resp.status, await this.parseJsonBody(resp));
    }
    async post(path, body, opts) {
        return this.request("POST", path, body, opts);
    }
    async sendRaw(method, path, body, opts) {
        const headers = {};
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
        let encodedBody;
        if (method === "POST" && body !== undefined) {
            headers["content-type"] = "application/json";
            encodedBody = JSON.stringify(body);
        }
        const signals = [];
        if (this.timeoutMs > 0) {
            signals.push(AbortSignal.timeout(this.timeoutMs));
        }
        if (opts?.signal) {
            signals.push(opts.signal);
        }
        const signal = signals.length === 0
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
    async parseJsonBody(resp) {
        const text = await resp.text();
        if (text.length === 0) {
            return null;
        }
        try {
            return JSON.parse(text);
        }
        catch {
            return { raw: text };
        }
    }
    async request(method, path, body, opts) {
        const resp = await this.sendRaw(method, path, body, opts);
        return decodeGatewayResponse(resp.status, await this.parseJsonBody(resp));
    }
}
