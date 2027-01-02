import type { RequestCallOptions } from "./http.js";
export interface CompatPostTarget {
    postRaw<Req, Resp>(path: string, body: Req, opts?: RequestCallOptions): Promise<Resp>;
}
export interface CompatShimOptions {
    valueProperty?: string;
    customerIdMap?: Record<string, string>;
    featureIdMap?: Record<string, string>;
    onShadowError?: (err: unknown) => void;
    maxInFlight?: number;
}
export interface MetronomeCompatEvent {
    customer_id: string;
    event_type: string;
    transaction_id: string;
    timestamp?: string;
    properties?: Record<string, unknown>;
}
export interface OrbCompatEvent {
    idempotency_key: string;
    external_customer_id?: string;
    customer_id?: string;
    event_name: string;
    timestamp?: string;
    properties?: Record<string, unknown>;
}
export interface StripeMeterEvent {
    event_name: string;
    identifier?: string;
    timestamp?: string;
    payload: Record<string, unknown> & {
        customer_id?: string;
        stripe_customer_id?: string;
        value?: string | number;
    };
}
export interface LagoCompatEvent {
    transaction_id: string;
    external_customer_id?: string;
    external_subscription_id?: string;
    code: string;
    timestamp?: string | number;
    properties?: Record<string, unknown>;
}
export interface CompatIngestResponse {
    provider: string;
    accepted: number;
    replayed: number;
    failed: number;
    validation_failed?: Array<{
        idempotency_key: string | null;
        validation_errors: string[];
    }>;
    results: Array<{
        index: number;
        idempotency_key: string | null;
        customer_id: string;
        feature_id: string;
        value: string;
        status: "accepted" | "failed";
        replayed?: boolean;
        event_seq?: number;
        error?: string;
    }>;
}
export interface MetronomeCompatClient<PrimaryResult = CompatIngestResponse> {
    v1: {
        usage: {
            ingest(events: MetronomeCompatEvent[]): Promise<CompatIngestResponse | PrimaryResult>;
        };
    };
    flush(): Promise<void>;
}
export declare function createMetronomeCompatClient<PrimaryResult = CompatIngestResponse>(attos: CompatPostTarget, opts?: CompatShimOptions & {
    primary?: {
        v1: {
            usage: {
                ingest(events: MetronomeCompatEvent[]): Promise<PrimaryResult>;
            };
        };
    };
}): MetronomeCompatClient<PrimaryResult>;
export interface OrbCompatClient<PrimaryResult = CompatIngestResponse> {
    events: {
        ingest(params: {
            events: OrbCompatEvent[];
        }): Promise<CompatIngestResponse | PrimaryResult>;
    };
    flush(): Promise<void>;
}
export declare function createOrbCompatClient<PrimaryResult = CompatIngestResponse>(attos: CompatPostTarget, opts?: CompatShimOptions & {
    primary?: {
        events: {
            ingest(params: {
                events: OrbCompatEvent[];
            }): Promise<PrimaryResult>;
        };
    };
}): OrbCompatClient<PrimaryResult>;
export interface StripeCompatClient<PrimaryResult = CompatIngestResponse> {
    billing: {
        meterEvents: {
            create(event: StripeMeterEvent): Promise<CompatIngestResponse | PrimaryResult>;
        };
    };
    flush(): Promise<void>;
}
export declare function createStripeCompatClient<PrimaryResult = CompatIngestResponse>(attos: CompatPostTarget, opts?: CompatShimOptions & {
    primary?: {
        billing: {
            meterEvents: {
                create(event: StripeMeterEvent): Promise<PrimaryResult>;
            };
        };
    };
}): StripeCompatClient<PrimaryResult>;
export interface LagoCompatClient<PrimaryResult = CompatIngestResponse> {
    events: {
        create(params: {
            event: LagoCompatEvent;
        } | {
            events: LagoCompatEvent[];
        }): Promise<CompatIngestResponse | PrimaryResult>;
    };
    flush(): Promise<void>;
}
export declare function createLagoCompatClient<PrimaryResult = CompatIngestResponse>(attos: CompatPostTarget, opts?: CompatShimOptions & {
    primary?: {
        events: {
            create(params: {
                event: LagoCompatEvent;
            } | {
                events: LagoCompatEvent[];
            }): Promise<PrimaryResult>;
        };
    };
}): LagoCompatClient<PrimaryResult>;
