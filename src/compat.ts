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
  validation_failed?: Array<{ idempotency_key: string | null; validation_errors: string[] }>;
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

function buildHeaders(valueProperty?: string): Record<string, string> | undefined {
  return valueProperty && valueProperty.trim().length > 0
    ? { "x-attos-value-property": valueProperty.trim() }
    : undefined;
}

function remap(value: string, map?: Record<string, string>): string {
  return map && Object.prototype.hasOwnProperty.call(map, value) ? map[value]! : value;
}

function createShadowDispatcher(opts?: CompatShimOptions) {
  const maxInFlight = Math.max(1, opts?.maxInFlight ?? 32);
  const inFlight = new Set<Promise<void>>();

  const reportError = (err: unknown) => {
    try {
      opts?.onShadowError?.(err);
    } catch {
      // Isolate shadow error callbacks from the primary ingest path.
    }
  };

  async function sendOrMirror<Req, PrimaryResult>(
    attos: CompatPostTarget,
    path: string,
    body: Req,
    primaryFn?: () => Promise<PrimaryResult>,
  ): Promise<CompatIngestResponse | PrimaryResult> {
    const headers = buildHeaders(opts?.valueProperty);
    const mirror = () => attos.postRaw<Req, CompatIngestResponse>(path, body, { headers });
    if (!primaryFn) {
      return mirror();
    }
    if (inFlight.size >= maxInFlight) {
      reportError(new Error("shadow compat queue full"));
      return primaryFn();
    }
    const task = Promise.resolve()
      .then(mirror)
      .then(() => undefined)
      .catch(reportError)
      .finally(() => {
        inFlight.delete(task);
      });
    inFlight.add(task);
    return primaryFn();
  }

  async function flush(): Promise<void> {
    while (inFlight.size > 0) {
      await Promise.allSettled([...inFlight]);
    }
  }

  return { sendOrMirror, flush };
}

export interface MetronomeCompatClient<PrimaryResult = CompatIngestResponse> {
  v1: {
    usage: {
      ingest(
        events: MetronomeCompatEvent[],
      ): Promise<CompatIngestResponse | PrimaryResult>;
    };
  };
  flush(): Promise<void>;
}

export function createMetronomeCompatClient<PrimaryResult = CompatIngestResponse>(
  attos: CompatPostTarget,
  opts?: CompatShimOptions & {
    primary?: { v1: { usage: { ingest(events: MetronomeCompatEvent[]): Promise<PrimaryResult> } } };
  },
): MetronomeCompatClient<PrimaryResult> {
  const dispatcher = createShadowDispatcher(opts);
  return {
    v1: {
      usage: {
        ingest(events: MetronomeCompatEvent[]) {
          const mapped = events.map((ev) => ({
            ...ev,
            customer_id: remap(ev.customer_id, opts?.customerIdMap),
            event_type: remap(ev.event_type, opts?.featureIdMap),
          }));
          const primary = opts?.primary;
          return dispatcher.sendOrMirror(
            attos,
            "/compat/metronome/v1/ingest",
            mapped,
            primary ? () => primary.v1.usage.ingest(events) : undefined,
          );
        },
      },
    },
    flush: dispatcher.flush,
  };
}

export interface OrbCompatClient<PrimaryResult = CompatIngestResponse> {
  events: {
    ingest(params: { events: OrbCompatEvent[] }): Promise<CompatIngestResponse | PrimaryResult>;
  };
  flush(): Promise<void>;
}

export function createOrbCompatClient<PrimaryResult = CompatIngestResponse>(
  attos: CompatPostTarget,
  opts?: CompatShimOptions & {
    primary?: { events: { ingest(params: { events: OrbCompatEvent[] }): Promise<PrimaryResult> } };
  },
): OrbCompatClient<PrimaryResult> {
  const dispatcher = createShadowDispatcher(opts);
  return {
    events: {
      ingest(params: { events: OrbCompatEvent[] }) {
        const mapped = {
          events: params.events.map((ev) => ({
            ...ev,
            external_customer_id: ev.external_customer_id
              ? remap(ev.external_customer_id, opts?.customerIdMap)
              : undefined,
            customer_id: ev.customer_id ? remap(ev.customer_id, opts?.customerIdMap) : undefined,
            event_name: remap(ev.event_name, opts?.featureIdMap),
          })),
        };
        const primary = opts?.primary;
        return dispatcher.sendOrMirror(
          attos,
          "/compat/orb/v1/events",
          mapped,
          primary ? () => primary.events.ingest(params) : undefined,
        );
      },
    },
    flush: dispatcher.flush,
  };
}

export interface StripeCompatClient<PrimaryResult = CompatIngestResponse> {
  billing: {
    meterEvents: {
      create(event: StripeMeterEvent): Promise<CompatIngestResponse | PrimaryResult>;
    };
  };
  flush(): Promise<void>;
}

export function createStripeCompatClient<PrimaryResult = CompatIngestResponse>(
  attos: CompatPostTarget,
  opts?: CompatShimOptions & {
    primary?: { billing: { meterEvents: { create(event: StripeMeterEvent): Promise<PrimaryResult> } } };
  },
): StripeCompatClient<PrimaryResult> {
  const dispatcher = createShadowDispatcher(opts);
  return {
    billing: {
      meterEvents: {
        create(event: StripeMeterEvent) {
          const payload = { ...event.payload };
          if (typeof payload.customer_id === "string" && payload.customer_id.trim()) {
            payload.customer_id = remap(payload.customer_id, opts?.customerIdMap);
          } else if (
            typeof payload.stripe_customer_id === "string" &&
            payload.stripe_customer_id.trim()
          ) {
            payload.stripe_customer_id = remap(payload.stripe_customer_id, opts?.customerIdMap);
          }
          const mapped: StripeMeterEvent = {
            ...event,
            event_name: remap(event.event_name, opts?.featureIdMap),
            payload,
          };
          const primary = opts?.primary;
          return dispatcher.sendOrMirror(
            attos,
            "/compat/stripe/v1/billing/meter_events",
            mapped,
            primary ? () => primary.billing.meterEvents.create(event) : undefined,
          );
        },
      },
    },
    flush: dispatcher.flush,
  };
}

export interface LagoCompatClient<PrimaryResult = CompatIngestResponse> {
  events: {
    create(params: { event: LagoCompatEvent } | { events: LagoCompatEvent[] }): Promise<CompatIngestResponse | PrimaryResult>;
  };
  flush(): Promise<void>;
}

export function createLagoCompatClient<PrimaryResult = CompatIngestResponse>(
  attos: CompatPostTarget,
  opts?: CompatShimOptions & {
    primary?: {
      events: {
        create(params: { event: LagoCompatEvent } | { events: LagoCompatEvent[] }): Promise<PrimaryResult>;
      };
    };
  },
): LagoCompatClient<PrimaryResult> {
  const dispatcher = createShadowDispatcher(opts);
  const mapEvent = (ev: LagoCompatEvent): LagoCompatEvent => ({
    ...ev,
    external_customer_id: ev.external_customer_id
      ? remap(ev.external_customer_id, opts?.customerIdMap)
      : undefined,
    code: remap(ev.code, opts?.featureIdMap),
  });
  return {
    events: {
      create(params: { event: LagoCompatEvent } | { events: LagoCompatEvent[] }) {
        const mapped =
          "event" in params
            ? { event: mapEvent(params.event) }
            : { events: params.events.map(mapEvent) };
        const primary = opts?.primary;
        return dispatcher.sendOrMirror(
          attos,
          "/compat/lago/api/v1/events",
          mapped,
          primary ? () => primary.events.create(params) : undefined,
        );
      },
    },
    flush: dispatcher.flush,
  };
}
