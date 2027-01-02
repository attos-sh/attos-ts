import type { RequestCallOptions } from "./http.js";

export interface CompatPostTarget {
  postRaw<Req, Resp>(path: string, body: Req, opts?: RequestCallOptions): Promise<Resp>;
}

export interface CompatShimOptions {
  valueProperty?: string;
  customerIdMap?: Record<string, string>;
  featureIdMap?: Record<string, string>;
  onShadowError?: (err: unknown) => void;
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

async function sendOrMirror<Req, PrimaryResult>(
  attos: CompatPostTarget,
  path: string,
  body: Req,
  opts: CompatShimOptions | undefined,
  primaryFn?: () => Promise<PrimaryResult>,
): Promise<CompatIngestResponse | PrimaryResult> {
  const headers = buildHeaders(opts?.valueProperty);
  const mirror = () => attos.postRaw<Req, CompatIngestResponse>(path, body, { headers });
  if (!primaryFn) {
    return mirror();
  }
  void Promise.resolve()
    .then(mirror)
    .catch((err) => {
      try {
        opts?.onShadowError?.(err);
      } catch {
        // Isolate shadow error callbacks from the primary ingest path.
      }
    });
  return primaryFn();
}

export interface MetronomeCompatClient<PrimaryResult = CompatIngestResponse> {
  v1: {
    usage: {
      ingest(
        events: MetronomeCompatEvent[],
      ): Promise<CompatIngestResponse | PrimaryResult>;
    };
  };
}

export function createMetronomeCompatClient<PrimaryResult = CompatIngestResponse>(
  attos: CompatPostTarget,
  opts?: CompatShimOptions & {
    primary?: { v1: { usage: { ingest(events: MetronomeCompatEvent[]): Promise<PrimaryResult> } } };
  },
): MetronomeCompatClient<PrimaryResult> {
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
          return sendOrMirror(
            attos,
            "/compat/metronome/v1/ingest",
            mapped,
            opts,
            primary ? () => primary.v1.usage.ingest(events) : undefined,
          );
        },
      },
    },
  };
}

export interface OrbCompatClient<PrimaryResult = CompatIngestResponse> {
  events: {
    ingest(params: { events: OrbCompatEvent[] }): Promise<CompatIngestResponse | PrimaryResult>;
  };
}

export function createOrbCompatClient<PrimaryResult = CompatIngestResponse>(
  attos: CompatPostTarget,
  opts?: CompatShimOptions & {
    primary?: { events: { ingest(params: { events: OrbCompatEvent[] }): Promise<PrimaryResult> } };
  },
): OrbCompatClient<PrimaryResult> {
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
        return sendOrMirror(
          attos,
          "/compat/orb/v1/events",
          mapped,
          opts,
          primary ? () => primary.events.ingest(params) : undefined,
        );
      },
    },
  };
}
