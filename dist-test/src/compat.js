function buildHeaders(valueProperty) {
    return valueProperty && valueProperty.trim().length > 0
        ? { "x-attos-value-property": valueProperty.trim() }
        : undefined;
}
function remap(value, map) {
    return map && Object.prototype.hasOwnProperty.call(map, value) ? map[value] : value;
}
function createShadowDispatcher(opts) {
    const maxInFlight = Math.max(1, opts?.maxInFlight ?? 32);
    const inFlight = new Set();
    const reportError = (err) => {
        try {
            opts?.onShadowError?.(err);
        }
        catch {
            // Isolate shadow error callbacks from the primary ingest path.
        }
    };
    async function sendOrMirror(attos, path, body, primaryFn) {
        const headers = buildHeaders(opts?.valueProperty);
        const mirror = () => attos.postRaw(path, body, { headers });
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
    async function flush() {
        while (inFlight.size > 0) {
            await Promise.allSettled([...inFlight]);
        }
    }
    return { sendOrMirror, flush };
}
export function createMetronomeCompatClient(attos, opts) {
    const dispatcher = createShadowDispatcher(opts);
    return {
        v1: {
            usage: {
                ingest(events) {
                    const mapped = events.map((ev) => ({
                        ...ev,
                        customer_id: remap(ev.customer_id, opts?.customerIdMap),
                        event_type: remap(ev.event_type, opts?.featureIdMap),
                    }));
                    const primary = opts?.primary;
                    return dispatcher.sendOrMirror(attos, "/compat/metronome/v1/ingest", mapped, primary ? () => primary.v1.usage.ingest(events) : undefined);
                },
            },
        },
        flush: dispatcher.flush,
    };
}
export function createOrbCompatClient(attos, opts) {
    const dispatcher = createShadowDispatcher(opts);
    return {
        events: {
            ingest(params) {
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
                return dispatcher.sendOrMirror(attos, "/compat/orb/v1/events", mapped, primary ? () => primary.events.ingest(params) : undefined);
            },
        },
        flush: dispatcher.flush,
    };
}
export function createStripeCompatClient(attos, opts) {
    const dispatcher = createShadowDispatcher(opts);
    return {
        billing: {
            meterEvents: {
                create(event) {
                    const payload = { ...event.payload };
                    if (typeof payload.customer_id === "string" && payload.customer_id.trim()) {
                        payload.customer_id = remap(payload.customer_id, opts?.customerIdMap);
                    }
                    else if (typeof payload.stripe_customer_id === "string" &&
                        payload.stripe_customer_id.trim()) {
                        payload.stripe_customer_id = remap(payload.stripe_customer_id, opts?.customerIdMap);
                    }
                    const mapped = {
                        ...event,
                        event_name: remap(event.event_name, opts?.featureIdMap),
                        payload,
                    };
                    const primary = opts?.primary;
                    return dispatcher.sendOrMirror(attos, "/compat/stripe/v1/billing/meter_events", mapped, primary ? () => primary.billing.meterEvents.create(event) : undefined);
                },
            },
        },
        flush: dispatcher.flush,
    };
}
export function createLagoCompatClient(attos, opts) {
    const dispatcher = createShadowDispatcher(opts);
    const mapEvent = (ev) => ({
        ...ev,
        external_customer_id: ev.external_customer_id
            ? remap(ev.external_customer_id, opts?.customerIdMap)
            : undefined,
        code: remap(ev.code, opts?.featureIdMap),
    });
    return {
        events: {
            create(params) {
                const mapped = "event" in params
                    ? { event: mapEvent(params.event) }
                    : { events: params.events.map(mapEvent) };
                const primary = opts?.primary;
                return dispatcher.sendOrMirror(attos, "/compat/lago/api/v1/events", mapped, primary ? () => primary.events.create(params) : undefined);
            },
        },
        flush: dispatcher.flush,
    };
}
