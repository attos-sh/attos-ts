function buildHeaders(valueProperty) {
    return valueProperty && valueProperty.trim().length > 0
        ? { "x-attos-value-property": valueProperty.trim() }
        : undefined;
}
function remap(value, map) {
    return map && Object.prototype.hasOwnProperty.call(map, value) ? map[value] : value;
}
async function sendOrMirror(attos, path, body, opts, primaryFn) {
    const headers = buildHeaders(opts?.valueProperty);
    const mirror = () => attos.postRaw(path, body, { headers });
    if (!primaryFn) {
        return mirror();
    }
    void Promise.resolve()
        .then(mirror)
        .catch((err) => {
        try {
            opts?.onShadowError?.(err);
        }
        catch {
            // Isolate shadow error callbacks from the primary ingest path.
        }
    });
    return primaryFn();
}
export function createMetronomeCompatClient(attos, opts) {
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
                    return sendOrMirror(attos, "/compat/metronome/v1/ingest", mapped, opts, primary ? () => primary.v1.usage.ingest(events) : undefined);
                },
            },
        },
    };
}
export function createOrbCompatClient(attos, opts) {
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
                return sendOrMirror(attos, "/compat/orb/v1/events", mapped, opts, primary ? () => primary.events.ingest(params) : undefined);
            },
        },
    };
}
