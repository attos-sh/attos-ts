export class OutcomeDeniedError extends Error {
    checkResponse;
    constructor(checkResponse) {
        super(`outcome precheck denied (remaining=${checkResponse.remaining}, granted=${checkResponse.granted})`);
        this.name = "OutcomeDeniedError";
        this.checkResponse = checkResponse;
    }
}
export async function runOutcome(client, opts, fn) {
    const prefix = opts.idempotency_key_prefix ?? `outcome:${opts.lock_key}`;
    const ttlMs = opts.ttl_ms ?? 60_000;
    const onTimeout = opts.on_timeout ?? "release";
    if (opts.precheck) {
        const chk = await client.check({
            customer_id: opts.customer_id,
            entity_id: opts.entity_id ?? null,
            feature_id: opts.feature_id,
            required: opts.required,
            overage_behavior: opts.overage_behavior,
            properties: opts.properties ?? null,
        });
        if (!chk.allowed) {
            throw new OutcomeDeniedError(chk);
        }
    }
    const reservation = await client.reserve({
        customer_id: opts.customer_id,
        entity_id: opts.entity_id ?? null,
        feature_id: opts.feature_id,
        lock_key: opts.lock_key,
        required: opts.required,
        expires_at_ms: Date.now() + ttlMs,
        on_timeout: onTimeout,
        overage_behavior: opts.overage_behavior,
        properties: opts.properties ?? null,
    }, { idempotencyKey: `${prefix}:reserve` });
    const tokenUsages = [];
    let tokenSeq = 0;
    const ctx = {
        lockId: reservation.lock_id,
        lockKey: opts.lock_key,
        reservedGrant: reservation.reserved_grant,
        expiresAtMs: reservation.expires_at_ms,
        tokenUsages,
        async trackTokens(req, callOpts) {
            tokenSeq += 1;
            const res = await client.trackTokens({
                ...req,
                customer_id: req.customer_id ?? opts.customer_id,
                entity_id: req.entity_id !== undefined ? req.entity_id : (opts.entity_id ?? null),
                feature_id: req.feature_id ?? opts.feature_id,
                overage_behavior: req.overage_behavior !== undefined
                    ? req.overage_behavior
                    : opts.overage_behavior,
            }, {
                ...callOpts,
                idempotencyKey: callOpts?.idempotencyKey ?? `${prefix}:tokens:${tokenSeq}`,
            });
            tokenUsages.push(res);
            return res;
        },
    };
    let outcome;
    try {
        outcome = await fn(ctx);
    }
    catch (err) {
        try {
            await client.finalize({
                customer_id: opts.customer_id,
                lock_key: opts.lock_key,
                action: "release",
            }, { idempotencyKey: `${prefix}:finalize` });
        }
        catch {
            // Best-effort release; preserve original callback failure.
        }
        throw err;
    }
    const action = outcome.action ?? (outcome.billable === false ? "release" : "confirm");
    const finalization = await client.finalize({
        customer_id: opts.customer_id,
        lock_key: opts.lock_key,
        action,
        override_value: action === "confirm" ? (outcome.override_value ?? null) : null,
    }, { idempotencyKey: `${prefix}:finalize` });
    return {
        value: outcome.value,
        reservation,
        finalization,
        tokenUsages,
    };
}
export async function withReservation(client, opts, fn) {
    return runOutcome(client, opts, async (ctx) => ({
        value: await fn(ctx),
        action: "confirm",
    }));
}
