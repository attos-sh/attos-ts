import { CustomerStreamCache, } from "./cache.js";
import { decodeGatewayResponse, HttpTransport } from "./http.js";
import { runOutcome, withReservation, } from "./outcome.js";
import { StreamConnection } from "./stream.js";
function hasIdempotencyKey(opts) {
    return typeof opts?.idempotencyKey === "string" && opts.idempotencyKey.trim().length > 0;
}
function isWsInFlightLimit(body) {
    return (body !== null &&
        typeof body === "object" &&
        body["error"] === "ws_in_flight_limit");
}
export class AttosClient {
    http;
    now;
    cacheEnabled;
    wsRpcEnabled;
    fallbackConsistency;
    cache;
    stream;
    constructor(opts) {
        this.http = new HttpTransport({
            baseUrl: opts.baseUrl,
            apiKey: opts.apiKey,
            timeoutMs: opts.timeoutMs,
            fetch: opts.fetch,
        });
        this.now = opts.now ?? Date.now;
        const cacheOpts = opts.cache;
        const hasKey = Boolean(opts.apiKey);
        this.cacheEnabled = cacheOpts?.enabled ?? hasKey;
        this.wsRpcEnabled = opts.wsRpc ?? (this.cacheEnabled && hasKey);
        this.fallbackConsistency = cacheOpts?.fallbackConsistency ?? "eventual";
        this.cache = new CustomerStreamCache({
            maxCustomers: cacheOpts?.maxCustomers,
            maxMinSeqEntries: cacheOpts?.maxMinSeqEntries,
        });
        if ((this.cacheEnabled || this.wsRpcEnabled) && opts.apiKey) {
            this.stream = new StreamConnection({
                baseUrl: opts.baseUrl,
                apiKey: opts.apiKey,
                cache: this.cache,
                webSocketFactory: opts.webSocketFactory,
                reconnectBaseMs: cacheOpts?.reconnectBaseMs,
                reconnectMaxMs: cacheOpts?.reconnectMaxMs,
                onError: cacheOpts?.onError,
            });
            if (cacheOpts?.eagerConnect) {
                this.stream.ensureConnected();
            }
        }
        else {
            this.stream = null;
        }
    }
    healthz() {
        return this.http.get("/healthz", { apiKey: "" });
    }
    provisionSandbox(req) {
        return this.http.post("/v1/agent.provision", req ?? {}, { apiKey: "" });
    }
    startAgentClaim(req) {
        return this.http.post("/v1/agent.start_claim", req, { apiKey: "" });
    }
    completeAgentClaim(req) {
        return this.http.post("/v1/agent.complete_claim", req, { apiKey: "" });
    }
    upsertOrg(req, adminToken) {
        return this.http.post("/v1/orgs.upsert", req, { apiKey: adminToken });
    }
    upsertModelPricing(req, adminToken) {
        return this.http.post("/v1/models.pricing.upsert", req, { apiKey: adminToken });
    }
    createFeature(req) {
        return this.postRpc("/v1/features.create", req, undefined, false);
    }
    createPlan(req) {
        return this.postRpc("/v1/plans.create", req, undefined, false);
    }
    getOrCreateCustomer(req) {
        return this.postMutation("/v1/customers.get_or_create", req, req.id);
    }
    getCustomer(req) {
        if (this.cacheEnabled) {
            this.watch([req.id]);
        }
        const payload = this.applyReadConsistency(req, req.id);
        return this.postRpc("/v1/customers.get", payload, undefined, true);
    }
    setBillingControls(req) {
        return this.postMutation("/v1/customers.billing_controls.set", req, req.customer_id);
    }
    createEntity(req) {
        return this.postMutation("/v1/entities.create", req, req.customer_id);
    }
    deleteEntity(req) {
        return this.postMutation("/v1/entities.delete", req, req.customer_id);
    }
    getEntity(req) {
        const payload = this.applyReadConsistency(req, req.customer_id);
        return this.postRpc("/v1/entities.get", payload, undefined, true);
    }
    async check(req, opts) {
        if (this.cacheEnabled) {
            const hit = this.cache.evaluateLocalCheck(req, opts, this.now());
            if (hit) {
                return hit;
            }
            this.watch([req.customer_id], req.min_seq ?? undefined);
        }
        const sendEvent = req.send_event === true;
        const payload = sendEvent ? req : this.applyReadConsistency(req, req.customer_id);
        const retryOnDisconnect = !sendEvent || hasIdempotencyKey(opts);
        const res = await this.postRpc("/v1/balances.check", payload, opts, retryOnDisconnect);
        if (sendEvent && res.event_seq > 0) {
            this.cache.noteMutationSeq(req.customer_id, res.event_seq);
        }
        return res;
    }
    track(req, opts) {
        return this.postMutation("/v1/balances.track", req, req.customer_id, opts, true);
    }
    trackTokens(req, opts) {
        return this.postMutation("/v1/balances.track_tokens", req, req.customer_id, opts, true);
    }
    reserve(req, opts) {
        return this.postMutation("/v1/balances.reserve", req, req.customer_id, opts, true);
    }
    finalize(req, opts) {
        return this.postMutation("/v1/balances.finalize", req, req.customer_id, opts, true);
    }
    createBalance(req, opts) {
        return this.postMutation("/v1/balances.create", req, req.customer_id, opts, true);
    }
    attachBilling(req, opts) {
        return this.postMutation("/v1/billing.attach", req, req.customer_id, opts, true);
    }
    getCatalog(req = {}) {
        return this.postRpc("/v1/catalog.get", req, undefined, true);
    }
    adoptBilling(req, opts) {
        return this.postMutation("/v1/billing.adopt", req, req.customer_id, opts, true);
    }
    cancelBilling(req, opts) {
        return this.postMutation("/v1/billing.cancel", req, req.customer_id, opts, true);
    }
    changePlan(req, opts) {
        return this.postMutation("/v1/billing.change_plan", req, req.customer_id, opts, true);
    }
    getInvoicePdf(invoiceId, opts) {
        return this.getRaw(`/v1/invoices/${encodeURIComponent(invoiceId)}/pdf`, opts);
    }
    listDisplayNames(req = {}) {
        return this.postRpc("/v1/display_names.list", req, undefined, true);
    }
    setDisplayName(req) {
        return this.postRpc("/v1/display_names.set", req, undefined, true);
    }
    listVaultProviders() {
        return this.postRpc("/v1/org.vault.list", {}, undefined, true);
    }
    connectVaultProvider(req) {
        return this.postRpc("/v1/org.vault.connect", req, undefined, true);
    }
    disconnectVaultProvider(req) {
        return this.postRpc("/v1/org.vault.disconnect", req, undefined, true);
    }
    upsertCustomerVaultInstrument(req) {
        return this.postRpc("/v1/customers.vault_instruments.upsert", req, undefined, true);
    }
    listCustomerVaultInstruments(req) {
        return this.postRpc("/v1/customers.vault_instruments.list", req, undefined, true);
    }
    upsertCustomerPaymentMethod(req) {
        return this.postRpc("/v1/customers.payment_methods.upsert", req, undefined, true);
    }
    listCustomerPaymentMethods(req) {
        return this.postRpc("/v1/customers.payment_methods.list", req, undefined, true);
    }
    previewAttach(req) {
        return this.postRpc("/v1/billing.preview_attach", req, undefined, true);
    }
    queryUsage(req) {
        return this.postRpc("/v1/usage.query", req, undefined, true);
    }
    listLedger(req) {
        return this.postRpc("/v1/ledger.list", req, undefined, true);
    }
    upsertAnalyticsRates(req) {
        return this.postRpc("/v1/analytics.rates.upsert", req, undefined, true);
    }
    listAnalyticsRates(req = {}) {
        return this.postRpc("/v1/analytics.rates.list", req, undefined, true);
    }
    queryMargin(req) {
        return this.postRpc("/v1/analytics.margin", req, undefined, true);
    }
    queryRunway(req = {}) {
        return this.postRpc("/v1/analytics.runway", req, undefined, true);
    }
    runBacktest(req) {
        return this.postRpc("/v1/analytics.backtest", req, undefined, true);
    }
    previewChangePlan(req) {
        return this.postRpc("/v1/billing.preview_change_plan", req, undefined, true);
    }
    createCheckoutSession(req, opts) {
        return this.postRpc("/v1/billing.checkout_session", req, opts, false);
    }
    createPortalSession(req, opts) {
        return this.postRpc("/v1/billing.portal_session", req, opts, false);
    }
    settleInvoice(req, opts) {
        return this.postMutation("/v1/invoices.settle", req, req.customer_id, opts, true);
    }
    getTrustTiers() {
        return this.postRpc("/v1/billing.trust_tiers.get", {}, undefined, true);
    }
    setTrustTiers(req) {
        return this.postRpc("/v1/billing.trust_tiers.set", req, undefined, true);
    }
    receivables(req = {}) {
        return this.postRpc("/v1/analytics.receivables", req, undefined, true);
    }
    listSettlementProviders() {
        return this.postRpc("/v1/org.settlement.list", {}, undefined, true);
    }
    connectSettlementProvider(req) {
        return this.postRpc("/v1/org.settlement.connect", req, undefined, true);
    }
    disconnectSettlementProvider(req) {
        return this.postRpc("/v1/org.settlement.disconnect", req, undefined, true);
    }
    setSettlementSettings(req) {
        return this.postRpc("/v1/org.settlement.settings.set", req, undefined, true);
    }
    setCustomerBillingProfile(req) {
        return this.postRpc("/v1/customers.billing_profile.set", req, undefined, true);
    }
    exportErpJournal(req) {
        return this.postRpc("/v1/analytics.erp_journal", req, undefined, true);
    }
    exportRevRec(req) {
        return this.postRpc("/v1/analytics.rev_rec", req, undefined, true);
    }
    getCustomerStatement(req) {
        return this.postRpc("/v1/customers.statement", req, undefined, true);
    }
    getRoutingPolicy() {
        return this.postRpc("/v1/org.routing.get", {}, undefined, true);
    }
    setRoutingPolicy(req) {
        return this.postRpc("/v1/org.routing.set", req, undefined, true);
    }
    simulateRouting(req) {
        return this.postRpc("/v1/org.routing.simulate", req, undefined, true);
    }
    routingSavings(req = {}) {
        return this.postRpc("/v1/analytics.routing_savings", req, undefined, true);
    }
    createCommit(req, opts) {
        return this.postMutation("/v1/contracts.commits.create", req, req.customer_id, opts, true);
    }
    cancelCommit(req, opts) {
        return this.postMutation("/v1/contracts.commits.cancel", req, req.customer_id, opts, true);
    }
    listCommits(req = {}) {
        return this.postRpc("/v1/contracts.commits.list", req, undefined, true);
    }
    setCustomerRateCard(req) {
        return this.postMutation("/v1/customers.rate_card.set", req, req.customer_id);
    }
    getCustomerRateCard(req) {
        return this.postRpc("/v1/customers.rate_card.get", req, undefined, true);
    }
    createCustomerSessionToken(req) {
        return this.postRpc("/v1/customers.session_token", req, undefined, false);
    }
    listWebhooks() {
        return this.postRpc("/v1/org.webhooks.list", {}, undefined, true);
    }
    createWebhook(req) {
        return this.postRpc("/v1/org.webhooks.create", req, undefined, false);
    }
    deleteWebhook(req) {
        return this.postRpc("/v1/org.webhooks.delete", req, undefined, true);
    }
    listWebhookDeliveries(req = {}) {
        return this.postRpc("/v1/org.webhooks.deliveries", req, undefined, true);
    }
    createAdjustment(req, opts) {
        return this.postMutation("/v1/billing.adjustments.create", req, req.customer_id, opts, true);
    }
    listAdjustments(req = {}) {
        return this.postRpc("/v1/billing.adjustments.list", req, undefined, true);
    }
    withReservation(opts, fn) {
        return withReservation(this, opts, fn);
    }
    runOutcome(opts, fn) {
        return runOutcome(this, opts, fn);
    }
    getCachedCustomer(customerId, explicitMinSeq) {
        return this.cache.getCachedCustomer(customerId, this.now(), explicitMinSeq);
    }
    watch(customerIds, minSeq) {
        const { added, evicted } = this.cache.watch(customerIds);
        if (!this.stream) {
            return;
        }
        this.stream.ensureConnected();
        if (evicted.length > 0) {
            this.stream.sendUnsubscribe(evicted);
        }
        if (added.length > 0) {
            this.stream.sendSubscribe(added, minSeq);
        }
    }
    unwatch(customerIds) {
        const removed = this.cache.unwatch(customerIds);
        if (removed.length > 0) {
            this.stream?.sendUnsubscribe(removed);
        }
    }
    close() {
        this.stream?.close();
    }
    async postRpc(path, req, opts, retryOnDisconnect) {
        if (!this.wsRpcEnabled || !this.stream || opts?.apiKey !== undefined) {
            return this.http.post(path, req, opts);
        }
        this.stream.ensureConnected();
        const attempt = await this.stream.sendRequest(path, req, opts, this.http.timeoutMs);
        if (attempt.kind === "not_sent") {
            return this.http.post(path, req, opts);
        }
        if (attempt.kind === "response") {
            if (attempt.status === 429 && isWsInFlightLimit(attempt.body)) {
                return this.http.post(path, req, opts);
            }
            return decodeGatewayResponse(attempt.status, attempt.body);
        }
        if (retryOnDisconnect) {
            return this.http.post(path, req, opts);
        }
        throw attempt.error;
    }
    async postMutation(path, req, customerId, opts, supportsIdempotency = false) {
        const retryOnDisconnect = supportsIdempotency && hasIdempotencyKey(opts);
        const res = await this.postRpc(path, req, opts, retryOnDisconnect);
        if (res.event_seq > 0 && !res.lease_pending) {
            this.cache.noteMutationSeq(customerId, res.event_seq);
        }
        return res;
    }
    applyReadConsistency(req, customerId) {
        if (req.consistency === "strong") {
            return req;
        }
        const minSeq = this.cache.requiredMinSeq(customerId, req.min_seq);
        if (minSeq <= 0) {
            return req;
        }
        const callerEventual = req.consistency === "eventual" || req.min_seq != null || req.max_wait_ms != null;
        if (!callerEventual && this.fallbackConsistency !== "eventual") {
            return req;
        }
        return {
            ...req,
            consistency: req.consistency ?? "eventual",
            min_seq: minSeq,
        };
    }
    postRaw(path, body, opts) {
        return this.http.post(path, body, opts);
    }
    getRaw(path, opts) {
        return this.http.getBytes(path, opts);
    }
}
