import {
  CustomerStreamCache,
  type BalancesCheckReq,
  type BalancesCheckResponse,
  type LocalCheckResult,
  type StreamCustomerSnapshot,
} from "./cache.js";
import type { components } from "./generated/openapi.js";
import { decodeGatewayResponse, HttpTransport, type RequestCallOptions } from "./http.js";
import {
  runOutcome,
  withReservation,
  type OutcomeContext,
  type OutcomeOptions,
  type OutcomeReceipt,
  type OutcomeResult,
} from "./outcome.js";
import { StreamConnection, type WebSocketFactory } from "./stream.js";

type Schemas = components["schemas"];

function hasIdempotencyKey(opts?: RequestCallOptions): boolean {
  return typeof opts?.idempotencyKey === "string" && opts.idempotencyKey.trim().length > 0;
}

function isWsInFlightLimit(body: unknown): boolean {
  return (
    body !== null &&
    typeof body === "object" &&
    (body as Record<string, unknown>)["error"] === "ws_in_flight_limit"
  );
}

export interface ClientCacheOptions {
  enabled?: boolean;
  maxCustomers?: number;
  maxMinSeqEntries?: number;
  eagerConnect?: boolean;
  fallbackConsistency?: "strong" | "eventual";
  reconnectBaseMs?: number;
  reconnectMaxMs?: number;
  onError?: (err: unknown) => void;
}

export interface AttosClientOptions {
  baseUrl: string;
  apiKey?: string;
  timeoutMs?: number;
  fetch?: typeof globalThis.fetch;
  now?: () => number;
  webSocketFactory?: WebSocketFactory;
  wsRpc?: boolean;
  cache?: ClientCacheOptions;
}

export type CheckCallResponse = BalancesCheckResponse | LocalCheckResult;

export class AttosClient {
  private readonly http: HttpTransport;
  private readonly now: () => number;
  private readonly cacheEnabled: boolean;
  private readonly wsRpcEnabled: boolean;
  private readonly fallbackConsistency: "strong" | "eventual";
  readonly cache: CustomerStreamCache;
  private readonly stream: StreamConnection | null;

  constructor(opts: AttosClientOptions) {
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
    } else {
      this.stream = null;
    }
  }

  healthz(): Promise<Schemas["HealthzResponse"]> {
    return this.http.get("/healthz", { apiKey: "" });
  }

  provisionSandbox(req?: Schemas["AgentProvisionReq"]): Promise<Schemas["AgentProvisionResponse"]> {
    return this.http.post("/v1/agent.provision", req ?? {}, { apiKey: "" });
  }

  startAgentClaim(req: Schemas["AgentStartClaimReq"]): Promise<Schemas["AgentStartClaimResponse"]> {
    return this.http.post("/v1/agent.start_claim", req, { apiKey: "" });
  }

  completeAgentClaim(
    req: Schemas["AgentCompleteClaimReq"],
  ): Promise<Schemas["AgentCompleteClaimResponse"]> {
    return this.http.post("/v1/agent.complete_claim", req, { apiKey: "" });
  }

  upsertOrg(
    req: Schemas["OrgsUpsertReq"],
    adminToken: string,
  ): Promise<Schemas["OrgsUpsertResponse"]> {
    return this.http.post("/v1/orgs.upsert", req, { apiKey: adminToken });
  }

  upsertModelPricing(
    req: Schemas["ModelsPricingUpsertReq"],
    adminToken: string,
  ): Promise<Schemas["ModelsPricingUpsertResponse"]> {
    return this.http.post("/v1/models.pricing.upsert", req, { apiKey: adminToken });
  }

  createFeature(req: Schemas["FeaturesCreateReq"]): Promise<Schemas["FeaturesCreateResponse"]> {
    return this.postRpc("/v1/features.create", req, undefined, false);
  }

  createPlan(req: Schemas["PlansCreateReq"]): Promise<Schemas["PlansCreateResponse"]> {
    return this.postRpc("/v1/plans.create", req, undefined, false);
  }

  getOrCreateCustomer(
    req: Schemas["CustomerGetOrCreateReq"],
  ): Promise<Schemas["CustomerGetOrCreateResponse"]> {
    return this.postMutation("/v1/customers.get_or_create", req, req.id);
  }

  getCustomer(req: Schemas["CustomerGetReq"]): Promise<Schemas["CustomerGetResponse"]> {
    if (this.cacheEnabled) {
      this.watch([req.id]);
    }
    const payload = this.applyReadConsistency(req, req.id);
    return this.postRpc("/v1/customers.get", payload, undefined, true);
  }

  setBillingControls(
    req: Schemas["BillingControlsSetReq"],
  ): Promise<Schemas["BillingControlsSetResponse"]> {
    return this.postMutation("/v1/customers.billing_controls.set", req, req.customer_id);
  }

  createEntity(req: Schemas["EntitiesCreateReq"]): Promise<Schemas["EntitiesCreateResponse"]> {
    return this.postMutation("/v1/entities.create", req, req.customer_id);
  }

  deleteEntity(req: Schemas["EntitiesKeyReq"]): Promise<Schemas["EntitiesDeleteResponse"]> {
    return this.postMutation("/v1/entities.delete", req, req.customer_id);
  }

  getEntity(req: Schemas["EntityGetReq"]): Promise<Schemas["EntityGetResponse"]> {
    const payload = this.applyReadConsistency(req, req.customer_id);
    return this.postRpc("/v1/entities.get", payload, undefined, true);
  }

  async check(req: BalancesCheckReq, opts?: RequestCallOptions): Promise<CheckCallResponse> {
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
    const res = await this.postRpc<BalancesCheckReq, BalancesCheckResponse>(
      "/v1/balances.check",
      payload,
      opts,
      retryOnDisconnect,
    );
    if (sendEvent && res.event_seq > 0) {
      this.cache.noteMutationSeq(req.customer_id, res.event_seq);
    }
    return res;
  }

  track(
    req: Schemas["BalancesTrackReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BalancesTrackResponse"]> {
    return this.postMutation("/v1/balances.track", req, req.customer_id, opts, true);
  }

  trackTokens(
    req: Schemas["BalancesTrackTokensReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BalancesTrackResponse"]> {
    return this.postMutation("/v1/balances.track_tokens", req, req.customer_id, opts, true);
  }

  reserve(
    req: Schemas["BalancesReserveReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BalancesReserveResponse"]> {
    return this.postMutation("/v1/balances.reserve", req, req.customer_id, opts, true);
  }

  finalize(
    req: Schemas["BalancesFinalizeReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BalancesFinalizeResponse"]> {
    return this.postMutation("/v1/balances.finalize", req, req.customer_id, opts, true);
  }

  createBalance(
    req: Schemas["BalancesCreateReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BalancesCreateResponse"]> {
    return this.postMutation("/v1/balances.create", req, req.customer_id, opts, true);
  }

  attachBilling(
    req: Schemas["BillingAttachReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BillingAttachResponse"]> {
    return this.postMutation("/v1/billing.attach", req, req.customer_id, opts, true);
  }

  getCatalog(
    req: Schemas["CatalogGetReq"] = {},
  ): Promise<Schemas["CatalogGetResponse"]> {
    return this.postRpc("/v1/catalog.get", req, undefined, true);
  }

  adoptBilling(
    req: Schemas["BillingAdoptReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BillingAdoptResponse"]> {
    return this.postMutation("/v1/billing.adopt", req, req.customer_id, opts, true);
  }

  cancelBilling(
    req: Schemas["BillingCancelReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BillingCancelResponse"]> {
    return this.postMutation("/v1/billing.cancel", req, req.customer_id, opts, true);
  }

  changePlan(
    req: Schemas["BillingChangePlanReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BillingChangePlanResponse"]> {
    return this.postMutation("/v1/billing.change_plan", req, req.customer_id, opts, true);
  }

  getInvoicePdf(invoiceId: string, opts?: RequestCallOptions): Promise<Uint8Array> {
    return this.getRaw(`/v1/invoices/${encodeURIComponent(invoiceId)}/pdf`, opts);
  }

  listDisplayNames(
    req: Schemas["DisplayNamesListReq"] = {},
  ): Promise<Schemas["DisplayNamesListResponse"]> {
    return this.postRpc("/v1/display_names.list", req, undefined, true);
  }

  setDisplayName(
    req: Schemas["DisplayNameSetReq"],
  ): Promise<Schemas["DisplayNameSetResponse"]> {
    return this.postRpc("/v1/display_names.set", req, undefined, true);
  }

  listVaultProviders(): Promise<Schemas["OrgVaultListResponse"]> {
    return this.postRpc("/v1/org.vault.list", {}, undefined, true);
  }

  connectVaultProvider(
    req: Schemas["OrgVaultConnectRequest"],
  ): Promise<Schemas["OrgVaultConnectResponse"]> {
    return this.postRpc("/v1/org.vault.connect", req, undefined, true);
  }

  disconnectVaultProvider(
    req: Schemas["OrgVaultDisconnectRequest"],
  ): Promise<Schemas["OrgVaultDisconnectResponse"]> {
    return this.postRpc("/v1/org.vault.disconnect", req, undefined, true);
  }

  upsertCustomerVaultInstrument(
    req: Schemas["CustomerVaultInstrumentUpsertRequest"],
  ): Promise<Schemas["CustomerVaultInstrumentView"]> {
    return this.postRpc("/v1/customers.vault_instruments.upsert", req, undefined, true);
  }

  listCustomerVaultInstruments(
    req: Schemas["CustomerVaultInstrumentListRequest"],
  ): Promise<Schemas["CustomerVaultInstrumentListResponse"]> {
    return this.postRpc("/v1/customers.vault_instruments.list", req, undefined, true);
  }

  upsertCustomerPaymentMethod(
    req: Schemas["CustomerPaymentMethodUpsertRequest"],
  ): Promise<Schemas["CustomerPaymentMethodView"]> {
    return this.postRpc("/v1/customers.payment_methods.upsert", req, undefined, true);
  }

  listCustomerPaymentMethods(
    req: Schemas["CustomerPaymentMethodListRequest"],
  ): Promise<Schemas["CustomerPaymentMethodListResponse"]> {
    return this.postRpc("/v1/customers.payment_methods.list", req, undefined, true);
  }

  previewAttach(req: Schemas["BillingAttachReq"]): Promise<Schemas["BillingPreviewAttachResponse"]> {
    return this.postRpc("/v1/billing.preview_attach", req, undefined, true);
  }

  queryUsage(req: Schemas["UsageQueryReq"]): Promise<Schemas["UsageQueryResponse"]> {
    return this.postRpc("/v1/usage.query", req, undefined, true);
  }

  listLedger(req: Schemas["LedgerListReq"]): Promise<Schemas["LedgerListResponse"]> {
    return this.postRpc("/v1/ledger.list", req, undefined, true);
  }

  upsertAnalyticsRates(
    req: Schemas["AnalyticsRatesUpsertReq"],
  ): Promise<Schemas["AnalyticsRatesUpsertResponse"]> {
    return this.postRpc("/v1/analytics.rates.upsert", req, undefined, true);
  }

  listAnalyticsRates(
    req: Schemas["AnalyticsRatesListReq"] = {},
  ): Promise<Schemas["AnalyticsRatesListResponse"]> {
    return this.postRpc("/v1/analytics.rates.list", req, undefined, true);
  }

  queryMargin(req: Schemas["AnalyticsMarginReq"]): Promise<Schemas["AnalyticsMarginResponse"]> {
    return this.postRpc("/v1/analytics.margin", req, undefined, true);
  }

  queryRunway(
    req: Schemas["AnalyticsRunwayReq"] = {},
  ): Promise<Schemas["AnalyticsRunwayResponse"]> {
    return this.postRpc("/v1/analytics.runway", req, undefined, true);
  }

  runBacktest(
    req: Schemas["AnalyticsBacktestReq"],
  ): Promise<Schemas["AnalyticsBacktestResponse"]> {
    return this.postRpc("/v1/analytics.backtest", req, undefined, true);
  }

  previewChangePlan(
    req: Schemas["BillingPreviewChangePlanReq"],
  ): Promise<Schemas["BillingPreviewChangePlanResponse"]> {
    return this.postRpc("/v1/billing.preview_change_plan", req, undefined, true);
  }

  createCheckoutSession(
    req: Schemas["BillingCheckoutSessionReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BillingCheckoutSessionResponse"]> {
    return this.postRpc("/v1/billing.checkout_session", req, opts, false);
  }

  createPortalSession(
    req: Schemas["BillingPortalSessionReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BillingPortalSessionResponse"]> {
    return this.postRpc("/v1/billing.portal_session", req, opts, false);
  }

  settleInvoice(
    req: Schemas["InvoicesSettleReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["InvoicesSettleResponse"]> {
    return this.postMutation("/v1/invoices.settle", req, req.customer_id, opts, true);
  }

  getTrustTiers(): Promise<Schemas["BillingTrustTiersResponse"]> {
    return this.postRpc("/v1/billing.trust_tiers.get", {}, undefined, true);
  }

  setTrustTiers(
    req: Schemas["BillingTrustTiersSetReq"],
  ): Promise<Schemas["BillingTrustTiersResponse"]> {
    return this.postRpc("/v1/billing.trust_tiers.set", req, undefined, true);
  }

  receivables(
    req: Schemas["AnalyticsReceivablesReq"] = {},
  ): Promise<Schemas["AnalyticsReceivablesResponse"]> {
    return this.postRpc("/v1/analytics.receivables", req, undefined, true);
  }

  listSettlementProviders(): Promise<Schemas["OrgSettlementListResponse"]> {
    return this.postRpc("/v1/org.settlement.list", {}, undefined, true);
  }

  connectSettlementProvider(
    req: Schemas["OrgSettlementConnectRequest"],
  ): Promise<Schemas["OrgSettlementConnectResponse"]> {
    return this.postRpc("/v1/org.settlement.connect", req, undefined, true);
  }

  disconnectSettlementProvider(
    req: Schemas["OrgSettlementDisconnectRequest"],
  ): Promise<Schemas["OrgSettlementDisconnectResponse"]> {
    return this.postRpc("/v1/org.settlement.disconnect", req, undefined, true);
  }

  setSettlementSettings(
    req: Schemas["OrgSettlementSettingsSetRequest"],
  ): Promise<Schemas["OrgSettlementSettingsResponse"]> {
    return this.postRpc("/v1/org.settlement.settings.set", req, undefined, true);
  }

  setCustomerBillingProfile(
    req: Schemas["CustomerBillingProfileSetRequest"],
  ): Promise<Schemas["CustomerBillingProfileResponse"]> {
    return this.postRpc("/v1/customers.billing_profile.set", req, undefined, true);
  }

  exportErpJournal(
    req: Schemas["AnalyticsErpJournalRequest"],
  ): Promise<Schemas["AnalyticsErpJournalResponse"]> {
    return this.postRpc("/v1/analytics.erp_journal", req, undefined, true);
  }

  exportRevRec(
    req: Schemas["AnalyticsRevRecRequest"],
  ): Promise<Schemas["AnalyticsRevRecResponse"]> {
    return this.postRpc("/v1/analytics.rev_rec", req, undefined, true);
  }

  getCustomerStatement(
    req: Schemas["CustomerStatementRequest"],
  ): Promise<Schemas["CustomerStatementResponse"]> {
    return this.postRpc("/v1/customers.statement", req, undefined, true);
  }

  getRoutingPolicy(): Promise<Schemas["OrgRoutingGetResponse"]> {
    return this.postRpc("/v1/org.routing.get", {}, undefined, true);
  }

  setRoutingPolicy(
    req: Schemas["OrgRoutingSetRequest"],
  ): Promise<Schemas["OrgRoutingSetResponse"]> {
    return this.postRpc("/v1/org.routing.set", req, undefined, true);
  }

  simulateRouting(
    req: Schemas["OrgRoutingSimulateRequest"],
  ): Promise<Schemas["OrgRoutingSimulateResponse"]> {
    return this.postRpc("/v1/org.routing.simulate", req, undefined, true);
  }

  routingSavings(
    req: Schemas["AnalyticsRoutingSavingsRequest"] = {},
  ): Promise<Schemas["AnalyticsRoutingSavingsResponse"]> {
    return this.postRpc("/v1/analytics.routing_savings", req, undefined, true);
  }

  createCommit(
    req: Schemas["ContractsCommitCreateReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["ContractsCommitCreateResponse"]> {
    return this.postMutation(
      "/v1/contracts.commits.create",
      req,
      req.customer_id,
      opts,
      true,
    );
  }

  cancelCommit(
    req: Schemas["ContractsCommitCancelReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["ContractsCommitCancelResponse"]> {
    return this.postMutation(
      "/v1/contracts.commits.cancel",
      req,
      req.customer_id,
      opts,
      true,
    );
  }

  listCommits(
    req: Schemas["ContractsCommitListReq"] = {},
  ): Promise<Schemas["ContractsCommitListResponse"]> {
    return this.postRpc("/v1/contracts.commits.list", req, undefined, true);
  }

  setCustomerRateCard(
    req: Schemas["CustomerRateCardSetReq"],
  ): Promise<Schemas["CustomerRateCardSetResponse"]> {
    return this.postMutation("/v1/customers.rate_card.set", req, req.customer_id);
  }

  getCustomerRateCard(
    req: Schemas["CustomerRateCardGetReq"],
  ): Promise<Schemas["CustomerRateCardGetResponse"]> {
    return this.postRpc("/v1/customers.rate_card.get", req, undefined, true);
  }

  createCustomerSessionToken(
    req: Schemas["CustomersSessionTokenReq"],
  ): Promise<Schemas["CustomersSessionTokenResponse"]> {
    return this.postRpc("/v1/customers.session_token", req, undefined, false);
  }

  listWebhooks(): Promise<Schemas["OrgWebhooksListResponse"]> {
    return this.postRpc("/v1/org.webhooks.list", {}, undefined, true);
  }

  createWebhook(
    req: Schemas["OrgWebhookCreateReq"],
  ): Promise<Schemas["OrgWebhookCreateResponse"]> {
    return this.postRpc("/v1/org.webhooks.create", req, undefined, false);
  }

  deleteWebhook(
    req: Schemas["OrgWebhookDeleteReq"],
  ): Promise<Schemas["OrgWebhookDeleteResponse"]> {
    return this.postRpc("/v1/org.webhooks.delete", req, undefined, true);
  }

  listWebhookDeliveries(
    req: Schemas["OrgWebhookDeliveriesReq"] = {},
  ): Promise<Schemas["OrgWebhookDeliveriesResponse"]> {
    return this.postRpc("/v1/org.webhooks.deliveries", req, undefined, true);
  }

  createAdjustment(
    req: Schemas["BillingAdjustmentCreateReq"],
    opts?: RequestCallOptions,
  ): Promise<Schemas["BillingAdjustmentResponse"]> {
    return this.postMutation("/v1/billing.adjustments.create", req, req.customer_id, opts, true);
  }

  listAdjustments(
    req: Schemas["BillingAdjustmentListReq"] = {},
  ): Promise<Schemas["BillingAdjustmentListResponse"]> {
    return this.postRpc("/v1/billing.adjustments.list", req, undefined, true);
  }

  withReservation<T>(
    opts: OutcomeOptions,
    fn: (ctx: OutcomeContext) => Promise<T> | T,
  ): Promise<OutcomeReceipt<T>> {
    return withReservation(this, opts, fn);
  }

  runOutcome<T>(
    opts: OutcomeOptions,
    fn: (ctx: OutcomeContext) => Promise<OutcomeResult<T>> | OutcomeResult<T>,
  ): Promise<OutcomeReceipt<T>> {
    return runOutcome(this, opts, fn);
  }

  getCachedCustomer(
    customerId: string,
    explicitMinSeq?: number,
  ): StreamCustomerSnapshot | null {
    return this.cache.getCachedCustomer(customerId, this.now(), explicitMinSeq);
  }

  watch(customerIds: readonly string[], minSeq?: number): void {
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

  unwatch(customerIds: readonly string[]): void {
    const removed = this.cache.unwatch(customerIds);
    if (removed.length > 0) {
      this.stream?.sendUnsubscribe(removed);
    }
  }

  close(): void {
    this.stream?.close();
  }

  private async postRpc<Req, Resp>(
    path: string,
    req: Req,
    opts: RequestCallOptions | undefined,
    retryOnDisconnect: boolean,
  ): Promise<Resp> {
    if (!this.wsRpcEnabled || !this.stream || opts?.apiKey !== undefined) {
      return this.http.post<Req, Resp>(path, req, opts);
    }
    this.stream.ensureConnected();
    const attempt = await this.stream.sendRequest(path, req, opts, this.http.timeoutMs);
    if (attempt.kind === "not_sent") {
      return this.http.post<Req, Resp>(path, req, opts);
    }
    if (attempt.kind === "response") {
      if (attempt.status === 429 && isWsInFlightLimit(attempt.body)) {
        return this.http.post<Req, Resp>(path, req, opts);
      }
      return decodeGatewayResponse<Resp>(attempt.status, attempt.body);
    }
    if (retryOnDisconnect) {
      return this.http.post<Req, Resp>(path, req, opts);
    }
    throw attempt.error;
  }

  private async postMutation<
    Req,
    Resp extends { event_seq: number; lease_pending?: boolean | null },
  >(
    path: string,
    req: Req,
    customerId: string,
    opts?: RequestCallOptions,
    supportsIdempotency = false,
  ): Promise<Resp> {
    const retryOnDisconnect = supportsIdempotency && hasIdempotencyKey(opts);
    const res = await this.postRpc<Req, Resp>(path, req, opts, retryOnDisconnect);
    if (res.event_seq > 0 && !res.lease_pending) {
      this.cache.noteMutationSeq(customerId, res.event_seq);
    }
    return res;
  }

  private applyReadConsistency<
    T extends {
      consistency?: Schemas["ReadConsistency"];
      min_seq?: number | null;
      max_wait_ms?: number | null;
    },
  >(req: T, customerId: string): T {
    if (req.consistency === "strong") {
      return req;
    }
    const minSeq = this.cache.requiredMinSeq(customerId, req.min_seq);
    if (minSeq <= 0) {
      return req;
    }
    const callerEventual =
      req.consistency === "eventual" || req.min_seq != null || req.max_wait_ms != null;
    if (!callerEventual && this.fallbackConsistency !== "eventual") {
      return req;
    }
    return {
      ...req,
      consistency: req.consistency ?? "eventual",
      min_seq: minSeq,
    };
  }

  postRaw<Req, Resp>(path: string, body: Req, opts?: RequestCallOptions): Promise<Resp> {
    return this.http.post<Req, Resp>(path, body, opts);
  }

  getRaw(path: string, opts?: RequestCallOptions): Promise<Uint8Array> {
    return this.http.getBytes(path, opts);
  }
}
