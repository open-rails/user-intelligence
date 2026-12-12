import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"
import { resolveClientHeaders, type BaseClientOptions } from "./client/headers.js"

/** Supported preset lookback ranges on journey.AdminHandler. */
export type JourneyRange = "24h" | "7d" | "30d" | "90d"

/** Optional time-bucketing grain for funnel evaluations. */
export type JourneyGrain = "" | "hour" | "day"

/** Canonical buying-funnel event kinds tracked by User Intelligence journey. */
export type JourneyEventKind =
  | "page_viewed"
  | "cta_clicked"
  | "auth_started"
  | "auth_completed"
  | "checkout_created"
  | "checkout_abandoned"
  | "checkout_paid"
  | "payment_failed"

/** Ordered step matcher inside a named click-funnel definition. */
export interface FunnelStepDef {
  name: string
  event: JourneyEventKind
  path?: string
  cta?: string
  product_key?: string
  signed_in?: boolean | null
}

/** Operator-configured named click-funnel stored per scope. */
export interface FunnelDefinition {
  id: string
  scope: string
  slug: string
  name: string
  description?: string
  window_seconds: number
  steps: FunnelStepDef[]
  created_at: string
  updated_at: string
}

/** One ordered step in the canonical buying funnel. */
export interface CanonicalFunnelStep {
  kind: JourneyEventKind
  actors: number
  step_conversion: number
  overall_conversion: number
}

/** One time-bucketed slice of the canonical buying funnel. */
export interface CanonicalFunnelBucket {
  bucket: string
  steps: CanonicalFunnelStep[]
}

/** Unique-actor conversion summary across the canonical buying funnel. */
export interface CanonicalFunnelResult {
  steps: CanonicalFunnelStep[]
  buckets?: CanonicalFunnelBucket[]
}

/** Passive, objective drop-off breakdown row. */
export interface DropoffSummary {
  reason: string
  actors: number
  share: number
}

/** Authenticated user with buying intent who has not completed payment. */
export interface HighIntentNonBuyer {
  user_id: string
  highest_step: JourneyEventKind
  dropoff_reason: string
  intent_count: number
  last_product_key?: string
  last_country?: string
  last_source?: string
  last_seen_at: string
}

/** Response returned by GET /summary on journey.AdminHandler. */
export interface JourneySummaryResponse {
  range?: string
  from: string
  to: string
  funnel: CanonicalFunnelResult
  dropoff_reasons: DropoffSummary[]
  high_intent_non_buyers: HighIntentNonBuyer[]
}

/** One evaluated step in a saved or ad-hoc ordered click-funnel. */
export interface EvaluatedStep {
  index: number
  name: string
  event: JourneyEventKind
  actors: number
  from_prev_rate: number
  overall_rate: number
  dropoff_count: number
  dropoff_rate: number
}

/** One time-bucketed slice of an evaluated funnel. */
export interface EvaluatedBucket {
  bucket: string
  steps: EvaluatedStep[]
}

/** Strict ordered conversion result for a saved or ad-hoc funnel. */
export interface EvaluatedFunnel {
  slug?: string
  name?: string
  window_seconds: number
  from?: string
  to?: string
  grain?: string
  steps: EvaluatedStep[]
  buckets?: EvaluatedBucket[]
}

/** Payload accepted by PUT /funnels/{slug} and POST /funnels. */
export interface SaveFunnelInput {
  slug?: string
  name: string
  description?: string
  window_seconds: number
  steps: FunnelStepDef[]
}

/** Query parameters accepted by GET /summary on journey.AdminHandler. */
export interface JourneySummaryOptions {
  range?: JourneyRange
  from?: string
  to?: string
  grain?: JourneyGrain
  country?: string
  source?: string
  campaign?: string
  productKey?: string
  signedIn?: boolean
  minIntentEvents?: number
  limit?: number
}

/** Query parameters accepted by GET /funnels/{slug}/evaluate on journey.AdminHandler. */
export interface EvaluateSavedFunnelOptions {
  range?: JourneyRange
  from?: string
  to?: string
  grain?: JourneyGrain
  windowSeconds?: number
  country?: string
  source?: string
  campaign?: string
  productKey?: string
  signedIn?: boolean
}

/** Payload accepted by POST /funnels/evaluate on journey.AdminHandler. */
export interface EvaluateInlineFunnelInput {
  slug?: string
  steps?: FunnelStepDef[]
  window_seconds?: number
  range?: JourneyRange
  from?: string
  to?: string
  grain?: JourneyGrain
  country?: string
  source?: string
  campaign?: string
  product_key?: string
  signed_in?: boolean | null
}

export type FunnelsAdminClientOptions = BaseClientOptions

export interface FunnelsAdminClient {
  /** Fetches the canonical buying funnel, passive drop-off breakdown, and high-intent non-buyers. */
  getSummary(options?: JourneySummaryOptions, signal?: AbortSignal): Promise<JourneySummaryResponse>
  /** Lists all saved named click-funnel definitions in scope. */
  listFunnels(signal?: AbortSignal): Promise<FunnelDefinition[]>
  /** Loads one saved funnel definition by slug. */
  getFunnel(slug: string, signal?: AbortSignal): Promise<FunnelDefinition>
  /** Creates or updates a saved funnel keyed by slug (PUT /funnels/{slug}). */
  saveFunnel(slug: string, input: Omit<SaveFunnelInput, "slug">, signal?: AbortSignal): Promise<FunnelDefinition>
  /** Deletes a saved funnel by slug (DELETE /funnels/{slug}). */
  deleteFunnel(slug: string, signal?: AbortSignal): Promise<void>
  /** Evaluates a saved funnel over the requested window and optional filters. */
  evaluateSavedFunnel(slug: string, options?: EvaluateSavedFunnelOptions, signal?: AbortSignal): Promise<EvaluatedFunnel>
  /** Evaluates a saved funnel or inline ad-hoc steps via POST /funnels/evaluate. */
  evaluateFunnel(input: EvaluateInlineFunnelInput, signal?: AbortSignal): Promise<EvaluatedFunnel>
  /** Calls listener when refresh() is triggered. */
  subscribe(listener: () => void): () => void
  /** Tells every mounted funnels admin view on this client to reload. */
  refresh(): void
}

interface ListFunnelsWire {
  funnels?: FunnelDefinition[]
}

/**
 * Creates a browser/Node operator client for journey.AdminHandler.
 */
export function createFunnelsAdminClient(options: FunnelsAdminClientOptions): FunnelsAdminClient {
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))
  const listeners = new Set<() => void>()

  const refresh = () => {
    for (const listener of listeners) listener()
  }

  const buildHeaders = async (hasBody: boolean, signal?: AbortSignal): Promise<Headers> => {
    try {
      const { headers } = await resolveClientHeaders(options, hasBody)
      return headers
    } catch (error) {
      if (signal?.aborted) throw error
      throw toInboxError(error)
    }
  }

  const sendRaw = async (
    method: string,
    path: string,
    {
      signal,
      query,
      body,
    }: {
      signal?: AbortSignal
      query?: URLSearchParams
      body?: unknown
    } = {}
  ): Promise<Response> => {
    const hasBody = body !== undefined
    const headers = await buildHeaders(hasBody, signal)
    const search = query?.toString()
    const url = `${base}${path}${search ? `?${search}` : ""}`
    let res: Response
    try {
      res = await send(url, {
        method,
        headers,
        signal,
        body: hasBody ? JSON.stringify(body) : undefined,
      })
    } catch (error) {
      if (signal?.aborted) throw error
      throw new InboxError(0, "network_error", error instanceof Error ? error.message : String(error))
    }
    if (!res.ok) throw await readInboxError(res)
    return res
  }

  const requestJSON = async <T>(
    method: string,
    path: string,
    opts?: { signal?: AbortSignal; query?: URLSearchParams; body?: unknown }
  ): Promise<T> => {
    const res = await sendRaw(method, path, opts)
    return readInboxJSON<T>(res)
  }

  return {
    getSummary(queryOpts = {}, signal) {
      const query = new URLSearchParams()
      if (queryOpts.range) query.set("range", queryOpts.range)
      if (queryOpts.from) query.set("from", queryOpts.from)
      if (queryOpts.to) query.set("to", queryOpts.to)
      if (queryOpts.grain) query.set("grain", queryOpts.grain)
      if (queryOpts.country) query.set("country", queryOpts.country)
      if (queryOpts.source) query.set("source", queryOpts.source)
      if (queryOpts.campaign) query.set("campaign", queryOpts.campaign)
      if (queryOpts.productKey) query.set("product_key", queryOpts.productKey)
      if (queryOpts.signedIn !== undefined) query.set("signed_in", String(queryOpts.signedIn))
      if (queryOpts.minIntentEvents !== undefined) query.set("min_intent_events", String(queryOpts.minIntentEvents))
      if (queryOpts.limit !== undefined) query.set("limit", String(queryOpts.limit))
      return requestJSON<JourneySummaryResponse>("GET", "/summary", { signal, query })
    },

    async listFunnels(signal) {
      const data = await requestJSON<ListFunnelsWire>("GET", "/funnels", { signal })
      return data.funnels ?? []
    },

    getFunnel(slug, signal) {
      return requestJSON<FunnelDefinition>("GET", `/funnels/${encodeURIComponent(slug)}`, { signal })
    },

    saveFunnel(slug, input, signal) {
      return requestJSON<FunnelDefinition>("PUT", `/funnels/${encodeURIComponent(slug)}`, {
        signal,
        body: input,
      })
    },

    async deleteFunnel(slug, signal) {
      await sendRaw("DELETE", `/funnels/${encodeURIComponent(slug)}`, { signal })
    },

    evaluateSavedFunnel(slug, evalOpts = {}, signal) {
      const query = new URLSearchParams()
      if (evalOpts.range) query.set("range", evalOpts.range)
      if (evalOpts.from) query.set("from", evalOpts.from)
      if (evalOpts.to) query.set("to", evalOpts.to)
      if (evalOpts.grain) query.set("grain", evalOpts.grain)
      if (evalOpts.windowSeconds !== undefined) query.set("window_seconds", String(evalOpts.windowSeconds))
      if (evalOpts.country) query.set("country", evalOpts.country)
      if (evalOpts.source) query.set("source", evalOpts.source)
      if (evalOpts.campaign) query.set("campaign", evalOpts.campaign)
      if (evalOpts.productKey) query.set("product_key", evalOpts.productKey)
      if (evalOpts.signedIn !== undefined) query.set("signed_in", String(evalOpts.signedIn))
      return requestJSON<EvaluatedFunnel>("GET", `/funnels/${encodeURIComponent(slug)}/evaluate`, { signal, query })
    },

    evaluateFunnel(input, signal) {
      return requestJSON<EvaluatedFunnel>("POST", "/funnels/evaluate", { signal, body: input })
    },

    subscribe(listener) {
      listeners.add(listener)
      return () => {
        listeners.delete(listener)
      }
    },

    refresh,
  }
}
