import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"
import { resolveClientHeaders, type BaseClientOptions } from "./client/headers.js"

/** External subject an event refers to, such as a ContentKit post or item. */
export interface EventSubject {
  system: string
  type: string
  id: string
}

/** Optional campaign/referrer attribution shorthand flattened onto event wire fields. */
export interface EventAttribution {
  source?: string
  medium?: string
  campaign?: string
  referrer?: string
  affiliate?: string
}

/** Minimal first-party storage interface for persisting anonymous_id. */
export interface EventStorage {
  getItem(key: string): string | null
  setItem(key: string, value: string): void
  removeItem(key: string): void
}

/** Configuration for createEventTracker. */
export interface EventTrackerOptions extends BaseClientOptions {
  /** First-party storage for anonymous_id; defaults to localStorage with sessionStorage and in-memory fallback. */
  storage?: EventStorage
  /** Storage key for anonymous_id; defaults to "openrails.ui.anonymous_id". */
  storageKey?: string
}

/** One event submitted to POST {baseUrl}/events. */
export interface EventInput {
  event: string
  anonymous_id?: string
  item_id?: string
  subject?: EventSubject
  surface?: string
  value?: number
  value_currency?: string
  idempotency_key?: string
  request_id?: string
  position?: number
  result_count?: number
  path?: string
  product_key?: string
  utm_source?: string
  utm_medium?: string
  utm_campaign?: string
  referrer?: string
  affiliate?: string
  device_class?: string
  properties?: Record<string, unknown>
  occurred_at?: string
}

/** One rejected item reported by a partial-failure batch response. */
export interface BatchRejection {
  index: number
  code: string
  message: string
}

/** Stored event summary returned by POST {baseUrl}/events. */
export interface RecordedEvent {
  id: string
  scope?: string
  event?: string
  user_id?: string
  item_id?: string
  subject?: EventSubject
  surface?: string
  value?: number
  value_currency?: string
  idempotency_key?: string
  request_id?: string
  position?: number
  result_count?: number
  signed_in?: boolean
  path?: string
  product_key?: string
  properties?: Record<string, unknown>
  occurred_at?: string
  [key: string]: unknown
}

/** Server acknowledgement for single or batch POST {baseUrl}/events requests. */
export interface EventBatchResult {
  accepted: number
  rejected: BatchRejection[]
  events: RecordedEvent[]
  id?: string
  occurred_at?: string
}

/** Server acknowledgement for POST {baseUrl}/identify. */
export interface IdentifyResult {
  backfilled: number
}

interface FunnelAttributionFields {
  attribution?: EventAttribution
  utm_source?: string
  utm_medium?: string
  utm_campaign?: string
  referrer?: string
  affiliate?: string
}

export interface TrackPageViewInput extends FunnelAttributionFields {
  path: string
  productKey?: string
  surface?: string
  properties?: Record<string, unknown>
}

export interface TrackCTAInput extends FunnelAttributionFields {
  cta: string
  productKey?: string
  priceId?: string
  path?: string
  surface?: string
  properties?: Record<string, unknown>
}

export interface TrackAuthStartedInput extends FunnelAttributionFields {
  trigger: string
  productKey?: string
  priceId?: string
  path?: string
  surface?: string
  properties?: Record<string, unknown>
}

export interface TrackAuthCompletedInput extends FunnelAttributionFields {
  method?: string
  productKey?: string
  priceId?: string
  path?: string
  surface?: string
  properties?: Record<string, unknown>
}

export interface TrackCheckoutStartedInput extends FunnelAttributionFields {
  productKey?: string
  priceId?: string
  value?: number
  valueCurrency?: string
  itemId?: string
  path?: string
  surface?: string
  properties?: Record<string, unknown>
}

export interface EventTracker {
  /** Returns the current opaque first-party anonymous_id, generating one if absent. */
  getAnonymousId(): string
  /** Clears the current anonymous_id (call on logout) and returns a newly generated one. */
  resetAnonymousId(): string
  /** Records a single event via POST {baseUrl}/events with anonymous_id attached automatically. */
  track(input: EventInput, signal?: AbortSignal): Promise<EventBatchResult | void>
  /** Records a batch of events via POST {baseUrl}/events and returns {accepted, rejected, events}. */
  trackBatch(inputs: readonly EventInput[], signal?: AbortSignal): Promise<EventBatchResult>
  /** Fire-and-forget page_viewed funnel helper (keepalive: true, never throws). */
  trackPageView(input: TrackPageViewInput): Promise<void>
  /** Fire-and-forget cta_clicked funnel helper (keepalive: true, never throws). */
  trackCTA(input: TrackCTAInput): Promise<void>
  /** Fire-and-forget auth_started funnel helper (keepalive: true, never throws). */
  trackAuthStarted(input: TrackAuthStartedInput): Promise<void>
  /** Fire-and-forget auth_completed funnel helper (keepalive: true, never throws). */
  trackAuthCompleted(input: TrackAuthCompletedInput): Promise<void>
  /** Fire-and-forget checkout_started funnel helper (keepalive: true, never throws). */
  trackCheckoutStarted(input: TrackCheckoutStartedInput): Promise<void>
  /** Stitches the current anonymous_id to the signed-in user via POST {baseUrl}/identify. */
  identify(signal?: AbortSignal): Promise<IdentifyResult | void>
}

export const DEFAULT_ANONYMOUS_ID_STORAGE_KEY = "openrails.ui.anonymous_id"
const LEGACY_VISITOR_ID_STORAGE_KEY = "openrails.journey.visitor_id"

function tryStorage(getStore: () => EventStorage | undefined): EventStorage | undefined {
  try {
    const store = getStore()
    if (
      typeof store !== "object" ||
      store === null ||
      typeof store.getItem !== "function" ||
      typeof store.setItem !== "function" ||
      typeof store.removeItem !== "function"
    ) {
      return undefined
    }
    const probeKey = "__openrails_ui_storage_probe__"
    store.setItem(probeKey, "1")
    store.removeItem(probeKey)
    return store
  } catch {
    return undefined
  }
}

function defaultStorage(): EventStorage | undefined {
  return tryStorage(() => globalThis.localStorage) ?? tryStorage(() => globalThis.sessionStorage)
}

function generateAnonymousId(): string {
  const c = globalThis.crypto
  if (c && typeof c.randomUUID === "function") {
    return c.randomUUID()
  }
  if (c && typeof c.getRandomValues === "function") {
    const bytes = new Uint8Array(16)
    c.getRandomValues(bytes)
    bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x40
    bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80
    const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("")
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
  }
  return `a-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`
}

function applyAttribution(target: EventInput, input: FunnelAttributionFields): void {
  const utmSource = input.utm_source ?? input.attribution?.source
  const utmMedium = input.utm_medium ?? input.attribution?.medium
  const utmCampaign = input.utm_campaign ?? input.attribution?.campaign
  const referrer = input.referrer ?? input.attribution?.referrer
  const affiliate = input.affiliate ?? input.attribution?.affiliate
  if (utmSource) target.utm_source = utmSource
  if (utmMedium) target.utm_medium = utmMedium
  if (utmCampaign) target.utm_campaign = utmCampaign
  if (referrer) target.referrer = referrer
  if (affiliate) target.affiliate = affiliate
}

function buildEventPayload(input: EventInput, anonymousId: string): Record<string, unknown> {
  const payload: Record<string, unknown> = {
    event: input.event,
    anonymous_id: input.anonymous_id?.trim() || anonymousId,
  }
  if (input.item_id !== undefined) payload.item_id = input.item_id
  if (input.subject !== undefined) payload.subject = input.subject
  if (input.surface !== undefined) payload.surface = input.surface
  if (input.value !== undefined) payload.value = input.value
  if (input.value_currency !== undefined) payload.value_currency = input.value_currency
  if (input.idempotency_key !== undefined) payload.idempotency_key = input.idempotency_key
  if (input.request_id !== undefined) payload.request_id = input.request_id
  if (input.position !== undefined) payload.position = input.position
  if (input.result_count !== undefined) payload.result_count = input.result_count
  if (input.path !== undefined) payload.path = input.path
  if (input.product_key !== undefined) payload.product_key = input.product_key
  if (input.utm_source !== undefined) payload.utm_source = input.utm_source
  if (input.utm_medium !== undefined) payload.utm_medium = input.utm_medium
  if (input.utm_campaign !== undefined) payload.utm_campaign = input.utm_campaign
  if (input.referrer !== undefined) payload.referrer = input.referrer
  if (input.affiliate !== undefined) payload.affiliate = input.affiliate
  if (input.device_class !== undefined) payload.device_class = input.device_class
  if (input.properties !== undefined && Object.keys(input.properties).length > 0) {
    payload.properties = input.properties
  }
  if (input.occurred_at !== undefined) payload.occurred_at = input.occurred_at
  return payload
}

function normalizeBatchResult(raw: Partial<EventBatchResult>): EventBatchResult {
  const events = Array.isArray(raw.events) ? raw.events : []
  const rejected = Array.isArray(raw.rejected) ? raw.rejected : []
  const accepted = typeof raw.accepted === "number" ? raw.accepted : raw.id ? 1 : events.length
  const result: EventBatchResult = { accepted, rejected, events }
  if (raw.id !== undefined) result.id = raw.id
  if (raw.occurred_at !== undefined) result.occurred_at = raw.occurred_at
  return result
}

/**
 * Creates a unified browser/Node event tracker for User Intelligence
 * (POST {baseUrl}/events and POST {baseUrl}/identify).
 *
 * Manages an opaque first-party anonymous_id in localStorage (falling back to
 * sessionStorage and in-memory storage when restricted, with one-time read
 * fallback from legacy "openrails.journey.visitor_id"), provides typed
 * single/batch event ingestion with partial-failure reporting, and exposes
 * keepalive fire-and-forget funnel helpers that never disrupt the host UI.
 */
export function createEventTracker(options: EventTrackerOptions): EventTracker {
  const base = options.baseUrl.replace(/\/+$/, "")
  const storageKey = options.storageKey ?? DEFAULT_ANONYMOUS_ID_STORAGE_KEY
  const storage = options.storage ?? defaultStorage()
  const fetchFn = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))

  let memoryAnonymousId: string | null = null

  const getAnonymousId = (): string => {
    if (storage) {
      try {
        const stored = storage.getItem(storageKey)
        if (stored && stored.trim() !== "") {
          memoryAnonymousId = stored
          return stored
        }
        if (storageKey === DEFAULT_ANONYMOUS_ID_STORAGE_KEY) {
          const legacy = storage.getItem(LEGACY_VISITOR_ID_STORAGE_KEY)
          if (legacy && legacy.trim() !== "") {
            memoryAnonymousId = legacy
            try {
              storage.setItem(storageKey, legacy)
              storage.removeItem(LEGACY_VISITOR_ID_STORAGE_KEY)
            } catch {
              // Keep migrated anonymous_id in memory if storage write fails.
            }
            return legacy
          }
        }
      } catch {
        // Fall back to in-memory cache when storage is restricted.
      }
    }
    if (memoryAnonymousId) return memoryAnonymousId
    const created = generateAnonymousId()
    memoryAnonymousId = created
    if (storage) {
      try {
        storage.setItem(storageKey, created)
      } catch {
        // Keep in-memory anonymous_id if persistence fails.
      }
    }
    return created
  }

  const resetAnonymousId = (): string => {
    memoryAnonymousId = null
    if (storage) {
      try {
        storage.removeItem(storageKey)
        if (storageKey === DEFAULT_ANONYMOUS_ID_STORAGE_KEY) {
          storage.removeItem(LEGACY_VISITOR_ID_STORAGE_KEY)
        }
      } catch {
        // Ignore restricted storage failures.
      }
    }
    return getAnonymousId()
  }

  const post = async (
    endpoint: string,
    payload: unknown,
    opts: { signal?: AbortSignal; keepalive?: boolean } = {}
  ): Promise<Response> => {
    let headers: Headers
    try {
      ;({ headers } = await resolveClientHeaders(options, true))
    } catch (error) {
      if (opts.signal?.aborted) throw error
      throw toInboxError(error)
    }
    let res: Response
    try {
      res = await fetchFn(`${base}${endpoint}`, {
        method: "POST",
        headers,
        signal: opts.signal,
        body: JSON.stringify(payload),
        ...(opts.keepalive ? { keepalive: true } : {}),
      })
    } catch (error) {
      if (opts.signal?.aborted) throw error
      throw new InboxError(0, "network_error", error instanceof Error ? error.message : String(error))
    }
    if (!res.ok) throw await readInboxError(res)
    return res
  }

  const buildSafeHeaders = async (): Promise<Headers> => {
    let headers = new Headers()
    if (options.headers) {
      try {
        const extra = typeof options.headers === "function" ? await options.headers() : options.headers
        headers = new Headers(extra)
      } catch {
        // Never throw from custom header retrieval during passive tracking.
      }
    }
    headers.set("Accept", "application/json")
    headers.set("Content-Type", "application/json")
    if (options.getAccessToken) {
      try {
        const token = await options.getAccessToken()
        if (token && token.trim() !== "") {
          headers.set("Authorization", `Bearer ${token.trim()}`)
        }
      } catch {
        // Never throw from token retrieval during passive tracking.
      }
    }
    if (!headers.has("Authorization") && options.apiKey && options.apiKey.trim() !== "") {
      headers.set("Authorization", `Bearer ${options.apiKey.trim()}`)
    }
    return headers
  }

  const sendFireAndForget = async (input: EventInput): Promise<void> => {
    try {
      const headers = await buildSafeHeaders()
      const payload = buildEventPayload(input, getAnonymousId())
      await fetchFn(`${base}/events`, {
        method: "POST",
        headers,
        body: JSON.stringify(payload),
        keepalive: true,
      })
    } catch {
      // Passive funnel telemetry never throws or disrupts the host UI.
    }
  }

  return {
    getAnonymousId,
    resetAnonymousId,

    async track(input, signal) {
      const payload = buildEventPayload(input, getAnonymousId())
      const res = await post("/events", payload, { signal })
      if (res.status === 204) return undefined
      const raw = await readInboxJSON<Partial<EventBatchResult>>(res)
      return normalizeBatchResult(raw)
    },

    async trackBatch(inputs, signal) {
      const anonymousId = getAnonymousId()
      const events = inputs.map((item) => buildEventPayload(item, anonymousId))
      const res = await post("/events", { events }, { signal })
      if (res.status === 204) {
        return { accepted: inputs.length, rejected: [], events: [] }
      }
      const raw = await readInboxJSON<Partial<EventBatchResult>>(res)
      return normalizeBatchResult(raw)
    },

    trackPageView({ path, productKey, surface, properties, ...attr }) {
      const event: EventInput = { event: "page_viewed", path }
      if (productKey) event.product_key = productKey
      if (surface) event.surface = surface
      applyAttribution(event, attr)
      if (properties && Object.keys(properties).length > 0) event.properties = properties
      return sendFireAndForget(event)
    },

    trackCTA({ cta, productKey, priceId, path, surface, properties, ...attr }) {
      const merged: Record<string, unknown> = { ...properties, cta }
      if (priceId) merged.price_id = priceId
      const event: EventInput = { event: "cta_clicked", properties: merged }
      if (path) event.path = path
      if (productKey) event.product_key = productKey
      if (surface) event.surface = surface
      applyAttribution(event, attr)
      return sendFireAndForget(event)
    },

    trackAuthStarted({ trigger, productKey, priceId, path, surface, properties, ...attr }) {
      const merged: Record<string, unknown> = { ...properties, trigger }
      if (priceId) merged.price_id = priceId
      const event: EventInput = { event: "auth_started", properties: merged }
      if (path) event.path = path
      if (productKey) event.product_key = productKey
      if (surface) event.surface = surface
      applyAttribution(event, attr)
      return sendFireAndForget(event)
    },

    trackAuthCompleted({ method, productKey, priceId, path, surface, properties, ...attr }) {
      const merged: Record<string, unknown> = { ...properties }
      if (method) merged.method = method
      if (priceId) merged.price_id = priceId
      const event: EventInput = { event: "auth_completed" }
      if (Object.keys(merged).length > 0) event.properties = merged
      if (path) event.path = path
      if (productKey) event.product_key = productKey
      if (surface) event.surface = surface
      applyAttribution(event, attr)
      return sendFireAndForget(event)
    },

    trackCheckoutStarted({ productKey, priceId, value, valueCurrency, itemId, path, surface, properties, ...attr }) {
      const merged: Record<string, unknown> = { ...properties }
      if (priceId) merged.price_id = priceId
      const event: EventInput = { event: "checkout_started" }
      if (Object.keys(merged).length > 0) event.properties = merged
      if (productKey) event.product_key = productKey
      if (value !== undefined) event.value = value
      if (valueCurrency) event.value_currency = valueCurrency
      if (itemId) event.item_id = itemId
      if (path) event.path = path
      if (surface) event.surface = surface
      applyAttribution(event, attr)
      return sendFireAndForget(event)
    },

    async identify(signal) {
      const res = await post("/identify", { anonymous_id: getAnonymousId() }, { signal, keepalive: true })
      if (res.status === 204) return undefined
      const raw = await readInboxJSON<Partial<IdentifyResult>>(res)
      return { backfilled: typeof raw.backfilled === "number" ? raw.backfilled : 0 }
    },
  }
}
