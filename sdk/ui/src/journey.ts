export type JourneyEventKind = "page_viewed" | "cta_clicked" | "auth_started" | "auth_completed"

export interface JourneyAttribution {
  source?: string
  medium?: string
  campaign?: string
  referrer?: string
  affiliate?: string
}

export interface JourneyStorage {
  getItem(key: string): string | null
  setItem(key: string, value: string): void
  removeItem(key: string): void
}

export interface JourneyTrackerOptions {
  /** Base URL where the journey HTTP handler is mounted, such as "/api/journey". */
  baseUrl: string
  /** Returns the signed-in user's bearer access token, or null/undefined when anonymous. */
  getAccessToken?: () => string | null | undefined | Promise<string | null | undefined>
  /** First-party storage for visitor_id; defaults to sessionStorage with in-memory fallback. */
  storage?: JourneyStorage
  /** Storage key for visitor_id; defaults to "openrails.journey.visitor_id". */
  storageKey?: string
  /** Custom fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof fetch
}

export interface TrackPageViewInput {
  path: string
  signedIn: boolean
  productKey?: string
  attribution?: JourneyAttribution
  properties?: Record<string, unknown>
}

export interface TrackCTAInput {
  cta: string
  signedIn: boolean
  productKey?: string
  priceId?: string
  path?: string
  attribution?: JourneyAttribution
  properties?: Record<string, unknown>
}

export interface TrackAuthStartedInput {
  trigger: string
  productKey?: string
  priceId?: string
  path?: string
  attribution?: JourneyAttribution
  properties?: Record<string, unknown>
}

export interface TrackAuthCompletedInput {
  method?: string
  productKey?: string
  priceId?: string
  path?: string
  attribution?: JourneyAttribution
  properties?: Record<string, unknown>
}

export interface JourneyTracker {
  /** Returns the current opaque first-party visitor_id, generating one if absent. */
  getVisitorId(): string
  /** Clears the current visitor_id (call on logout so the next session starts fresh). */
  resetVisitor(): void
  /** Records a passive page_viewed funnel event (fire-and-forget, never throws). */
  trackPageView(input: TrackPageViewInput): Promise<void>
  /** Records a cta_clicked funnel event (fire-and-forget, never throws). */
  trackCTA(input: TrackCTAInput): Promise<void>
  /** Records an auth_started funnel event (fire-and-forget, never throws). */
  trackAuthStarted(input: TrackAuthStartedInput): Promise<void>
  /** Records an auth_completed funnel event (fire-and-forget, never throws). */
  trackAuthCompleted(input: TrackAuthCompletedInput): Promise<void>
  /**
   * Sends an authenticated POST /identify with the current visitor_id to stitch
   * trailing anonymous events to the signed-in user. Never throws; resolves true on 2xx.
   */
  identify(): Promise<boolean>
}

const DEFAULT_STORAGE_KEY = "openrails.journey.visitor_id"

function defaultStorage(): JourneyStorage | undefined {
  try {
    return typeof globalThis.sessionStorage === "object" && globalThis.sessionStorage !== null
      ? globalThis.sessionStorage
      : undefined
  } catch {
    return undefined
  }
}

function generateVisitorId(): string {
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
  return `v-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`
}

function cleanAttribution(attr: JourneyAttribution | undefined): JourneyAttribution | undefined {
  if (!attr) return undefined
  const out: JourneyAttribution = {}
  if (attr.source) out.source = attr.source
  if (attr.medium) out.medium = attr.medium
  if (attr.campaign) out.campaign = attr.campaign
  if (attr.referrer) out.referrer = attr.referrer
  if (attr.affiliate) out.affiliate = attr.affiliate
  return Object.keys(out).length > 0 ? out : undefined
}

/**
 * Creates a lightweight, passive browser buying-funnel tracker.
 * All tracking calls use keepalive: true and swallow transport/storage errors
 * so telemetry never disrupts the host UI.
 */
export function createJourneyTracker(options: JourneyTrackerOptions): JourneyTracker {
  const base = options.baseUrl.replace(/\/+$/, "")
  const storageKey = options.storageKey ?? DEFAULT_STORAGE_KEY
  const storage = options.storage ?? defaultStorage()
  const fetchFn = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))

  let memoryVisitorId: string | null = null

  const getVisitorId = (): string => {
    if (storage) {
      try {
        const stored = storage.getItem(storageKey)
        if (stored && stored.trim() !== "") {
          memoryVisitorId = stored
          return stored
        }
      } catch {
        // Fall back to in-memory cache when storage is restricted.
      }
    }
    if (memoryVisitorId) return memoryVisitorId
    const created = generateVisitorId()
    memoryVisitorId = created
    if (storage) {
      try {
        storage.setItem(storageKey, created)
      } catch {
        // Keep in-memory visitor_id if persistence fails.
      }
    }
    return created
  }

  const resetVisitor = (): void => {
    memoryVisitorId = null
    if (storage) {
      try {
        storage.removeItem(storageKey)
      } catch {
        // Ignore restricted storage failures.
      }
    }
  }

  const buildHeaders = async (): Promise<Headers> => {
    const headers = new Headers({
      Accept: "application/json",
      "Content-Type": "application/json",
    })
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
    return headers
  }

  const post = async (endpoint: string, payload: Record<string, unknown>): Promise<boolean> => {
    try {
      const headers = await buildHeaders()
      const res = await fetchFn(`${base}${endpoint}`, {
        method: "POST",
        headers,
        body: JSON.stringify(payload),
        keepalive: true,
      })
      return res.ok
    } catch {
      return false
    }
  }

  const sendEvent = async (
    kind: JourneyEventKind,
    fields: {
      signedIn: boolean
      path?: string
      productKey?: string
      attribution?: JourneyAttribution
      properties?: Record<string, unknown>
    }
  ): Promise<void> => {
    const payload: Record<string, unknown> = {
      kind,
      visitor_id: getVisitorId(),
      signed_in: fields.signedIn,
    }
    if (fields.path) payload.path = fields.path
    if (fields.productKey) payload.product_key = fields.productKey
    const attr = cleanAttribution(fields.attribution)
    if (attr) payload.attribution = attr
    if (fields.properties && Object.keys(fields.properties).length > 0) {
      payload.properties = fields.properties
    }
    await post("/events", payload)
  }

  return {
    getVisitorId,
    resetVisitor,
    trackPageView({ path, signedIn, productKey, attribution, properties }) {
      return sendEvent("page_viewed", { signedIn, path, productKey, attribution, properties })
    },
    trackCTA({ cta, signedIn, productKey, priceId, path, attribution, properties }) {
      const merged: Record<string, unknown> = { ...properties, cta }
      if (priceId) merged.price_id = priceId
      return sendEvent("cta_clicked", { signedIn, path, productKey, attribution, properties: merged })
    },
    trackAuthStarted({ trigger, productKey, priceId, path, attribution, properties }) {
      const merged: Record<string, unknown> = { ...properties, trigger }
      if (priceId) merged.price_id = priceId
      return sendEvent("auth_started", { signedIn: false, path, productKey, attribution, properties: merged })
    },
    trackAuthCompleted({ method, productKey, priceId, path, attribution, properties }) {
      const merged: Record<string, unknown> = { ...properties }
      if (method) merged.method = method
      if (priceId) merged.price_id = priceId
      return sendEvent("auth_completed", { signedIn: true, path, productKey, attribution, properties: merged })
    },
    identify() {
      return post("/identify", { visitor_id: getVisitorId() })
    },
  }
}
