import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"

/** Supported preset lookback ranges for the email analytics summary endpoint. */
export type EmailAnalyticsRange = "7d" | "30d" | "90d" | "all"

/** Channel filter for outbox analytics. */
export type EmailAnalyticsChannel = "email" | "sms"

/** Overall delivery, engagement, and recovery funnel totals for a scope. */
export interface EmailAnalyticsTotals {
  queued: number
  sending: number
  sent: number
  failed: number
  unique_users: number
  trackable_sent: number
  opened: number
  total_opens: number
  open_rate: number
  clicked: number
  total_clicks: number
  click_rate: number
  converted: number
  converted_after_click: number
  conversion_rate: number
}

/** Per-category and channel delivery, engagement, and conversion breakdown. */
export interface EmailCategoryAnalytics extends EmailAnalyticsTotals {
  category: string
  channel: EmailAnalyticsChannel
}

/** Grouped delivery failure entry (sanitized, never includes sensitive content). */
export interface EmailFailureSummary {
  category: string
  channel: EmailAnalyticsChannel
  error: string
  count: number
  last_failed_at: string
}

/** Operator-facing outbox email delivery and recovery funnel summary (outbox.Analytics). */
export interface EmailAnalyticsSummary {
  scope: string
  since?: string
  before?: string
  attribution_enabled: boolean
  attribution_window_seconds: number
  totals: EmailAnalyticsTotals
  categories: EmailCategoryAnalytics[]
  recent_failures: EmailFailureSummary[]
}

/** Query parameters accepted by GET /summary on outbox.AnalyticsHandler. */
export interface EmailAnalyticsQueryOptions {
  /** Preset lookback window; mutually exclusive with since. */
  range?: EmailAnalyticsRange
  /** ISO-8601 / RFC3339 inclusive start timestamp. */
  since?: string
  /** ISO-8601 / RFC3339 exclusive end timestamp. */
  before?: string
  /** Optional channel filter ("email" or "sms"). */
  channel?: EmailAnalyticsChannel
  /** Optional exact category filter. */
  category?: string
  /** Attribution window in days (1-90); server defaults to 14. */
  attributionWindowDays?: number
  /** Conversion event kinds or event_type tags to attribute. */
  conversionEvents?: readonly string[]
  /** Max recent failure groups (1-50); server defaults to 10. */
  recentFailuresLimit?: number
}

export interface EmailAnalyticsClientOptions {
  /** Where the host mounted outbox.AnalyticsHandler, such as "/api/admin/email-analytics". */
  baseUrl: string
  /** Returns the operator's bearer token when authenticating via Authorization header. */
  getAccessToken?: () => string | null | undefined | Promise<string | null | undefined>
  /** Extra headers for every request; a function is read per request. */
  headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>)
  /** Custom fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof fetch
}

export interface EmailAnalyticsClient {
  /** Fetches the operator delivery, open/click engagement, and recovery funnel summary. */
  getSummary(options?: EmailAnalyticsQueryOptions, signal?: AbortSignal): Promise<EmailAnalyticsSummary>
  /** Calls listener when refresh() is triggered. */
  subscribe(listener: () => void): () => void
  /** Tells every mounted dashboard/hook on this client to reload. */
  refresh(): void
}

/**
 * Creates a browser/Node client for the operator outbox email analytics handler.
 */
export function createEmailAnalyticsClient(options: EmailAnalyticsClientOptions): EmailAnalyticsClient {
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))
  const listeners = new Set<() => void>()

  const refresh = () => {
    for (const listener of listeners) listener()
  }

  const buildHeaders = async (signal?: AbortSignal): Promise<Headers> => {
    try {
      const extra = typeof options.headers === "function" ? await options.headers() : options.headers
      const headers = new Headers(extra)
      headers.set("Accept", "application/json")
      if (options.getAccessToken) {
        const token = await options.getAccessToken()
        if (token && token.trim() !== "") {
          headers.set("Authorization", `Bearer ${token.trim()}`)
        }
      }
      return headers
    } catch (error) {
      if (signal?.aborted) throw error
      throw toInboxError(error)
    }
  }

  return {
    async getSummary(queryOpts = {}, signal) {
      const query = new URLSearchParams()
      if (queryOpts.range) query.set("range", queryOpts.range)
      if (queryOpts.since) query.set("since", queryOpts.since)
      if (queryOpts.before) query.set("before", queryOpts.before)
      if (queryOpts.channel) query.set("channel", queryOpts.channel)
      if (queryOpts.category) query.set("category", queryOpts.category)
      if (queryOpts.attributionWindowDays !== undefined) {
        query.set("attribution_window_days", String(queryOpts.attributionWindowDays))
      }
      if (queryOpts.conversionEvents && queryOpts.conversionEvents.length > 0) {
        query.set("conversion_events", queryOpts.conversionEvents.join(","))
      }
      if (queryOpts.recentFailuresLimit !== undefined) {
        query.set("recent_failures_limit", String(queryOpts.recentFailuresLimit))
      }
      const search = query.toString()
      const url = `${base}/summary${search ? `?${search}` : ""}`
      const headers = await buildHeaders(signal)
      let res: Response
      try {
        res = await send(url, { method: "GET", headers, signal })
      } catch (error) {
        if (signal?.aborted) throw error
        throw new InboxError(0, "network_error", error instanceof Error ? error.message : String(error))
      }
      if (!res.ok) throw await readInboxError(res)
      return readInboxJSON<EmailAnalyticsSummary>(res)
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
