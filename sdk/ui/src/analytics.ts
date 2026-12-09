import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"
import { resolveClientHeaders, type BaseClientOptions } from "./client/headers.js"

/** Supported preset lookback ranges for the outreach analytics summary endpoint. */
export type EmailAnalyticsRange = "7d" | "30d" | "90d" | "all"

/** Channel filter for outreach analytics and delivery history. */
export type EmailAnalyticsChannel = "email" | "sms" | "discord_dm"

/** Delivery status values recorded on outreach delivery rows. */
export type DeliveryStatus =
  | "queued"
  | "sending"
  | "sent"
  | "failed"
  | "suppressed"
  | "suppressed_holdout"
  | "aborted"

/** Overall delivery, engagement, recovery funnel, revenue, and holdout lift totals for a scope. */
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
  attributed_revenue?: Record<string, number>
  holdout_users?: number
  holdout_converted?: number
  holdout_conversion_rate?: number
  holdout_revenue?: Record<string, number>
  incremental_conversion_lift?: number
  incremental_revenue_per_user?: Record<string, number>
}

/** Alias matching outbox.AnalyticsTotals. */
export type AnalyticsTotals = EmailAnalyticsTotals

/** Per-category and channel delivery, engagement, conversion, and lift breakdown. */
export interface EmailCategoryAnalytics extends EmailAnalyticsTotals {
  category: string
  channel: EmailAnalyticsChannel
}

/** Alias matching outbox.CategoryAnalytics. */
export type CategoryAnalytics = EmailCategoryAnalytics

/** Grouped delivery failure entry (sanitized, never includes sensitive content). */
export interface EmailFailureSummary {
  category: string
  channel: EmailAnalyticsChannel
  error: string
  count: number
  last_failed_at: string
}

/** Operator-facing outreach delivery, engagement, recovery funnel, and holdout summary (outbox.Analytics). */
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

/** Structured field attached to a non-sensitive outreach delivery record. */
export interface DeliveryField {
  key: string
  label: string
  value: string
  type?: string
}

/** CTA link attached to a non-sensitive outreach delivery record. */
export interface DeliveryLink {
  label: string
  url: string
}

/** One outreach delivery record returned by GET /deliveries (outbox.Record). */
export interface DeliveryRecord {
  id: string
  message_id?: string
  user_id?: string
  channel: EmailAnalyticsChannel
  category: string
  classification: string
  sensitive: boolean
  address?: string
  title?: string
  body?: string
  fields?: DeliveryField[]
  link?: DeliveryLink
  locale?: string
  status: DeliveryStatus
  attempts: number
  error?: string
  sent_at?: string | null
  opened_at?: string | null
  open_count: number
  clicked_at?: string | null
  click_count: number
  created_at: string
}

/** A newest-first cursor-paginated page of outreach deliveries (outbox.DeliveryPage). */
export interface DeliveryPage {
  items: DeliveryRecord[]
  next_cursor: string
  has_more: boolean
}

/** Query parameters accepted by GET /summary on outbox.AnalyticsHandler. */
export interface EmailAnalyticsQueryOptions {
  /** Preset lookback window; mutually exclusive with since. */
  range?: EmailAnalyticsRange
  /** ISO-8601 / RFC3339 inclusive start timestamp. */
  since?: string
  /** ISO-8601 / RFC3339 exclusive end timestamp. */
  before?: string
  /** Optional channel filter ("email", "sms", or "discord_dm"). */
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

/** Query parameters accepted by GET /deliveries on outbox.AnalyticsHandler. */
export interface DeliveryListOptions {
  userId?: string
  channel?: EmailAnalyticsChannel
  category?: string
  status?: DeliveryStatus
  /** ISO-8601 / RFC3339 inclusive start timestamp. */
  since?: string
  /** ISO-8601 / RFC3339 exclusive end timestamp. */
  before?: string
  /** 1-100; server defaults to 20. */
  limit?: number
  cursor?: string
}

export type EmailAnalyticsClientOptions = BaseClientOptions

export interface EmailAnalyticsClient {
  /** Fetches the operator delivery, open/click engagement, recovery funnel, and holdout lift summary. */
  getSummary(options?: EmailAnalyticsQueryOptions, signal?: AbortSignal): Promise<EmailAnalyticsSummary>
  /** Lists cursor-paginated outreach delivery records via GET /deliveries. */
  listDeliveries(options?: DeliveryListOptions, signal?: AbortSignal): Promise<DeliveryPage>
  /** Calls listener when refresh() is triggered. */
  subscribe(listener: () => void): () => void
  /** Tells every mounted dashboard/hook on this client to reload. */
  refresh(): void
}

/**
 * Creates a browser/Node client for the operator outreach analytics & delivery
 * history handler (GET /summary and GET /deliveries).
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
      const { headers } = await resolveClientHeaders(options, false)
      return headers
    } catch (error) {
      if (signal?.aborted) throw error
      throw toInboxError(error)
    }
  }

  const getJSON = async <T>(path: string, query: URLSearchParams, signal?: AbortSignal): Promise<T> => {
    const search = query.toString()
    const url = `${base}${path}${search ? `?${search}` : ""}`
    const headers = await buildHeaders(signal)
    let res: Response
    try {
      res = await send(url, { method: "GET", headers, signal })
    } catch (error) {
      if (signal?.aborted) throw error
      throw new InboxError(0, "network_error", error instanceof Error ? error.message : String(error))
    }
    if (!res.ok) throw await readInboxError(res)
    return readInboxJSON<T>(res)
  }

  return {
    getSummary(queryOpts = {}, signal) {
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
      return getJSON<EmailAnalyticsSummary>("/summary", query, signal)
    },
    listDeliveries(listOpts = {}, signal) {
      const query = new URLSearchParams()
      if (listOpts.userId) query.set("user_id", listOpts.userId)
      if (listOpts.channel) query.set("channel", listOpts.channel)
      if (listOpts.category) query.set("category", listOpts.category)
      if (listOpts.status) query.set("status", listOpts.status)
      if (listOpts.since) query.set("since", listOpts.since)
      if (listOpts.before) query.set("before", listOpts.before)
      if (listOpts.limit !== undefined) query.set("limit", String(listOpts.limit))
      if (listOpts.cursor) query.set("cursor", listOpts.cursor)
      return getJSON<DeliveryPage>("/deliveries", query, signal)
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
