import { useEffect, useMemo, useSyncExternalStore } from "react"
import type {
  EmailAnalyticsClient,
  EmailAnalyticsQueryOptions,
  EmailAnalyticsSummary,
  EventUsageSummary,
  SearchAnalyticsSummary,
  SearchAndEventsAnalyticsClient,
  SearchAndEventsRange,
} from "../analytics-client.js"
import { createResource } from "./resource.js"

/**
 * Loads the operator email delivery & recovery funnel summary for the given
 * query options and reloads when options change or client.refresh() is called.
 */
export function useEmailAnalytics(client: EmailAnalyticsClient, options: EmailAnalyticsQueryOptions = {}) {
  const { range, since, before, channel, category, attributionWindowDays, recentFailuresLimit } = options
  const conversionEventsKey = options.conversionEvents?.join(",") ?? ""

  const resource = useMemo(() => {
    const query: EmailAnalyticsQueryOptions = {
      range,
      since,
      before,
      channel,
      category,
      attributionWindowDays,
      recentFailuresLimit,
      conversionEvents: conversionEventsKey ? conversionEventsKey.split(",") : undefined,
    }
    return createResource<EmailAnalyticsSummary>((signal) => client.getSummary(query, signal))
  }, [client, range, since, before, channel, category, attributionWindowDays, recentFailuresLimit, conversionEventsKey])

  const snapshot = useSyncExternalStore(resource.subscribe, resource.getSnapshot, resource.getSnapshot)

  useEffect(() => {
    resource.ensure()
    return () => resource.stop()
  }, [resource])

  useEffect(() => client.subscribe(() => void resource.reload()), [client, resource])

  const settled = snapshot.data !== null || snapshot.error !== null
  return {
    summary: snapshot.data,
    loading: !settled || snapshot.loading,
    error: snapshot.error,
    reload: () => resource.reload(),
  }
}

export interface UseSearchAndEventsAnalyticsOptions {
  range?: SearchAndEventsRange
  since?: string
  until?: string
  searchLimit?: number
  eventsLimit?: number
}

export interface SearchAndEventsSnapshot {
  search: SearchAnalyticsSummary
  events: EventUsageSummary
}

/**
 * Loads search analytics and behavioral event-usage summaries in parallel for
 * the selected window and reloads when options change or client.refresh() runs.
 */
export function useSearchAndEventsAnalytics(
  client: SearchAndEventsAnalyticsClient,
  options: UseSearchAndEventsAnalyticsOptions = {}
) {
  const { range, since, until, searchLimit, eventsLimit } = options

  const resource = useMemo(() => {
    return createResource<SearchAndEventsSnapshot>(async (signal) => {
      const [search, events] = await Promise.all([
        client.getSearchSummary({ range, since, until, limit: searchLimit }, signal),
        client.getEventUsage({ range, since, until, limit: eventsLimit }, signal),
      ])
      return { search, events }
    })
  }, [client, range, since, until, searchLimit, eventsLimit])

  const snapshot = useSyncExternalStore(resource.subscribe, resource.getSnapshot, resource.getSnapshot)

  useEffect(() => {
    resource.ensure()
    return () => resource.stop()
  }, [resource])

  useEffect(() => client.subscribe(() => void resource.reload()), [client, resource])

  const settled = snapshot.data !== null || snapshot.error !== null
  return {
    search: snapshot.data?.search ?? null,
    events: snapshot.data?.events ?? null,
    loading: !settled || snapshot.loading,
    error: snapshot.error,
    reload: () => resource.reload(),
  }
}
