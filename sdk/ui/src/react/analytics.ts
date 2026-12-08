import { useEffect, useMemo, useSyncExternalStore } from "react"
import type { EmailAnalyticsClient, EmailAnalyticsQueryOptions, EmailAnalyticsSummary } from "../analytics.js"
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
