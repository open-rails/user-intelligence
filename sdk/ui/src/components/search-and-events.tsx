import { useEffect, useMemo, useRef, useState } from "react"
import { rootProps, type InboxAppearance } from "../appearance.js"
import type {
  SearchAndEventsAnalyticsClient,
  SearchAndEventsRange,
} from "../analytics-client.js"
import type { InboxError } from "../client/errors.js"
import { useSearchAndEventsAnalytics } from "../react/analytics.js"
import { RefreshIcon, relativeTime } from "./shared.js"

export interface SearchAndEventsLabels {
  title: string
  subtitle: string
  refresh: string
  rangeLabel: string
  ranges: Record<SearchAndEventsRange, string>
  loading: string
  loadFailed: string
  unauthorized: string
  forbidden: string
  tryAgain: string
  searchSectionTitle: string
  kpiTotalSearches: string
  kpiZeroResultRate: string
  kpiClickThroughRate: string
  kpiAvgClickPosition: string
  kpiMRR: string
  zeroResultsSubtext: (count: number) => string
  clicksSubtext: (count: number) => string
  topQueriesTitle: string
  topQueriesEmpty: string
  noResultQueriesTitle: string
  noResultQueriesEmpty: string
  colQuery: string
  colSearches: string
  colZeroResults: string
  colClicks: string
  colCTR: string
  colLastSeen: string
  eventsSectionTitle: string
  kpiTotalEvents: string
  kpiUniqueSubjects: string
  kpiUniqueUsers: string
  kpiUniqueAnonymous: string
  subjectsSplitSubtext: (users: number, anonymous: number) => string
  dailyTitle: string
  dailyEmpty: string
  colDay: string
  colVolume: string
  colEvents: string
  colSubjects: string
  byKindTitle: string
  byKindEmpty: string
  colEventKind: string
  colShare: string
  bySurfaceTitle: string
  bySurfaceEmpty: string
  colSurface: string
  unknownSurface: string
}

const DEFAULT_LABELS: SearchAndEventsLabels = {
  title: "Search & Event Usage",
  subtitle: "Search query demand, zero-result gaps, click-through quality, and behavioral event volume.",
  refresh: "Refresh analytics",
  rangeLabel: "Time range",
  ranges: {
    "24h": "24h",
    "7d": "7d",
    "30d": "30d",
    "90d": "90d",
  },
  loading: "Loading search and event analytics…",
  loadFailed: "Search and event analytics could not be loaded.",
  unauthorized: "Sign in as an operator to view search and event analytics.",
  forbidden: "Operator permissions are required to view search and event analytics.",
  tryAgain: "Try again",
  searchSectionTitle: "Search Quality & Demand",
  kpiTotalSearches: "Total Searches",
  kpiZeroResultRate: "Zero-Result Rate",
  kpiClickThroughRate: "Click-Through Rate",
  kpiAvgClickPosition: "Avg Click Position",
  kpiMRR: "MRR",
  zeroResultsSubtext: (count) => `${count.toLocaleString()} zero-result`,
  clicksSubtext: (count) => `${count.toLocaleString()} attributed clicks`,
  topQueriesTitle: "Top Search Queries",
  topQueriesEmpty: "No search queries recorded in this time range.",
  noResultQueriesTitle: "Top Zero-Result Queries",
  noResultQueriesEmpty: "No zero-result search queries in this time range.",
  colQuery: "Query",
  colSearches: "Searches",
  colZeroResults: "Zero-Result",
  colClicks: "Clicks",
  colCTR: "CTR",
  colLastSeen: "Last Seen",
  eventsSectionTitle: "Behavioral Event Usage",
  kpiTotalEvents: "Total Events",
  kpiUniqueSubjects: "Unique Subjects",
  kpiUniqueUsers: "Signed-In Users",
  kpiUniqueAnonymous: "Anonymous Visitors",
  subjectsSplitSubtext: (users, anonymous) =>
    `${users.toLocaleString()} signed-in · ${anonymous.toLocaleString()} anonymous`,
  dailyTitle: "Daily Event Volume (UTC)",
  dailyEmpty: "No behavioral events recorded in this time range.",
  colDay: "Day",
  colVolume: "Volume",
  colEvents: "Events",
  colSubjects: "Subjects",
  byKindTitle: "Events by Kind",
  byKindEmpty: "No event kinds recorded in this time range.",
  colEventKind: "Event Kind",
  colShare: "Share",
  bySurfaceTitle: "Events by Surface",
  bySurfaceEmpty: "No event surfaces recorded in this time range.",
  colSurface: "Surface",
  unknownSurface: "Unspecified",
}

const DEFAULT_RANGES: readonly SearchAndEventsRange[] = ["24h", "7d", "30d", "90d"]

export interface SearchAndEventsDashboardProps {
  /** Operator analytics client created via createSearchAndEventsAnalyticsClient. */
  client: SearchAndEventsAnalyticsClient
  /** Initial lookback window; defaults to "30d". */
  initialRange?: SearchAndEventsRange
  /** Preset range buttons shown in the header; defaults to ["24h", "7d", "30d", "90d"]. */
  ranges?: readonly SearchAndEventsRange[]
  /** Max rows requested for top queries and zero-result queries (1-200). */
  searchLimit?: number
  /** Max rows requested for event kind and surface breakdowns (1-200). */
  eventsLimit?: number
  /** Optional formatter to turn event kind keys into display labels. */
  formatEventKind?: (kind: string) => string
  /** Called whenever a load fails. */
  onError?: (error: InboxError) => void
  appearance?: InboxAppearance
  labels?: Partial<SearchAndEventsLabels>
  className?: string
}

function formatPercent(rate: number): string {
  if (!Number.isFinite(rate) || rate <= 0) return "0.0%"
  return `${(rate * 100).toFixed(1)}%`
}

function formatDecimal(value: number, digits: number): string {
  if (!Number.isFinite(value) || value <= 0) return "—"
  return value.toFixed(digits)
}

function defaultFormatEventKind(kind: string): string {
  return kind
}

function formatErrorText(error: InboxError, labels: SearchAndEventsLabels): string {
  if (error.code === "unauthenticated") return labels.unauthorized
  if (error.code === "forbidden") return labels.forbidden
  return labels.loadFailed
}

/**
 * Operator-facing search analytics and behavioral event-usage dashboard.
 * Displays time-range controls, search quality KPIs (volume, zero-result rate,
 * CTR, avg click position, MRR), Top Search Queries and Top Zero-Result Queries
 * tables, and behavioral event totals, daily volume bars, event-kind breakdown,
 * and surface breakdown.
 */
export function SearchAndEventsDashboard({
  client,
  initialRange = "30d",
  ranges = DEFAULT_RANGES,
  searchLimit,
  eventsLimit,
  formatEventKind = defaultFormatEventKind,
  onError,
  appearance,
  labels: customLabels,
  className,
}: SearchAndEventsDashboardProps) {
  const labels = useMemo<SearchAndEventsLabels>(
    () => ({
      ...DEFAULT_LABELS,
      ...customLabels,
      ranges: { ...DEFAULT_LABELS.ranges, ...customLabels?.ranges },
    }),
    [customLabels]
  )
  const [range, setRange] = useState<SearchAndEventsRange>(initialRange)

  const { search, events, loading, error, reload } = useSearchAndEventsAnalytics(client, {
    range,
    searchLimit,
    eventsLimit,
  })

  const onErrorRef = useRef(onError)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])
  useEffect(() => {
    if (error) onErrorRef.current?.(error)
  }, [error])

  const root = rootProps(appearance, ["uii-analytics", className].filter(Boolean).join(" "))
  const maxDailyEvents = useMemo(() => {
    if (!events || events.daily.length === 0) return 0
    return events.daily.reduce((max, b) => (b.total_events > max ? b.total_events : max), 0)
  }, [events])

  const hasData = search !== null && events !== null

  return (
    <section {...root} data-uii="search-and-events-dashboard" aria-label={labels.title}>
      <div className="uii-header uii-analytics-header">
        <div>
          <h2 className="uii-title">{labels.title}</h2>
          <p className="uii-analytics-subtitle">{labels.subtitle}</p>
        </div>
        <div className="uii-analytics-controls">
          <div className="uii-filters" role="group" aria-label={labels.rangeLabel}>
            {ranges.map((r) => (
              <button
                key={r}
                type="button"
                className="uii-button"
                aria-pressed={range === r}
                onClick={() => setRange(r)}
              >
                {labels.ranges[r]}
              </button>
            ))}
          </div>
          <button
            type="button"
            className="uii-button uii-icon"
            aria-label={labels.refresh}
            disabled={loading}
            onClick={() => void reload()}
          >
            <RefreshIcon />
          </button>
        </div>
      </div>

      {error && !hasData ? (
        <div className="uii-failed">
          <p role="alert">{formatErrorText(error, labels)}</p>
          <button type="button" className="uii-button uii-outline" onClick={() => void reload()}>
            {labels.tryAgain}
          </button>
        </div>
      ) : loading && !hasData ? (
        <div className="uii-loading" role="status" aria-label={labels.loading}>
          <span className="uii-spinner" aria-hidden="true" />
        </div>
      ) : hasData ? (
        <>
          {error && (
            <p className="uii-error" role="alert">
              {formatErrorText(error, labels)}
            </p>
          )}

          <div className="uii-analytics-section">
            <h3 className="uii-analytics-section-title">{labels.searchSectionTitle}</h3>
            <div className="uii-analytics-kpis" data-uii="search-analytics-kpis">
              <div className="uii-analytics-card" data-kpi="total_searches">
                <div className="uii-analytics-kpi-label">{labels.kpiTotalSearches}</div>
                <div className="uii-analytics-kpi-value">{search.total_searches.toLocaleString()}</div>
              </div>

              <div
                className="uii-analytics-card"
                data-kpi="zero_result_rate"
                data-has-failures={search.zero_result_searches > 0 && search.zero_result_rate >= 0.25 ? "true" : undefined}
              >
                <div className="uii-analytics-kpi-label">{labels.kpiZeroResultRate}</div>
                <div className="uii-analytics-kpi-value">{formatPercent(search.zero_result_rate)}</div>
                <div className="uii-analytics-sub">{labels.zeroResultsSubtext(search.zero_result_searches)}</div>
              </div>

              <div className="uii-analytics-card" data-kpi="click_through_rate">
                <div className="uii-analytics-kpi-label">{labels.kpiClickThroughRate}</div>
                <div className="uii-analytics-kpi-value">{formatPercent(search.click_through_rate)}</div>
                <div className="uii-analytics-sub">{labels.clicksSubtext(search.attributed_clicks)}</div>
              </div>

              <div className="uii-analytics-card" data-kpi="average_click_position">
                <div className="uii-analytics-kpi-label">{labels.kpiAvgClickPosition}</div>
                <div className="uii-analytics-kpi-value">{formatDecimal(search.average_click_position, 2)}</div>
              </div>

              <div className="uii-analytics-card" data-kpi="mrr">
                <div className="uii-analytics-kpi-label">{labels.kpiMRR}</div>
                <div className="uii-analytics-kpi-value">{formatDecimal(search.mrr, 3)}</div>
              </div>
            </div>

            <div className="uii-analytics-grid-2">
              <div className="uii-analytics-section" data-uii="search-top-queries">
                <h4 className="uii-analytics-section-title">{labels.topQueriesTitle}</h4>
                {search.top_queries.length === 0 ? (
                  <p className="uii-empty">{labels.topQueriesEmpty}</p>
                ) : (
                  <div className="uii-analytics-table-wrap">
                    <table className="uii-analytics-table">
                      <thead>
                        <tr>
                          <th scope="col">{labels.colQuery}</th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colSearches}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colZeroResults}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colClicks}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colCTR}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colLastSeen}
                          </th>
                        </tr>
                      </thead>
                      <tbody>
                        {search.top_queries.map((q) => (
                          <tr key={q.query} data-uii="search-top-query-row" data-query={q.query}>
                            <td className="uii-analytics-query">{q.query}</td>
                            <td className="uii-analytics-num">{q.count.toLocaleString()}</td>
                            <td className="uii-analytics-num" data-has-failures={q.zero_result_count > 0 || undefined}>
                              {q.zero_result_count.toLocaleString()}
                            </td>
                            <td className="uii-analytics-num">{q.attributed_clicks.toLocaleString()}</td>
                            <td className="uii-analytics-num">{formatPercent(q.click_through_rate)}</td>
                            <td className="uii-analytics-num">
                              <time dateTime={q.last_seen_at}>{relativeTime(q.last_seen_at)}</time>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>

              <div className="uii-analytics-section" data-uii="search-no-result-queries">
                <h4 className="uii-analytics-section-title">{labels.noResultQueriesTitle}</h4>
                {search.top_no_result_queries.length === 0 ? (
                  <p className="uii-empty">{labels.noResultQueriesEmpty}</p>
                ) : (
                  <div className="uii-analytics-table-wrap">
                    <table className="uii-analytics-table">
                      <thead>
                        <tr>
                          <th scope="col">{labels.colQuery}</th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colSearches}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colLastSeen}
                          </th>
                        </tr>
                      </thead>
                      <tbody>
                        {search.top_no_result_queries.map((q) => (
                          <tr key={q.query} data-uii="search-no-result-row" data-query={q.query}>
                            <td className="uii-analytics-query">{q.query}</td>
                            <td className="uii-analytics-num" data-has-failures="true">
                              {q.count.toLocaleString()}
                            </td>
                            <td className="uii-analytics-num">
                              <time dateTime={q.last_seen_at}>{relativeTime(q.last_seen_at)}</time>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            </div>
          </div>

          <div className="uii-analytics-section">
            <h3 className="uii-analytics-section-title">{labels.eventsSectionTitle}</h3>
            <div className="uii-analytics-kpis" data-uii="event-usage-kpis">
              <div className="uii-analytics-card" data-kpi="total_events">
                <div className="uii-analytics-kpi-label">{labels.kpiTotalEvents}</div>
                <div className="uii-analytics-kpi-value">{events.total_events.toLocaleString()}</div>
              </div>

              <div className="uii-analytics-card" data-kpi="unique_subjects">
                <div className="uii-analytics-kpi-label">{labels.kpiUniqueSubjects}</div>
                <div className="uii-analytics-kpi-value">{events.unique_subjects.toLocaleString()}</div>
                <div className="uii-analytics-sub">
                  {labels.subjectsSplitSubtext(events.unique_users, events.unique_anonymous)}
                </div>
              </div>

              <div className="uii-analytics-card" data-kpi="unique_users">
                <div className="uii-analytics-kpi-label">{labels.kpiUniqueUsers}</div>
                <div className="uii-analytics-kpi-value">{events.unique_users.toLocaleString()}</div>
              </div>

              <div className="uii-analytics-card" data-kpi="unique_anonymous">
                <div className="uii-analytics-kpi-label">{labels.kpiUniqueAnonymous}</div>
                <div className="uii-analytics-kpi-value">{events.unique_anonymous.toLocaleString()}</div>
              </div>
            </div>

            <div className="uii-analytics-section" data-uii="event-usage-daily">
              <h4 className="uii-analytics-section-title">{labels.dailyTitle}</h4>
              {events.daily.length === 0 ? (
                <p className="uii-empty">{labels.dailyEmpty}</p>
              ) : (
                <div className="uii-analytics-table-wrap">
                  <table className="uii-analytics-table">
                    <thead>
                      <tr>
                        <th scope="col">{labels.colDay}</th>
                        <th scope="col">{labels.colVolume}</th>
                        <th scope="col" className="uii-analytics-num">
                          {labels.colEvents}
                        </th>
                        <th scope="col" className="uii-analytics-num">
                          {labels.colSubjects}
                        </th>
                        <th scope="col" className="uii-analytics-num">
                          {labels.colSearches}
                        </th>
                      </tr>
                    </thead>
                    <tbody>
                      {events.daily.map((bucket) => {
                        const pct = maxDailyEvents > 0 ? Math.max(2, Math.round((bucket.total_events / maxDailyEvents) * 100)) : 0
                        return (
                          <tr key={bucket.day} data-uii="event-usage-daily-row" data-day={bucket.day}>
                            <td className="uii-analytics-day">{bucket.day}</td>
                            <td className="uii-analytics-bar-cell">
                              <div className="uii-analytics-bar" aria-hidden="true">
                                <div className="uii-analytics-bar-fill" style={{ width: `${pct}%` }} />
                              </div>
                            </td>
                            <td className="uii-analytics-num">{bucket.total_events.toLocaleString()}</td>
                            <td className="uii-analytics-num">{bucket.unique_subjects.toLocaleString()}</td>
                            <td className="uii-analytics-num">{bucket.searches.toLocaleString()}</td>
                          </tr>
                        )
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </div>

            <div className="uii-analytics-grid-2">
              <div className="uii-analytics-section" data-uii="event-usage-by-kind">
                <h4 className="uii-analytics-section-title">{labels.byKindTitle}</h4>
                {events.by_kind.length === 0 ? (
                  <p className="uii-empty">{labels.byKindEmpty}</p>
                ) : (
                  <div className="uii-analytics-table-wrap">
                    <table className="uii-analytics-table">
                      <thead>
                        <tr>
                          <th scope="col">{labels.colEventKind}</th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colEvents}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colShare}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colSubjects}
                          </th>
                        </tr>
                      </thead>
                      <tbody>
                        {events.by_kind.map((row) => {
                          const share = events.total_events > 0 ? row.count / events.total_events : 0
                          return (
                            <tr
                              key={`${row.kind}:${row.action ?? ""}`}
                              data-uii="event-usage-kind-row"
                              data-kind={row.kind}
                            >
                              <td>
                                <div className="uii-analytics-cat">
                                  <span className="uii-analytics-cat-name">{formatEventKind(row.kind)}</span>
                                  {row.action && row.action !== row.kind && (
                                    <span className="uii-badge">{row.action}</span>
                                  )}
                                </div>
                              </td>
                              <td className="uii-analytics-num">{row.count.toLocaleString()}</td>
                              <td className="uii-analytics-num">{formatPercent(share)}</td>
                              <td className="uii-analytics-num">{row.unique_subjects.toLocaleString()}</td>
                            </tr>
                          )
                        })}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>

              <div className="uii-analytics-section" data-uii="event-usage-by-surface">
                <h4 className="uii-analytics-section-title">{labels.bySurfaceTitle}</h4>
                {events.by_surface.length === 0 ? (
                  <p className="uii-empty">{labels.bySurfaceEmpty}</p>
                ) : (
                  <div className="uii-analytics-table-wrap">
                    <table className="uii-analytics-table">
                      <thead>
                        <tr>
                          <th scope="col">{labels.colSurface}</th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colEvents}
                          </th>
                          <th scope="col" className="uii-analytics-num">
                            {labels.colShare}
                          </th>
                        </tr>
                      </thead>
                      <tbody>
                        {events.by_surface.map((row) => {
                          const share = events.total_events > 0 ? row.count / events.total_events : 0
                          return (
                            <tr
                              key={row.surface || "__empty__"}
                              data-uii="event-usage-surface-row"
                              data-surface={row.surface}
                            >
                              <td className="uii-analytics-cat-name">{row.surface || labels.unknownSurface}</td>
                              <td className="uii-analytics-num">{row.count.toLocaleString()}</td>
                              <td className="uii-analytics-num">{formatPercent(share)}</td>
                            </tr>
                          )
                        })}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            </div>
          </div>
        </>
      ) : null}
    </section>
  )
}
