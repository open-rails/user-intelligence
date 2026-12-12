import { useEffect, useMemo, useRef, useState } from "react"
import { rootProps, type InboxAppearance } from "../appearance.js"
import type {
  EmailAnalyticsChannel,
  EmailAnalyticsClient,
  EmailAnalyticsRange,
  EmailCategoryAnalytics,
} from "../analytics-client.js"
import type { InboxError } from "../client/errors.js"
import { useEmailAnalytics } from "../react/analytics.js"
import { RefreshIcon, relativeTime } from "./shared.js"

export interface EmailAnalyticsLabels {
  title: string
  subtitle: string
  refresh: string
  rangeLabel: string
  ranges: Record<EmailAnalyticsRange, string>
  loading: string
  loadFailed: string
  unauthorized: string
  forbidden: string
  tryAgain: string
  empty: string
  kpiSent: string
  kpiUniqueUsers: string
  kpiOpenRate: string
  kpiClickRate: string
  kpiRecovered: string
  kpiFailed: string
  queuedSubtext: (queued: number) => string
  ofTrackable: (count: number, total: number, verb: string) => string
  afterClickSubtext: (count: number) => string
  attributionDisabled: string
  tableTitle: string
  colCategory: string
  colSent: string
  colFailed: string
  colUsers: string
  colOpened: string
  colClicked: string
  colRecovered: string
  failuresTitle: string
  failuresHealthy: string
  failureCount: (count: number) => string
  mppNote: string
}

const DEFAULT_LABELS: EmailAnalyticsLabels = {
  title: "Email Delivery & Recovery",
  subtitle: "Sent volume, engagement, and re-subscribe conversion attribution.",
  refresh: "Refresh analytics",
  rangeLabel: "Time range",
  ranges: {
    "7d": "7d",
    "30d": "30d",
    "90d": "90d",
    all: "All",
  },
  loading: "Loading email analytics…",
  loadFailed: "Email analytics could not be loaded.",
  unauthorized: "Sign in as an operator to view email analytics.",
  forbidden: "Operator permissions are required to view email analytics.",
  tryAgain: "Try again",
  empty: "No messages recorded in this time range.",
  kpiSent: "Total Sent",
  kpiUniqueUsers: "Unique Users Emailed",
  kpiOpenRate: "Open Rate",
  kpiClickRate: "Click Rate",
  kpiRecovered: "Recovered / Re-Subscribed",
  kpiFailed: "Failed",
  queuedSubtext: (queued) => `${queued.toLocaleString()} queued`,
  ofTrackable: (count, total, verb) => `${count.toLocaleString()} / ${total.toLocaleString()} ${verb}`,
  afterClickSubtext: (count) => `${count.toLocaleString()} after click`,
  attributionDisabled: "Attribution not configured",
  tableTitle: "Breakdown by Category",
  colCategory: "Category",
  colSent: "Sent",
  colFailed: "Failed",
  colUsers: "Users",
  colOpened: "Opened",
  colClicked: "Clicked",
  colRecovered: "Re-Subscribed",
  failuresTitle: "Recent Delivery Failures",
  failuresHealthy: "No delivery failures in this time range.",
  failureCount: (count) => (count === 1 ? "1 failure" : `${count.toLocaleString()} failures`),
  mppNote:
    "Note: Apple Mail Privacy Protection pre-fetches tracking pixels and can inflate open rates. Treat click-throughs and re-subscribe conversions as ground truth.",
}

const RANGES: readonly EmailAnalyticsRange[] = ["7d", "30d", "90d", "all"]

export interface EmailAnalyticsDashboardProps {
  /** Operator analytics client created via createEmailAnalyticsClient. */
  client: EmailAnalyticsClient
  /** Initial lookback window; defaults to "30d". */
  initialRange?: EmailAnalyticsRange
  /** Optional channel filter ("email" or "sms"). */
  channel?: EmailAnalyticsChannel
  /** Optional attribution window in days (1-90). */
  attributionWindowDays?: number
  /** Optional conversion event filter list. */
  conversionEvents?: readonly string[]
  /** Optional formatter to turn category keys like "openrails.payment_method_failed" into display labels. */
  formatCategory?: (category: string) => string
  /** Called whenever a load fails. */
  onError?: (error: InboxError) => void
  appearance?: InboxAppearance
  labels?: Partial<EmailAnalyticsLabels>
  className?: string
}

function formatPercent(rate: number): string {
  if (!Number.isFinite(rate) || rate <= 0) return "0.0%"
  return `${(rate * 100).toFixed(1)}%`
}

function defaultFormatCategory(category: string): string {
  return category
}

function formatErrorText(error: InboxError, labels: EmailAnalyticsLabels): string {
  if (error.code === "unauthenticated") return labels.unauthorized
  if (error.code === "forbidden") return labels.forbidden
  return labels.loadFailed
}

function CategoryRow({
  row,
  showChannel,
  attributionEnabled,
  formatCategory,
  labels,
}: {
  row: EmailCategoryAnalytics
  showChannel: boolean
  attributionEnabled: boolean
  formatCategory: (category: string) => string
  labels: EmailAnalyticsLabels
}) {
  return (
    <tr data-uii="email-analytics-row" data-category={row.category} data-channel={row.channel}>
      <td>
        <div className="uii-analytics-cat">
          <span className="uii-analytics-cat-name">{formatCategory(row.category)}</span>
          {showChannel && <span className="uii-badge">{row.channel}</span>}
        </div>
      </td>
      <td className="uii-analytics-num">
        <div>{row.sent.toLocaleString()}</div>
        {row.queued > 0 && <div className="uii-analytics-sub">{labels.queuedSubtext(row.queued)}</div>}
      </td>
      <td className="uii-analytics-num" data-has-failures={row.failed > 0 || undefined}>
        {row.failed.toLocaleString()}
      </td>
      <td className="uii-analytics-num">{row.unique_users.toLocaleString()}</td>
      <td className="uii-analytics-num">
        {row.trackable_sent > 0 ? (
          <>
            <div>{formatPercent(row.open_rate)}</div>
            <div className="uii-analytics-sub">{row.opened.toLocaleString()}</div>
          </>
        ) : (
          <span className="uii-analytics-sub">—</span>
        )}
      </td>
      <td className="uii-analytics-num">
        {row.trackable_sent > 0 ? (
          <>
            <div>{formatPercent(row.click_rate)}</div>
            <div className="uii-analytics-sub">{row.clicked.toLocaleString()}</div>
          </>
        ) : (
          <span className="uii-analytics-sub">—</span>
        )}
      </td>
      <td className="uii-analytics-num">
        {attributionEnabled ? (
          <>
            <div>{row.converted.toLocaleString()}</div>
            <div className="uii-analytics-sub">
              {formatPercent(row.conversion_rate)}
              {row.converted_after_click > 0 ? ` · ${labels.afterClickSubtext(row.converted_after_click)}` : ""}
            </div>
          </>
        ) : (
          <span className="uii-analytics-sub">—</span>
        )}
      </td>
    </tr>
  )
}

/**
 * Operator-facing email delivery, engagement, and recovery funnel dashboard.
 * Displays time-range selector, summary KPI cards, per-category Sent -> Opened
 * -> Clicked -> Re-Subscribed breakdown, recent delivery failures, and an
 * Apple Mail Privacy Protection note.
 */
export function EmailAnalyticsDashboard({
  client,
  initialRange = "30d",
  channel,
  attributionWindowDays,
  conversionEvents,
  formatCategory = defaultFormatCategory,
  onError,
  appearance,
  labels: customLabels,
  className,
}: EmailAnalyticsDashboardProps) {
  const labels = useMemo<EmailAnalyticsLabels>(
    () => ({
      ...DEFAULT_LABELS,
      ...customLabels,
      ranges: { ...DEFAULT_LABELS.ranges, ...customLabels?.ranges },
    }),
    [customLabels]
  )
  const [range, setRange] = useState<EmailAnalyticsRange>(initialRange)

  const { summary, loading, error, reload } = useEmailAnalytics(client, {
    range,
    channel,
    attributionWindowDays,
    conversionEvents,
  })

  const onErrorRef = useRef(onError)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])
  useEffect(() => {
    if (error) onErrorRef.current?.(error)
  }, [error])

  const root = rootProps(appearance, ["uii-analytics", className].filter(Boolean).join(" "))
  const showChannelBadge = useMemo(() => {
    if (!summary) return false
    const channels = new Set(summary.categories.map((c) => c.channel))
    return channels.size > 1
  }, [summary])

  return (
    <section {...root} data-uii="email-analytics-dashboard" aria-label={labels.title}>
      <div className="uii-header uii-analytics-header">
        <div>
          <h2 className="uii-title">{labels.title}</h2>
          <p className="uii-analytics-subtitle">{labels.subtitle}</p>
        </div>
        <div className="uii-analytics-controls">
          <div className="uii-filters" role="group" aria-label={labels.rangeLabel}>
            {RANGES.map((r) => (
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

      {error && !summary ? (
        <div className="uii-failed">
          <p role="alert">{formatErrorText(error, labels)}</p>
          <button type="button" className="uii-button uii-outline" onClick={() => void reload()}>
            {labels.tryAgain}
          </button>
        </div>
      ) : loading && !summary ? (
        <div className="uii-loading" role="status" aria-label={labels.loading}>
          <span className="uii-spinner" aria-hidden="true" />
        </div>
      ) : summary ? (
        <>
          {error && (
            <p className="uii-error" role="alert">
              {formatErrorText(error, labels)}
            </p>
          )}

          <div className="uii-analytics-kpis" data-uii="email-analytics-kpis">
            <div className="uii-analytics-card" data-kpi="sent">
              <div className="uii-analytics-kpi-label">{labels.kpiSent}</div>
              <div className="uii-analytics-kpi-value">{summary.totals.sent.toLocaleString()}</div>
              {summary.totals.queued > 0 && (
                <div className="uii-analytics-sub">{labels.queuedSubtext(summary.totals.queued)}</div>
              )}
            </div>

            <div className="uii-analytics-card" data-kpi="unique_users">
              <div className="uii-analytics-kpi-label">{labels.kpiUniqueUsers}</div>
              <div className="uii-analytics-kpi-value">{summary.totals.unique_users.toLocaleString()}</div>
            </div>

            <div className="uii-analytics-card" data-kpi="open_rate">
              <div className="uii-analytics-kpi-label">{labels.kpiOpenRate}</div>
              <div className="uii-analytics-kpi-value">{formatPercent(summary.totals.open_rate)}</div>
              <div className="uii-analytics-sub">
                {labels.ofTrackable(summary.totals.opened, summary.totals.trackable_sent, "opened")}
              </div>
            </div>

            <div className="uii-analytics-card" data-kpi="click_rate">
              <div className="uii-analytics-kpi-label">{labels.kpiClickRate}</div>
              <div className="uii-analytics-kpi-value">{formatPercent(summary.totals.click_rate)}</div>
              <div className="uii-analytics-sub">
                {labels.ofTrackable(summary.totals.clicked, summary.totals.trackable_sent, "clicked")}
              </div>
            </div>

            <div className="uii-analytics-card" data-kpi="recovered">
              <div className="uii-analytics-kpi-label">{labels.kpiRecovered}</div>
              {summary.attribution_enabled ? (
                <>
                  <div className="uii-analytics-kpi-value">
                    {summary.totals.converted.toLocaleString()}{" "}
                    <span className="uii-analytics-kpi-rate">({formatPercent(summary.totals.conversion_rate)})</span>
                  </div>
                  <div className="uii-analytics-sub">{labels.afterClickSubtext(summary.totals.converted_after_click)}</div>
                </>
              ) : (
                <div className="uii-analytics-sub">{labels.attributionDisabled}</div>
              )}
            </div>

            <div
              className="uii-analytics-card"
              data-kpi="failed"
              data-has-failures={summary.totals.failed > 0 || undefined}
            >
              <div className="uii-analytics-kpi-label">{labels.kpiFailed}</div>
              <div className="uii-analytics-kpi-value">{summary.totals.failed.toLocaleString()}</div>
            </div>
          </div>

          <div className="uii-analytics-section">
            <h3 className="uii-analytics-section-title">{labels.tableTitle}</h3>
            {summary.categories.length === 0 ? (
              <p className="uii-empty">{labels.empty}</p>
            ) : (
              <div className="uii-analytics-table-wrap">
                <table className="uii-analytics-table">
                  <thead>
                    <tr>
                      <th scope="col">{labels.colCategory}</th>
                      <th scope="col" className="uii-analytics-num">
                        {labels.colSent}
                      </th>
                      <th scope="col" className="uii-analytics-num">
                        {labels.colFailed}
                      </th>
                      <th scope="col" className="uii-analytics-num">
                        {labels.colUsers}
                      </th>
                      <th scope="col" className="uii-analytics-num">
                        {labels.colOpened}
                      </th>
                      <th scope="col" className="uii-analytics-num">
                        {labels.colClicked}
                      </th>
                      <th scope="col" className="uii-analytics-num">
                        {labels.colRecovered}
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {summary.categories.map((row) => (
                      <CategoryRow
                        key={`${row.category}:${row.channel}`}
                        row={row}
                        showChannel={showChannelBadge}
                        attributionEnabled={summary.attribution_enabled}
                        formatCategory={formatCategory}
                        labels={labels}
                      />
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>

          <div className="uii-analytics-section" data-uii="email-analytics-failures">
            <h3 className="uii-analytics-section-title">{labels.failuresTitle}</h3>
            {summary.recent_failures.length === 0 ? (
              <p className="uii-analytics-sub">{labels.failuresHealthy}</p>
            ) : (
              <ul className="uii-list">
                {summary.recent_failures.map((f) => (
                  <li key={`${f.category}:${f.channel}:${f.error}`} className="uii-item uii-analytics-failure-item">
                    <div className="uii-meta">
                      <span className="uii-analytics-cat-name">{formatCategory(f.category)}</span>
                      <span className="uii-badge">{f.channel}</span>
                      <span className="uii-analytics-failure-count">{labels.failureCount(f.count)}</span>
                      <time dateTime={f.last_failed_at}>{relativeTime(f.last_failed_at)}</time>
                    </div>
                    <p className="uii-analytics-failure-error">{f.error}</p>
                  </li>
                ))}
              </ul>
            )}
          </div>

          <p className="uii-analytics-note" data-uii="email-analytics-mpp-note">
            {labels.mppNote}
          </p>
        </>
      ) : null}
    </section>
  )
}
