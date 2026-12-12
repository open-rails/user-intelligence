import { useCallback, useEffect, useId, useMemo, useRef, useState, type FormEvent, type ReactNode } from "react"
import { rootProps, type InboxAppearance } from "../appearance.js"
import { toInboxError, type InboxError } from "../client/errors.js"
import type {
  EvaluatedFunnel,
  FunnelDefinition,
  FunnelStepDef,
  FunnelsAdminClient,
  HighIntentNonBuyer,
  JourneyEventKind,
  JourneyRange,
  JourneySummaryResponse,
} from "../funnels-client.js"
import { useTask } from "../react/task.js"
import { RefreshIcon } from "./shared.js"

export interface FunnelsAdminLabels {
  title: string
  subtitle: string
  refresh: string
  rangeLabel: string
  ranges: Record<JourneyRange, string>
  tabOverview: string
  tabCustom: (count: number) => string
  loading: string
  loadFailed: string
  unauthorized: string
  forbidden: string
  tryAgain: string
  canonicalTitle: (range: JourneyRange) => string
  canonicalDescription: string
  actorsCount: (count: number) => string
  stepConversion: (pct: string) => string
  overallConversion: (pct: string) => string
  dropoffsTitle: string
  dropoffsDescription: string
  dropoffsEmpty: string
  colReason: string
  colActors: string
  colShare: string
  nonBuyersTitle: string
  nonBuyersDescription: string
  nonBuyersEmpty: string
  colUser: string
  colDropoff: string
  colIntent: string
  colLastSeen: string
  customIntro: string
  newFunnel: string
  editFunnelTitle: (slug: string) => string
  newFunnelTitle: string
  editorDescription: string
  slugLabel: string
  slugPlaceholder: string
  nameLabel: string
  namePlaceholder: string
  windowLabel: string
  descriptionLabel: string
  descriptionPlaceholder: string
  stepsLabel: (count: number) => string
  addStep: string
  removeStep: string
  stepNamePlaceholder: string
  stepPathPlaceholder: string
  stepCtaPlaceholder: string
  stepProductPlaceholder: string
  saveFunnel: string
  savingFunnel: string
  cancel: string
  savedFunnelsTitle: string
  savedFunnelsEmpty: string
  stepsCount: (count: number) => string
  edit: string
  delete: string
  evaluationFallbackTitle: string
  evaluationDescription: (range: JourneyRange) => string
  evaluationSelectPrompt: string
  colIndex: string
  colStep: string
  colEvent: string
  colFromPrev: string
  colOverall: string
  colDropoffMetric: string
  errSlugRequired: string
  errNameRequired: string
  errMinSteps: string
  errStepNameRequired: (index: number) => string
  saveFailed: string
  deleteFailed: string
  evaluateFailed: string
}

const DEFAULT_LABELS: FunnelsAdminLabels = {
  title: "Funnel Monitoring",
  subtitle: "Monitor the canonical conversion funnel, passive drop-off breakdown, and configurable click-funnels.",
  refresh: "Refresh funnels",
  rangeLabel: "Time range",
  ranges: {
    "24h": "24h",
    "7d": "7d",
    "30d": "30d",
    "90d": "90d",
  },
  tabOverview: "Subscribe Funnel & Drop-offs",
  tabCustom: (count) => `Custom Click-Funnels (${count})`,
  loading: "Loading funnel analytics…",
  loadFailed: "Failed to load funnel summary.",
  unauthorized: "Sign in as an operator to view funnel analytics.",
  forbidden: "Operator permissions are required to view funnel analytics.",
  tryAgain: "Try again",
  canonicalTitle: (range) => `Canonical Buying Funnel (${range})`,
  canonicalDescription: "Unique actors progressing from landing through checkout and settled payment.",
  actorsCount: (count) => `${count.toLocaleString()} actors`,
  stepConversion: (pct) => `Step: ${pct}`,
  overallConversion: (pct) => `Overall: ${pct}`,
  dropoffsTitle: "Passive Drop-off Breakdown",
  dropoffsDescription: "Objective classification of non-paying actors in the selected window.",
  dropoffsEmpty: "No drop-offs recorded in this window.",
  colReason: "Reason",
  colActors: "Actors",
  colShare: "Share",
  nonBuyersTitle: "High-Intent Non-Buyers",
  nonBuyersDescription: "Signed-in members with buying intent who have not completed payment.",
  nonBuyersEmpty: "No high-intent non-buyers in this window.",
  colUser: "User",
  colDropoff: "Drop-off",
  colIntent: "Intent",
  colLastSeen: "Last Seen",
  customIntro: "Define ordered click-funnels matching paths, CTAs, product keys, and billing events.",
  newFunnel: "New Funnel",
  editFunnelTitle: (slug) => `Edit Funnel: ${slug}`,
  newFunnelTitle: "New Funnel",
  editorDescription: "Steps match strictly in order within the configured conversion window (0 = full query range).",
  slugLabel: "Slug",
  slugPlaceholder: "subscribe-upgrade",
  nameLabel: "Name",
  namePlaceholder: "Subscribe Upgrade Funnel",
  windowLabel: "Window (seconds)",
  descriptionLabel: "Description",
  descriptionPlaceholder: "Optional operator notes",
  stepsLabel: (count) => `Ordered Steps (${count}/10)`,
  addStep: "Add Step",
  removeStep: "Remove",
  stepNamePlaceholder: "Step name",
  stepPathPlaceholder: "Path (e.g. /subscribe*)",
  stepCtaPlaceholder: "CTA (e.g. subscribe_upgrade)",
  stepProductPlaceholder: "Product key",
  saveFunnel: "Save Funnel",
  savingFunnel: "Saving…",
  cancel: "Cancel",
  savedFunnelsTitle: "Saved Funnels",
  savedFunnelsEmpty: "No custom funnels saved yet.",
  stepsCount: (count) => `${count} steps`,
  edit: "Edit",
  delete: "Delete",
  evaluationFallbackTitle: "Funnel Evaluation",
  evaluationDescription: (range) => `Strict ordered progression over the last ${range}.`,
  evaluationSelectPrompt: "Select or create a funnel to evaluate its conversion steps.",
  colIndex: "#",
  colStep: "Step",
  colEvent: "Event",
  colFromPrev: "From Prev",
  colOverall: "Overall",
  colDropoffMetric: "Drop-off",
  errSlugRequired: "Funnel slug is required (lowercase letters, digits, hyphens, underscores).",
  errNameRequired: "Funnel name is required.",
  errMinSteps: "A funnel requires at least 2 ordered steps.",
  errStepNameRequired: (index) => `Step ${index + 1} name is required.`,
  saveFailed: "Failed to save funnel.",
  deleteFailed: "Failed to delete funnel.",
  evaluateFailed: "Failed to evaluate funnel.",
}

const DEFAULT_RANGES: readonly JourneyRange[] = ["24h", "7d", "30d", "90d"]

const EVENT_KINDS: readonly { value: JourneyEventKind; label: string }[] = [
  { value: "page_viewed", label: "Page Viewed" },
  { value: "cta_clicked", label: "CTA Clicked" },
  { value: "auth_started", label: "Auth Started" },
  { value: "auth_completed", label: "Auth Completed" },
  { value: "checkout_created", label: "Checkout Created" },
  { value: "checkout_abandoned", label: "Checkout Abandoned" },
  { value: "checkout_paid", label: "Checkout Paid" },
  { value: "payment_failed", label: "Payment Failed" },
]

const STEP_LABELS: Record<JourneyEventKind, string> = {
  page_viewed: "Page Viewed",
  cta_clicked: "CTA Clicked",
  auth_started: "Auth Started",
  auth_completed: "Auth Completed",
  checkout_created: "Checkout Created",
  checkout_abandoned: "Checkout Abandoned",
  checkout_paid: "Checkout Paid",
  payment_failed: "Payment Failed",
}

export interface FunnelsAdminProps {
  /** Operator funnels client created via createFunnelsAdminClient. */
  client: FunnelsAdminClient
  /** Initial lookback window; defaults to "7d". */
  initialRange?: JourneyRange
  /** Selectable lookback windows; defaults to ["24h", "7d", "30d", "90d"]. */
  ranges?: readonly JourneyRange[]
  /** Whether the operator may create, edit, and delete custom funnels; defaults to true. */
  canEdit?: boolean
  /** Initial active tab; defaults to "overview". */
  initialTab?: "overview" | "custom"
  /** Optional renderer for user cells in the High-Intent Non-Buyers table (e.g. a host router link). */
  renderUser?: (nonBuyer: HighIntentNonBuyer) => ReactNode
  /** Called whenever a load or mutation fails. */
  onError?: (error: InboxError) => void
  appearance?: InboxAppearance
  labels?: Partial<FunnelsAdminLabels>
  className?: string
}

interface FunnelFormState {
  isNew: boolean
  slug: string
  name: string
  description: string
  windowSeconds: string
  steps: FunnelStepDef[]
}

function emptyForm(): FunnelFormState {
  return {
    isNew: true,
    slug: "",
    name: "",
    description: "",
    windowSeconds: "86400",
    steps: [
      { name: "Pricing Viewed", event: "page_viewed", path: "/subscribe*" },
      { name: "Upgrade Clicked", event: "cta_clicked", cta: "subscribe_upgrade" },
      { name: "Checkout Paid", event: "checkout_paid" },
    ],
  }
}

function formFromDefinition(def: FunnelDefinition): FunnelFormState {
  return {
    isNew: false,
    slug: def.slug,
    name: def.name,
    description: def.description ?? "",
    windowSeconds: String(def.window_seconds ?? 0),
    steps: def.steps.map((s) => ({
      name: s.name,
      event: s.event,
      path: s.path ?? "",
      cta: s.cta ?? "",
      product_key: s.product_key ?? "",
    })),
  }
}

function formatPercent(value: number): string {
  if (!Number.isFinite(value) || value <= 0) return "0.0%"
  return `${(value * 100).toFixed(1)}%`
}

function formatTimestamp(value: string): string {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return value
  return new Intl.DateTimeFormat(undefined, {
    dateStyle: "medium",
    timeStyle: "short",
  }).format(date)
}

function formatAuthError(error: InboxError, labels: FunnelsAdminLabels, fallback: string): string {
  if (error.code === "unauthenticated") return labels.unauthorized
  if (error.code === "forbidden") return labels.forbidden
  return error.message || fallback
}

/**
 * Operator funnel monitoring & custom click-funnel builder dashboard.
 * Renders the canonical buying funnel, passive drop-off breakdown, high-intent
 * non-buyers, and a CRUD + live evaluation workbench for named click-funnels.
 */
export function FunnelsAdmin({
  client,
  initialRange = "7d",
  ranges = DEFAULT_RANGES,
  canEdit = true,
  initialTab = "overview",
  renderUser,
  onError,
  appearance,
  labels: customLabels,
  className,
}: FunnelsAdminProps) {
  const labels = useMemo<FunnelsAdminLabels>(
    () => ({
      ...DEFAULT_LABELS,
      ...customLabels,
      ranges: { ...DEFAULT_LABELS.ranges, ...customLabels?.ranges },
    }),
    [customLabels]
  )

  const idPrefix = useId()
  const [range, setRange] = useState<JourneyRange>(initialRange)
  const [activeTab, setActiveTab] = useState<"overview" | "custom">(initialTab)
  const [selectedSlug, setSelectedSlug] = useState<string | null>(null)
  const [editing, setEditing] = useState<FunnelFormState | null>(null)
  const [validationError, setValidationError] = useState<string | null>(null)
  const [reloadTick, setReloadTick] = useState(0)
  const [funnelsTick, setFunnelsTick] = useState(0)

  const [summary, setSummary] = useState<JourneySummaryResponse | null>(null)
  const [summaryLoading, setSummaryLoading] = useState(true)
  const [summaryError, setSummaryError] = useState<InboxError | null>(null)

  const [funnels, setFunnels] = useState<FunnelDefinition[]>([])
  const [funnelsLoading, setFunnelsLoading] = useState(true)
  const [funnelsError, setFunnelsError] = useState<InboxError | null>(null)

  const [evaluation, setEvaluation] = useState<EvaluatedFunnel | null>(null)
  const [evaluationLoading, setEvaluationLoading] = useState(false)
  const [evaluationError, setEvaluationError] = useState<InboxError | null>(null)

  const saveTask = useTask()
  const deleteTask = useTask()

  const onErrorRef = useRef(onError)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])

  const triggerReload = useCallback(() => {
    setReloadTick((n) => n + 1)
    setFunnelsTick((n) => n + 1)
  }, [])

  useEffect(() => client.subscribe(triggerReload), [client, triggerReload])

  // Load summary for selected range.
  useEffect(() => {
    const controller = new AbortController()
    setSummaryLoading(true)
    setSummaryError(null)
    void client
      .getSummary({ range }, controller.signal)
      .then((res) => {
        if (controller.signal.aborted) return
        setSummary(res)
        setSummaryLoading(false)
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return
        const normalized = toInboxError(err)
        setSummaryError(normalized)
        setSummaryLoading(false)
        onErrorRef.current?.(normalized)
      })
    return () => controller.abort()
  }, [client, range, reloadTick])

  // Load saved funnel definitions.
  useEffect(() => {
    const controller = new AbortController()
    setFunnelsLoading(true)
    setFunnelsError(null)
    void client
      .listFunnels(controller.signal)
      .then((items) => {
        if (controller.signal.aborted) return
        setFunnels(items)
        setFunnelsLoading(false)
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return
        const normalized = toInboxError(err)
        setFunnelsError(normalized)
        setFunnelsLoading(false)
        onErrorRef.current?.(normalized)
      })
    return () => controller.abort()
  }, [client, funnelsTick])

  const activeSlug = useMemo(() => {
    if (selectedSlug && funnels.some((f) => f.slug === selectedSlug)) {
      return selectedSlug
    }
    return funnels[0]?.slug ?? null
  }, [funnels, selectedSlug])

  // Evaluate active saved funnel.
  useEffect(() => {
    if (!activeSlug) {
      setEvaluation(null)
      setEvaluationError(null)
      setEvaluationLoading(false)
      return
    }
    const controller = new AbortController()
    setEvaluationLoading(true)
    setEvaluationError(null)
    void client
      .evaluateSavedFunnel(activeSlug, { range }, controller.signal)
      .then((res) => {
        if (controller.signal.aborted) return
        setEvaluation(res)
        setEvaluationLoading(false)
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return
        const normalized = toInboxError(err)
        setEvaluationError(normalized)
        setEvaluationLoading(false)
        onErrorRef.current?.(normalized)
      })
    return () => controller.abort()
  }, [client, activeSlug, range, reloadTick, funnelsTick])

  useEffect(() => {
    if (saveTask.error) onErrorRef.current?.(saveTask.error)
  }, [saveTask.error])

  useEffect(() => {
    if (deleteTask.error) onErrorRef.current?.(deleteTask.error)
  }, [deleteTask.error])

  const handleSaveSubmit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault()
    if (!editing || saveTask.busy) return

    const slug = editing.slug.trim().toLowerCase()
    if (!slug) {
      setValidationError(labels.errSlugRequired)
      return
    }
    if (!editing.name.trim()) {
      setValidationError(labels.errNameRequired)
      return
    }
    if (editing.steps.length < 2) {
      setValidationError(labels.errMinSteps)
      return
    }
    for (let i = 0; i < editing.steps.length; i++) {
      if (!editing.steps[i]?.name.trim()) {
        setValidationError(labels.errStepNameRequired(i))
        return
      }
    }

    setValidationError(null)
    const windowSeconds = Math.max(0, Number.parseInt(editing.windowSeconds || "0", 10) || 0)
    const steps: FunnelStepDef[] = editing.steps.map((s) => ({
      name: s.name.trim(),
      event: s.event,
      ...(s.path?.trim() ? { path: s.path.trim() } : {}),
      ...(s.cta?.trim() ? { cta: s.cta.trim() } : {}),
      ...(s.product_key?.trim() ? { product_key: s.product_key.trim() } : {}),
    }))
    const payload = {
      name: editing.name.trim(),
      description: editing.description.trim() || undefined,
      window_seconds: windowSeconds,
      steps,
    }

    void saveTask.run(async () => {
      const saved = await client.saveFunnel(slug, payload)
      setEditing(null)
      setSelectedSlug(saved.slug)
      setFunnelsTick((n) => n + 1)
      return saved
    })
  }

  const handleDelete = (slug: string) => {
    if (deleteTask.busy) return
    void deleteTask.run(async () => {
      await client.deleteFunnel(slug)
      if (selectedSlug === slug) setSelectedSlug(null)
      if (editing && !editing.isNew && editing.slug === slug) setEditing(null)
      setFunnelsTick((n) => n + 1)
    })
  }

  const updateStep = (index: number, patch: Partial<FunnelStepDef>) => {
    setEditing((prev) => {
      if (!prev) return prev
      return {
        ...prev,
        steps: prev.steps.map((st, i) => (i === index ? { ...st, ...patch } : st)),
      }
    })
  }

  const addStep = () => {
    setEditing((prev) => {
      if (!prev || prev.steps.length >= 10) return prev
      return {
        ...prev,
        steps: [...prev.steps, { name: `Step ${prev.steps.length + 1}`, event: "page_viewed" }],
      }
    })
  }

  const removeStep = (index: number) => {
    setEditing((prev) => {
      if (!prev || prev.steps.length <= 2) return prev
      return { ...prev, steps: prev.steps.filter((_, i) => i !== index) }
    })
  }

  const topActors = summary?.funnel.steps[0]?.actors ?? 0
  const formErrorText = validationError ?? (saveTask.error ? saveTask.error.message || labels.saveFailed : null)
  const deleteErrorText = deleteTask.error ? deleteTask.error.message || labels.deleteFailed : null
  const root = rootProps(appearance, ["uii-admin", "uii-funnels-admin", className].filter(Boolean).join(" "))

  return (
    <section {...root} data-uii="funnels-admin" aria-label={labels.title}>
      <div className="uii-header uii-analytics-header">
        <div>
          <h2 className="uii-title">{labels.title}</h2>
          <p className="uii-analytics-subtitle">{labels.subtitle}</p>
        </div>
        <div className="uii-analytics-controls">
          <div className="uii-filters" role="group" aria-label={labels.rangeLabel}>
            {ranges.map((opt) => (
              <button
                key={opt}
                type="button"
                className="uii-button"
                aria-pressed={range === opt}
                onClick={() => setRange(opt)}
              >
                {labels.ranges[opt]}
              </button>
            ))}
          </div>
          <button
            type="button"
            className="uii-button uii-icon"
            aria-label={labels.refresh}
            disabled={summaryLoading && funnelsLoading}
            onClick={triggerReload}
          >
            <RefreshIcon />
          </button>
        </div>
      </div>

      <div className="uii-tabs" role="tablist" aria-label={labels.title}>
        <button
          type="button"
          role="tab"
          id={`${idPrefix}-tab-overview`}
          aria-selected={activeTab === "overview"}
          aria-controls={`${idPrefix}-panel-overview`}
          className="uii-tab"
          onClick={() => setActiveTab("overview")}
        >
          {labels.tabOverview}
        </button>
        <button
          type="button"
          role="tab"
          id={`${idPrefix}-tab-custom`}
          aria-selected={activeTab === "custom"}
          aria-controls={`${idPrefix}-panel-custom`}
          className="uii-tab"
          onClick={() => setActiveTab("custom")}
        >
          {labels.tabCustom(funnels.length)}
        </button>
      </div>

      {activeTab === "overview" ? (
        <div
          role="tabpanel"
          id={`${idPrefix}-panel-overview`}
          aria-labelledby={`${idPrefix}-tab-overview`}
          className="uii-admin-stack"
          data-uii="funnels-admin-overview"
        >
          {summaryError && !summary ? (
            <div className="uii-failed">
              <p role="alert">{formatAuthError(summaryError, labels, labels.loadFailed)}</p>
              <button type="button" className="uii-button uii-outline" onClick={triggerReload}>
                {labels.tryAgain}
              </button>
            </div>
          ) : summaryLoading && !summary ? (
            <div className="uii-loading" role="status" aria-label={labels.loading}>
              <span className="uii-spinner" aria-hidden="true" />
            </div>
          ) : summary ? (
            <>
              {summaryError && (
                <p className="uii-error uii-admin-alert" role="alert">
                  {formatAuthError(summaryError, labels, labels.loadFailed)}
                </p>
              )}

              <div className="uii-admin-card" data-uii="funnels-admin-canonical">
                <div className="uii-admin-card-header">
                  <div>
                    <h3 className="uii-admin-card-title">{labels.canonicalTitle(range)}</h3>
                    <p className="uii-admin-card-desc">{labels.canonicalDescription}</p>
                  </div>
                </div>
                <div className="uii-funnel-steps">
                  {summary.funnel.steps.map((step) => {
                    const widthPct = topActors > 0 ? Math.max(2, Math.round((step.actors / topActors) * 100)) : 0
                    return (
                      <div key={step.kind} className="uii-funnel-step" data-step={step.kind}>
                        <div className="uii-funnel-step-head">
                          <span className="uii-funnel-step-name">{STEP_LABELS[step.kind] ?? step.kind}</span>
                          <div className="uii-funnel-step-metrics">
                            <span className="uii-funnel-step-actors">{labels.actorsCount(step.actors)}</span>
                            <span>{labels.stepConversion(formatPercent(step.step_conversion))}</span>
                            <span>{labels.overallConversion(formatPercent(step.overall_conversion))}</span>
                          </div>
                        </div>
                        <div className="uii-poll-bar" aria-hidden="true">
                          <div className="uii-poll-bar-fill uii-funnel-bar-fill" style={{ width: `${widthPct}%` }} />
                        </div>
                      </div>
                    )
                  })}
                </div>
              </div>

              <div className="uii-admin-grid uii-admin-grid-2">
                <div className="uii-admin-card" data-uii="funnels-admin-dropoffs">
                  <div className="uii-admin-card-header">
                    <div>
                      <h3 className="uii-admin-card-title">{labels.dropoffsTitle}</h3>
                      <p className="uii-admin-card-desc">{labels.dropoffsDescription}</p>
                    </div>
                  </div>
                  {summary.dropoff_reasons.length === 0 ? (
                    <p className="uii-analytics-sub">{labels.dropoffsEmpty}</p>
                  ) : (
                    <div className="uii-analytics-table-wrap">
                      <table className="uii-analytics-table">
                        <thead>
                          <tr>
                            <th scope="col">{labels.colReason}</th>
                            <th scope="col" className="uii-analytics-num">
                              {labels.colActors}
                            </th>
                            <th scope="col" className="uii-analytics-num">
                              {labels.colShare}
                            </th>
                          </tr>
                        </thead>
                        <tbody>
                          {summary.dropoff_reasons.map((row) => (
                            <tr key={row.reason} data-reason={row.reason}>
                              <td className="uii-mono">{row.reason}</td>
                              <td className="uii-analytics-num">{row.actors.toLocaleString()}</td>
                              <td className="uii-analytics-num">{formatPercent(row.share)}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </div>

                <div className="uii-admin-card" data-uii="funnels-admin-non-buyers">
                  <div className="uii-admin-card-header">
                    <div>
                      <h3 className="uii-admin-card-title">{labels.nonBuyersTitle}</h3>
                      <p className="uii-admin-card-desc">{labels.nonBuyersDescription}</p>
                    </div>
                  </div>
                  {summary.high_intent_non_buyers.length === 0 ? (
                    <p className="uii-analytics-sub">{labels.nonBuyersEmpty}</p>
                  ) : (
                    <div className="uii-analytics-table-wrap">
                      <table className="uii-analytics-table">
                        <thead>
                          <tr>
                            <th scope="col">{labels.colUser}</th>
                            <th scope="col">{labels.colDropoff}</th>
                            <th scope="col" className="uii-analytics-num">
                              {labels.colIntent}
                            </th>
                            <th scope="col" className="uii-analytics-num">
                              {labels.colLastSeen}
                            </th>
                          </tr>
                        </thead>
                        <tbody>
                          {summary.high_intent_non_buyers.slice(0, 20).map((nb) => (
                            <tr key={nb.user_id} data-user-id={nb.user_id}>
                              <td className="uii-mono">
                                {renderUser ? renderUser(nb) : `${nb.user_id.slice(0, 8)}…`}
                              </td>
                              <td>
                                <span className="uii-badge uii-mono">{nb.dropoff_reason}</span>
                              </td>
                              <td className="uii-analytics-num">{nb.intent_count.toLocaleString()}</td>
                              <td className="uii-analytics-num uii-analytics-sub">
                                {formatTimestamp(nb.last_seen_at)}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </div>
              </div>
            </>
          ) : null}
        </div>
      ) : (
        <div
          role="tabpanel"
          id={`${idPrefix}-panel-custom`}
          aria-labelledby={`${idPrefix}-tab-custom`}
          className="uii-admin-stack"
          data-uii="funnels-admin-custom"
        >
          <div className="uii-header uii-analytics-header">
            <p className="uii-analytics-subtitle">{labels.customIntro}</p>
            {canEdit && (
              <button
                type="button"
                className="uii-button uii-primary"
                onClick={() => {
                  setValidationError(null)
                  saveTask.reset()
                  setEditing(emptyForm())
                }}
              >
                {labels.newFunnel}
              </button>
            )}
          </div>

          {editing && (
            <div className="uii-admin-card" data-uii="funnels-admin-editor">
              <div className="uii-admin-card-header">
                <div>
                  <h3 className="uii-admin-card-title">
                    {!editing.isNew && editing.slug ? labels.editFunnelTitle(editing.slug) : labels.newFunnelTitle}
                  </h3>
                  <p className="uii-admin-card-desc">{labels.editorDescription}</p>
                </div>
              </div>

              <form className="uii-admin-form" onSubmit={handleSaveSubmit}>
                <div className="uii-admin-grid uii-admin-grid-3">
                  <div className="uii-field">
                    <label htmlFor={`${idPrefix}-slug`} className="uii-label">
                      {labels.slugLabel}
                    </label>
                    <input
                      id={`${idPrefix}-slug`}
                      type="text"
                      className="uii-input"
                      placeholder={labels.slugPlaceholder}
                      value={editing.slug}
                      disabled={saveTask.busy}
                      onChange={(e) => setEditing((prev) => (prev ? { ...prev, slug: e.target.value } : prev))}
                    />
                  </div>
                  <div className="uii-field">
                    <label htmlFor={`${idPrefix}-name`} className="uii-label">
                      {labels.nameLabel}
                    </label>
                    <input
                      id={`${idPrefix}-name`}
                      type="text"
                      className="uii-input"
                      placeholder={labels.namePlaceholder}
                      value={editing.name}
                      disabled={saveTask.busy}
                      onChange={(e) => setEditing((prev) => (prev ? { ...prev, name: e.target.value } : prev))}
                    />
                  </div>
                  <div className="uii-field">
                    <label htmlFor={`${idPrefix}-window`} className="uii-label">
                      {labels.windowLabel}
                    </label>
                    <input
                      id={`${idPrefix}-window`}
                      type="number"
                      className="uii-input"
                      min={0}
                      value={editing.windowSeconds}
                      disabled={saveTask.busy}
                      onChange={(e) => setEditing((prev) => (prev ? { ...prev, windowSeconds: e.target.value } : prev))}
                    />
                  </div>
                </div>

                <div className="uii-field">
                  <label htmlFor={`${idPrefix}-desc`} className="uii-label">
                    {labels.descriptionLabel}
                  </label>
                  <input
                    id={`${idPrefix}-desc`}
                    type="text"
                    className="uii-input"
                    placeholder={labels.descriptionPlaceholder}
                    value={editing.description}
                    disabled={saveTask.busy}
                    onChange={(e) => setEditing((prev) => (prev ? { ...prev, description: e.target.value } : prev))}
                  />
                </div>

                <div className="uii-field">
                  <div className="uii-header">
                    <span className="uii-label">{labels.stepsLabel(editing.steps.length)}</span>
                    <button
                      type="button"
                      className="uii-button uii-outline"
                      disabled={saveTask.busy || editing.steps.length >= 10}
                      onClick={addStep}
                    >
                      {labels.addStep}
                    </button>
                  </div>
                  <div className="uii-admin-option-list">
                    {editing.steps.map((step, idx) => (
                      <div key={idx} className="uii-funnel-editor-step" data-uii="funnels-admin-editor-step">
                        <input
                          type="text"
                          className="uii-input"
                          aria-label={`${labels.stepNamePlaceholder} ${idx + 1}`}
                          placeholder={labels.stepNamePlaceholder}
                          value={step.name}
                          disabled={saveTask.busy}
                          onChange={(e) => updateStep(idx, { name: e.target.value })}
                        />
                        <select
                          className="uii-select"
                          aria-label={`${labels.colEvent} ${idx + 1}`}
                          value={step.event}
                          disabled={saveTask.busy}
                          onChange={(e) => updateStep(idx, { event: e.target.value as JourneyEventKind })}
                        >
                          {EVENT_KINDS.map((k) => (
                            <option key={k.value} value={k.value}>
                              {k.label}
                            </option>
                          ))}
                        </select>
                        <input
                          type="text"
                          className="uii-input"
                          aria-label={`${labels.stepPathPlaceholder} ${idx + 1}`}
                          placeholder={labels.stepPathPlaceholder}
                          value={step.path ?? ""}
                          disabled={saveTask.busy}
                          onChange={(e) => updateStep(idx, { path: e.target.value })}
                        />
                        <input
                          type="text"
                          className="uii-input"
                          aria-label={`${labels.stepCtaPlaceholder} ${idx + 1}`}
                          placeholder={labels.stepCtaPlaceholder}
                          value={step.cta ?? ""}
                          disabled={saveTask.busy}
                          onChange={(e) => updateStep(idx, { cta: e.target.value })}
                        />
                        <div className="uii-admin-option-row">
                          <input
                            type="text"
                            className="uii-input"
                            aria-label={`${labels.stepProductPlaceholder} ${idx + 1}`}
                            placeholder={labels.stepProductPlaceholder}
                            value={step.product_key ?? ""}
                            disabled={saveTask.busy}
                            onChange={(e) => updateStep(idx, { product_key: e.target.value })}
                          />
                          <button
                            type="button"
                            className="uii-button uii-outline"
                            disabled={saveTask.busy || editing.steps.length <= 2}
                            onClick={() => removeStep(idx)}
                          >
                            {labels.removeStep}
                          </button>
                        </div>
                      </div>
                    ))}
                  </div>
                </div>

                {formErrorText && (
                  <p className="uii-error uii-admin-alert" role="alert" data-uii="funnels-admin-form-error">
                    {formErrorText}
                  </p>
                )}

                <div className="uii-actions">
                  <button type="submit" className="uii-button uii-primary" disabled={saveTask.busy}>
                    {saveTask.busy ? labels.savingFunnel : labels.saveFunnel}
                  </button>
                  <button
                    type="button"
                    className="uii-button uii-outline"
                    onClick={() => {
                      setEditing(null)
                      setValidationError(null)
                      saveTask.reset()
                    }}
                  >
                    {labels.cancel}
                  </button>
                </div>
              </form>
            </div>
          )}

          <div className="uii-funnels-split">
            <div className="uii-admin-card" data-uii="funnels-admin-saved">
              <div className="uii-admin-card-header">
                <h3 className="uii-admin-card-title">{labels.savedFunnelsTitle}</h3>
              </div>

              {deleteErrorText && (
                <p className="uii-error uii-admin-alert" role="alert" data-uii="funnels-admin-delete-error">
                  {deleteErrorText}
                </p>
              )}

              {funnelsLoading && funnels.length === 0 ? (
                <div className="uii-loading" role="status" aria-label={labels.loading}>
                  <span className="uii-spinner" aria-hidden="true" />
                </div>
              ) : funnelsError ? (
                <p className="uii-error uii-admin-alert" role="alert">
                  {formatAuthError(funnelsError, labels, labels.loadFailed)}
                </p>
              ) : funnels.length === 0 ? (
                <p className="uii-analytics-sub">{labels.savedFunnelsEmpty}</p>
              ) : (
                <div className="uii-admin-items">
                  {funnels.map((f) => (
                    <div
                      key={f.slug}
                      className="uii-funnel-saved-item"
                      data-active={activeSlug === f.slug ? "true" : "false"}
                      data-slug={f.slug}
                    >
                      <button
                        type="button"
                        className="uii-funnel-saved-select"
                        aria-current={activeSlug === f.slug ? "true" : undefined}
                        onClick={() => setSelectedSlug(f.slug)}
                      >
                        <span className="uii-funnel-saved-name">{f.name}</span>
                        <span className="uii-mono uii-analytics-sub">
                          {f.slug} · {labels.stepsCount(f.steps.length)}
                        </span>
                      </button>
                      {canEdit && (
                        <div className="uii-filters">
                          <button
                            type="button"
                            className="uii-button"
                            onClick={() => {
                              setValidationError(null)
                              saveTask.reset()
                              setEditing(formFromDefinition(f))
                            }}
                          >
                            {labels.edit}
                          </button>
                          <button
                            type="button"
                            className="uii-button"
                            disabled={deleteTask.busy}
                            onClick={() => handleDelete(f.slug)}
                          >
                            {labels.delete}
                          </button>
                        </div>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </div>

            <div className="uii-admin-card" data-uii="funnels-admin-evaluation">
              <div className="uii-admin-card-header">
                <div>
                  <h3 className="uii-admin-card-title">
                    {evaluation?.name || activeSlug || labels.evaluationFallbackTitle}
                  </h3>
                  <p className="uii-admin-card-desc">{labels.evaluationDescription(range)}</p>
                </div>
              </div>

              {!activeSlug ? (
                <p className="uii-analytics-sub">{labels.evaluationSelectPrompt}</p>
              ) : evaluationLoading && !evaluation ? (
                <div className="uii-loading" role="status" aria-label={labels.loading}>
                  <span className="uii-spinner" aria-hidden="true" />
                </div>
              ) : evaluationError ? (
                <p className="uii-error uii-admin-alert" role="alert">
                  {formatAuthError(evaluationError, labels, labels.evaluateFailed)}
                </p>
              ) : evaluation ? (
                <div className="uii-analytics-table-wrap">
                  <table className="uii-analytics-table">
                    <thead>
                      <tr>
                        <th scope="col">{labels.colIndex}</th>
                        <th scope="col">{labels.colStep}</th>
                        <th scope="col">{labels.colEvent}</th>
                        <th scope="col" className="uii-analytics-num">
                          {labels.colActors}
                        </th>
                        <th scope="col" className="uii-analytics-num">
                          {labels.colFromPrev}
                        </th>
                        <th scope="col" className="uii-analytics-num">
                          {labels.colOverall}
                        </th>
                        <th scope="col" className="uii-analytics-num">
                          {labels.colDropoffMetric}
                        </th>
                      </tr>
                    </thead>
                    <tbody>
                      {evaluation.steps.map((step) => (
                        <tr key={step.index} data-step-index={step.index}>
                          <td className="uii-analytics-num">{step.index + 1}</td>
                          <td className="uii-analytics-cat-name">{step.name}</td>
                          <td className="uii-mono">{step.event}</td>
                          <td className="uii-analytics-num">{step.actors.toLocaleString()}</td>
                          <td className="uii-analytics-num">{formatPercent(step.from_prev_rate)}</td>
                          <td className="uii-analytics-num">{formatPercent(step.overall_rate)}</td>
                          <td className="uii-analytics-num uii-analytics-sub">
                            {step.index === 0
                              ? "—"
                              : `${step.dropoff_count.toLocaleString()} (${formatPercent(step.dropoff_rate)})`}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : null}
            </div>
          </div>
        </div>
      )}
    </section>
  )
}
