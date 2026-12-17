import { useCallback, useEffect, useId, useMemo, useRef, useState, type FormEvent } from "react"
import { rootProps, type InboxAppearance } from "../appearance.js"
import { toInboxError, type InboxError } from "../client/errors.js"
import type {
  CreatePollQuestionInput,
  PollQuestion,
  PollQuestionPage,
  PollsAdminClient,
} from "../polls-client.js"
import { useTask } from "../react/task.js"
import { RefreshIcon } from "./shared.js"

export type PollAdminStatus = "active" | "draft" | "scheduled" | "closed"

export interface PollsAdminLabels {
  title: string
  subtitle: string
  refresh: string
  createTitle: string
  createDescription: string
  questionLabel: string
  questionPlaceholder: string
  languageLabel: string
  maxChoicesLabel: string
  allowVoteChangeLabel: string
  saveAsDraftLabel: string
  closesAtLabel: string
  optionsLabel: string
  optionPlaceholder: (index: number) => string
  addOption: string
  removeOption: string
  previewShow: string
  previewHide: string
  previewHeading: string
  previewEmptyQuestion: string
  previewEmptyOptions: string
  previewChooseUpTo: (maxChoices: number) => string
  createSubmit: string
  creating: string
  existingTitle: string
  existingDescription: string
  filterLanguageLabel: string
  allLanguages: string
  filterStatusLabel: string
  allStatuses: string
  activeOnly: string
  loading: string
  loadFailed: string
  unauthorized: string
  forbidden: string
  tryAgain: string
  empty: string
  emptyPage: string
  statusActive: string
  statusDraft: string
  statusScheduled: string
  statusClosed: string
  upToChoices: (maxChoices: number) => string
  voteChangesAllowed: string
  statsSummary: (voters: number, votes: number) => string
  publishPoll: string
  publishingPoll: string
  publishFailed: string
  closePoll: string
  closingPoll: string
  confirmClosePoll: string
  cancelClosePoll: string
  closeConfirmPrompt: string
  closeFailed: string
  pageSummary: (page: number, shown: number) => string
  perPage: string
  firstPage: string
  previousPage: string
  nextPage: string
  errQuestionRequired: string
  errMinOptions: string
  errMaxChoicesRange: (optionCount: number) => string
  errInvalidClosesAt: string
}

const DEFAULT_LABELS: PollsAdminLabels = {
  title: "Polls",
  subtitle: "Manage single-select and multi-select user polls.",
  refresh: "Refresh polls",
  createTitle: "Create poll",
  createDescription: "Publish immediately or save as a draft for the selected language.",
  questionLabel: "Question",
  questionPlaceholder: "What would you like to see next?",
  languageLabel: "Language",
  maxChoicesLabel: "Max choices",
  allowVoteChangeLabel: "Allow vote changes",
  saveAsDraftLabel: "Save as draft",
  closesAtLabel: "Closes at (optional)",
  optionsLabel: "Options",
  optionPlaceholder: (index) => `Option ${index + 1}`,
  addOption: "Add option",
  removeOption: "Remove",
  previewShow: "Preview",
  previewHide: "Hide preview",
  previewHeading: "Voter preview",
  previewEmptyQuestion: "Enter a poll question to preview",
  previewEmptyOptions: "Add at least two options to preview",
  previewChooseUpTo: (max) => `Choose up to ${max}`,
  createSubmit: "Create poll",
  creating: "Creating…",
  existingTitle: "Existing polls",
  existingDescription: "Active, draft, scheduled, and closed polls.",
  filterLanguageLabel: "Filter by language",
  allLanguages: "All languages",
  filterStatusLabel: "Filter by status",
  allStatuses: "All statuses",
  activeOnly: "Active only",
  loading: "Loading polls…",
  loadFailed: "Failed to load polls.",
  unauthorized: "Sign in as an operator to manage polls.",
  forbidden: "Operator permissions are required to manage polls.",
  tryAgain: "Try again",
  empty: "No polls created yet.",
  emptyPage: "No more polls on this page.",
  statusActive: "Active",
  statusDraft: "Draft",
  statusScheduled: "Scheduled",
  statusClosed: "Closed",
  upToChoices: (max) => `Up to ${max} choices`,
  voteChangesAllowed: "Vote changes",
  statsSummary: (voters, votes) => `${voters.toLocaleString()} voters · ${votes.toLocaleString()} votes`,
  publishPoll: "Publish",
  publishingPoll: "Publishing…",
  publishFailed: "Failed to publish poll.",
  closePoll: "Close poll",
  closingPoll: "Closing…",
  confirmClosePoll: "Confirm close",
  cancelClosePoll: "Cancel",
  closeConfirmPrompt: "Close this poll permanently?",
  closeFailed: "Failed to close poll.",
  pageSummary: (page, shown) => `Page ${page} · ${shown} shown`,
  perPage: "Per page",
  firstPage: "First page",
  previousPage: "Previous page",
  nextPage: "Next page",
  errQuestionRequired: "Poll question is required.",
  errMinOptions: "At least two poll options are required.",
  errMaxChoicesRange: (count) => `Max choices must be between 1 and ${count}.`,
  errInvalidClosesAt: "Close time must be a valid date and time.",
}

const DEFAULT_LANGUAGES: readonly string[] = ["en"]
const DEFAULT_PAGE_SIZES: readonly number[] = [10, 25, 50]
const MAX_OPTIONS = 20

export interface PollsAdminProps {
  /** Operator polls client created via createPollsAdminClient. */
  client: PollsAdminClient
  /** Available BCP-47 language codes for creating & filtering polls. Defaults to ["en"]. */
  languages?: readonly string[]
  /** Default language selected in the create form; defaults to languages[0] ?? "en". */
  defaultLanguage?: string
  /** Initial page size; defaults to 25. */
  initialPageSize?: number
  /** Selectable page sizes; defaults to [10, 25, 50]. */
  pageSizeOptions?: readonly number[]
  /** Called after a poll is created. */
  onCreated?: (question: PollQuestion) => void
  /** Called after a draft poll is published. */
  onPublished?: (question: PollQuestion) => void
  /** Called after a poll is closed. */
  onClosed?: (question: PollQuestion) => void
  /** Called whenever a load or mutation fails. */
  onError?: (error: InboxError) => void
  appearance?: InboxAppearance
  labels?: Partial<PollsAdminLabels>
  className?: string
}

function getPollStatus(poll: PollQuestion, now = Date.now()): PollAdminStatus {
  if (!poll.is_active) {
    return poll.closes_at ? "closed" : "draft"
  }
  if (poll.closes_at) {
    const closes = Date.parse(poll.closes_at)
    if (!Number.isNaN(closes) && closes <= now) return "closed"
  }
  const live = Date.parse(poll.live_at)
  if (!Number.isNaN(live) && live > now) return "scheduled"
  return "active"
}

function formatLoadError(error: InboxError, labels: PollsAdminLabels): string {
  if (error.code === "unauthenticated") return labels.unauthorized
  if (error.code === "forbidden") return labels.forbidden
  return error.message || labels.loadFailed
}

/**
 * Operator poll management console: create single- or multi-select polls
 * (including draft mode and live voter preview), filter by language and status,
 * paginate with cursors, inspect vote tallies, and close polls with inline
 * error feedback.
 */
export function PollsAdmin({
  client,
  languages: propLanguages,
  defaultLanguage,
  initialPageSize = 25,
  pageSizeOptions = DEFAULT_PAGE_SIZES,
  onCreated,
  onPublished,
  onClosed,
  onError,
  appearance,
  labels: customLabels,
  className,
}: PollsAdminProps) {
  const labels = useMemo<PollsAdminLabels>(() => ({ ...DEFAULT_LABELS, ...customLabels }), [customLabels])
  const languages = useMemo(
    () => (propLanguages && propLanguages.length > 0 ? propLanguages : DEFAULT_LANGUAGES),
    [propLanguages]
  )
  const initialLang = defaultLanguage && languages.includes(defaultLanguage) ? defaultLanguage : (languages[0] ?? "en")

  const idPrefix = useId()
  const [question, setQuestion] = useState("")
  const [language, setLanguage] = useState(initialLang)
  const [maxChoices, setMaxChoices] = useState("1")
  const [allowVoteChange, setAllowVoteChange] = useState(false)
  const [saveAsDraft, setSaveAsDraft] = useState(false)
  const [closesAt, setClosesAt] = useState("")
  const [options, setOptions] = useState<string[]>(["", ""])
  const [showPreview, setShowPreview] = useState(false)
  const [validationError, setValidationError] = useState<string | null>(null)

  const [filterLanguage, setFilterLanguage] = useState<string>("all")
  const [filterStatus, setFilterStatus] = useState<"all" | "active">("all")
  const [pageSize, setPageSize] = useState<number>(initialPageSize)
  const [cursorStack, setCursorStack] = useState<(string | undefined)[]>([undefined])
  const [reloadTick, setReloadTick] = useState(0)

  const [page, setPage] = useState<PollQuestionPage | null>(null)
  const [loading, setLoading] = useState(true)
  const [loadError, setLoadError] = useState<InboxError | null>(null)
  const [publishingId, setPublishingId] = useState<string | null>(null)
  const [closingId, setClosingId] = useState<string | null>(null)
  const [confirmCloseId, setConfirmCloseId] = useState<string | null>(null)

  const createTask = useTask()
  const publishTask = useTask()
  const closeTask = useTask()

  const onErrorRef = useRef(onError)
  const onCreatedRef = useRef(onCreated)
  const onPublishedRef = useRef(onPublished)
  const onClosedRef = useRef(onClosed)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])
  useEffect(() => {
    onCreatedRef.current = onCreated
  }, [onCreated])
  useEffect(() => {
    onPublishedRef.current = onPublished
  }, [onPublished])
  useEffect(() => {
    onClosedRef.current = onClosed
  }, [onClosed])

  useEffect(() => {
    if (!languages.includes(language)) {
      setLanguage(languages[0] ?? "en")
    }
  }, [languages, language])

  const pageIndex = cursorStack.length - 1
  const currentCursor = cursorStack[pageIndex]

  const triggerReload = useCallback(() => {
    setReloadTick((n) => n + 1)
  }, [])

  useEffect(() => client.subscribe(triggerReload), [client, triggerReload])

  useEffect(() => {
    const controller = new AbortController()
    setLoading(true)
    setLoadError(null)
    void client
      .listQuestions(
        {
          cursor: currentCursor,
          limit: pageSize,
          language: filterLanguage === "all" ? undefined : filterLanguage,
          includeClosed: filterStatus === "all",
          includeInactive: filterStatus === "all",
        },
        controller.signal
      )
      .then((res) => {
        if (controller.signal.aborted) return
        setPage(res)
        setLoading(false)
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) return
        const normalized = toInboxError(err)
        setLoadError(normalized)
        setLoading(false)
        onErrorRef.current?.(normalized)
      })
    return () => controller.abort()
  }, [client, currentCursor, pageSize, filterLanguage, filterStatus, reloadTick])

  useEffect(() => {
    if (createTask.error) onErrorRef.current?.(createTask.error)
  }, [createTask.error])

  useEffect(() => {
    if (publishTask.error) onErrorRef.current?.(publishTask.error)
  }, [publishTask.error])

  useEffect(() => {
    if (closeTask.error) onErrorRef.current?.(closeTask.error)
  }, [closeTask.error])

  const polls = page?.items ?? []
  const hasMore = Boolean(page?.has_more && page?.next_cursor)
  const nextCursor = page?.next_cursor || ""

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    if (createTask.busy) return

    const trimmedQuestion = question.trim()
    const cleanedOptions = options
      .map((label) => label.trim())
      .filter((label) => label.length > 0)
      .map((label) => ({ label }))

    if (!trimmedQuestion) {
      setValidationError(labels.errQuestionRequired)
      return
    }
    if (cleanedOptions.length < 2) {
      setValidationError(labels.errMinOptions)
      return
    }
    const parsedMax = Number.parseInt(maxChoices, 10)
    if (Number.isNaN(parsedMax) || parsedMax < 1 || parsedMax > cleanedOptions.length) {
      setValidationError(labels.errMaxChoicesRange(cleanedOptions.length))
      return
    }

    let closesAtIso: string | undefined
    if (!saveAsDraft && closesAt.trim() !== "") {
      const parsed = new Date(closesAt)
      if (Number.isNaN(parsed.getTime())) {
        setValidationError(labels.errInvalidClosesAt)
        return
      }
      closesAtIso = parsed.toISOString()
    }

    setValidationError(null)
    const payload: CreatePollQuestionInput = {
      question: trimmedQuestion,
      language,
      max_choices: parsedMax,
      allow_vote_change: allowVoteChange,
      is_active: !saveAsDraft,
      ...(closesAtIso ? { closes_at: closesAtIso } : {}),
      options: cleanedOptions,
    }

    void createTask.run(async () => {
      const created = await client.createQuestion(payload)
      setQuestion("")
      setMaxChoices("1")
      setAllowVoteChange(false)
      setSaveAsDraft(false)
      setClosesAt("")
      setOptions(["", ""])
      setShowPreview(false)
      setCursorStack([undefined])
      triggerReload()
      onCreatedRef.current?.(created)
      return created
    })
  }

  const handlePublish = (questionId: string) => {
    if (publishTask.busy || closeTask.busy) return
    closeTask.reset()
    setConfirmCloseId(null)
    setPublishingId(questionId)
    void publishTask
      .run(async () => {
        const published = await client.publishQuestion(questionId)
        triggerReload()
        onPublishedRef.current?.(published)
        return published
      })
      .finally(() => {
        setPublishingId((cur) => (cur === questionId ? null : cur))
      })
  }

  const handleClose = (questionId: string) => {
    if (closeTask.busy || publishTask.busy) return
    publishTask.reset()
    setConfirmCloseId(null)
    setClosingId(questionId)
    void closeTask
      .run(async () => {
        const closed = await client.closeQuestion(questionId)
        triggerReload()
        onClosedRef.current?.(closed)
        return closed
      })
      .finally(() => {
        setClosingId((cur) => (cur === questionId ? null : cur))
      })
  }

  const formErrorText = validationError ?? createTask.error?.message ?? null
  const publishErrorText = publishTask.error ? publishTask.error.message || labels.publishFailed : null
  const closeErrorText = closeTask.error ? closeTask.error.message || labels.closeFailed : null
  const actionBusy = closeTask.busy || publishTask.busy
  const previewOptions = options.map((o) => o.trim()).filter((o) => o.length > 0)
  const previewMaxChoices = Math.max(1, Number.parseInt(maxChoices, 10) || 1)
  const root = rootProps(appearance, ["uii-admin", "uii-polls-admin", className].filter(Boolean).join(" "))

  const statusLabel = (status: PollAdminStatus): string => {
    switch (status) {
      case "active":
        return labels.statusActive
      case "draft":
        return labels.statusDraft
      case "scheduled":
        return labels.statusScheduled
      case "closed":
        return labels.statusClosed
    }
  }

  return (
    <section {...root} data-uii="polls-admin" aria-label={labels.title}>
      <div className="uii-header uii-analytics-header">
        <div>
          <h2 className="uii-title">{labels.title}</h2>
          <p className="uii-analytics-subtitle">{labels.subtitle}</p>
        </div>
        <div className="uii-analytics-controls">
          <button
            type="button"
            className="uii-button uii-icon"
            aria-label={labels.refresh}
            disabled={loading}
            onClick={triggerReload}
          >
            <RefreshIcon />
          </button>
        </div>
      </div>

      <div className="uii-admin-card" data-uii="polls-admin-create">
        <div className="uii-admin-card-header">
          <div>
            <h3 className="uii-admin-card-title">{labels.createTitle}</h3>
            <p className="uii-admin-card-desc">{labels.createDescription}</p>
          </div>
          <button
            type="button"
            className="uii-button uii-outline"
            aria-pressed={showPreview}
            onClick={() => setShowPreview((prev) => !prev)}
          >
            {showPreview ? labels.previewHide : labels.previewShow}
          </button>
        </div>

        <form onSubmit={handleSubmit} className="uii-admin-form">
          {formErrorText && (
            <p className="uii-error uii-admin-alert" role="alert" data-uii="polls-admin-form-error">
              {formErrorText}
            </p>
          )}

          <div className="uii-field">
            <label htmlFor={`${idPrefix}-question`} className="uii-label">
              {labels.questionLabel}
            </label>
            <input
              id={`${idPrefix}-question`}
              type="text"
              className="uii-input"
              value={question}
              onChange={(e) => setQuestion(e.target.value)}
              placeholder={labels.questionPlaceholder}
              disabled={createTask.busy}
            />
          </div>

          <div className="uii-admin-grid uii-admin-grid-3">
            <div className="uii-field">
              <label htmlFor={`${idPrefix}-language`} className="uii-label">
                {labels.languageLabel}
              </label>
              <select
                id={`${idPrefix}-language`}
                className="uii-select"
                value={language}
                onChange={(e) => setLanguage(e.target.value)}
                disabled={createTask.busy}
              >
                {languages.map((lang) => (
                  <option key={lang} value={lang}>
                    {lang}
                  </option>
                ))}
              </select>
            </div>

            <div className="uii-field">
              <label htmlFor={`${idPrefix}-max-choices`} className="uii-label">
                {labels.maxChoicesLabel}
              </label>
              <input
                id={`${idPrefix}-max-choices`}
                type="number"
                className="uii-input"
                min={1}
                max={Math.max(2, options.length)}
                value={maxChoices}
                onChange={(e) => setMaxChoices(e.target.value)}
                disabled={createTask.busy}
              />
            </div>

            <div className="uii-field">
              <label htmlFor={`${idPrefix}-closes-at`} className="uii-label">
                {labels.closesAtLabel}
              </label>
              <input
                id={`${idPrefix}-closes-at`}
                type="datetime-local"
                className="uii-input"
                value={saveAsDraft ? "" : closesAt}
                onChange={(e) => setClosesAt(e.target.value)}
                disabled={createTask.busy || saveAsDraft}
              />
            </div>
          </div>

          <div className="uii-admin-toggles">
            <label htmlFor={`${idPrefix}-allow-change`} className="uii-checkbox-label">
              <input
                id={`${idPrefix}-allow-change`}
                type="checkbox"
                checked={allowVoteChange}
                onChange={(e) => setAllowVoteChange(e.target.checked)}
                disabled={createTask.busy}
              />
              <span>{labels.allowVoteChangeLabel}</span>
            </label>

            <label htmlFor={`${idPrefix}-draft`} className="uii-checkbox-label">
              <input
                id={`${idPrefix}-draft`}
                type="checkbox"
                checked={saveAsDraft}
                onChange={(e) => setSaveAsDraft(e.target.checked)}
                disabled={createTask.busy}
              />
              <span>{labels.saveAsDraftLabel}</span>
            </label>
          </div>

          <div className="uii-field">
            <span className="uii-label">{labels.optionsLabel}</span>
            <div className="uii-admin-option-list">
              {options.map((opt, index) => (
                <div key={index} className="uii-admin-option-row">
                  <input
                    type="text"
                    className="uii-input"
                    value={opt}
                    aria-label={labels.optionPlaceholder(index)}
                    placeholder={labels.optionPlaceholder(index)}
                    onChange={(e) => {
                      const next = [...options]
                      next[index] = e.target.value
                      setOptions(next)
                    }}
                    disabled={createTask.busy}
                  />
                  {options.length > 2 && (
                    <button
                      type="button"
                      className="uii-button uii-outline"
                      disabled={createTask.busy}
                      onClick={() => setOptions(options.filter((_, i) => i !== index))}
                    >
                      {labels.removeOption}
                    </button>
                  )}
                </div>
              ))}
            </div>
            <div>
              <button
                type="button"
                className="uii-button uii-outline"
                disabled={createTask.busy || options.length >= MAX_OPTIONS}
                onClick={() => setOptions([...options, ""])}
              >
                {labels.addOption}
              </button>
            </div>
          </div>

          {showPreview && (
            <div className="uii-poll uii-admin-preview" data-uii="polls-admin-preview" aria-label={labels.previewHeading}>
              <div className="uii-poll-header">
                <h4 className="uii-title uii-poll-question">{question.trim() || labels.previewEmptyQuestion}</h4>
                <div className="uii-admin-badges">
                  <span className="uii-badge">{language}</span>
                  {saveAsDraft && (
                    <span className="uii-badge" data-status="draft">
                      {labels.statusDraft}
                    </span>
                  )}
                  {previewMaxChoices > 1 && (
                    <span className="uii-poll-hint">{labels.previewChooseUpTo(previewMaxChoices)}</span>
                  )}
                </div>
              </div>
              {previewOptions.length < 2 ? (
                <p className="uii-analytics-sub">{labels.previewEmptyOptions}</p>
              ) : (
                <div className="uii-poll-options">
                  {previewOptions.map((label, idx) => (
                    <div key={idx} className="uii-poll-option" data-disabled="true">
                      <input
                        type={previewMaxChoices > 1 ? "checkbox" : "radio"}
                        disabled
                        readOnly
                        tabIndex={-1}
                        className="uii-poll-option-input"
                      />
                      <span className="uii-poll-option-label">{label}</span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}

          <div className="uii-admin-form-actions">
            <button type="submit" className="uii-button uii-primary" disabled={createTask.busy}>
              {createTask.busy ? labels.creating : labels.createSubmit}
            </button>
          </div>
        </form>
      </div>

      <div className="uii-admin-card" data-uii="polls-admin-list">
        <div className="uii-admin-card-header">
          <div>
            <h3 className="uii-admin-card-title">{labels.existingTitle}</h3>
            <p className="uii-admin-card-desc">{labels.existingDescription}</p>
          </div>
          <div className="uii-analytics-controls">
            {languages.length > 1 && (
              <select
                className="uii-select uii-select-sm"
                aria-label={labels.filterLanguageLabel}
                value={filterLanguage}
                onChange={(e) => {
                  setFilterLanguage(e.target.value)
                  setCursorStack([undefined])
                }}
              >
                <option value="all">{labels.allLanguages}</option>
                {languages.map((lang) => (
                  <option key={lang} value={lang}>
                    {lang}
                  </option>
                ))}
              </select>
            )}
            <select
              className="uii-select uii-select-sm"
              aria-label={labels.filterStatusLabel}
              value={filterStatus}
              onChange={(e) => {
                const next = e.target.value === "active" ? "active" : "all"
                setFilterStatus(next)
                setCursorStack([undefined])
              }}
            >
              <option value="all">{labels.allStatuses}</option>
              <option value="active">{labels.activeOnly}</option>
            </select>
          </div>
        </div>

        {publishErrorText && (
          <p className="uii-error uii-admin-alert" role="alert" data-uii="polls-admin-publish-error">
            {publishErrorText}
          </p>
        )}

        {closeErrorText && (
          <p className="uii-error uii-admin-alert" role="alert" data-uii="polls-admin-close-error">
            {closeErrorText}
          </p>
        )}

        {loadError && !page ? (
          <div className="uii-failed">
            <p role="alert">{formatLoadError(loadError, labels)}</p>
            <button type="button" className="uii-button uii-outline" onClick={triggerReload}>
              {labels.tryAgain}
            </button>
          </div>
        ) : loading && !page ? (
          <div className="uii-loading" role="status" aria-label={labels.loading}>
            <span className="uii-spinner" aria-hidden="true" />
          </div>
        ) : (
          <>
            {loadError && (
              <p className="uii-error uii-admin-alert" role="alert">
                {formatLoadError(loadError, labels)}
              </p>
            )}

            {polls.length === 0 ? (
              <p className="uii-empty">{pageIndex > 0 ? labels.emptyPage : labels.empty}</p>
            ) : (
              <div className="uii-admin-items">
                {polls.map((poll) => {
                  const status = getPollStatus(poll)
                  const isDraft = status === "draft"
                  const isClosed = status === "closed"
                  const isPublishingThis = publishingId === poll.id && publishTask.busy
                  const isClosingThis = closingId === poll.id && closeTask.busy
                  const isConfirmingClose = confirmCloseId === poll.id
                  const sortedOptions = [...poll.options].sort((a, b) => a.position - b.position)
                  return (
                    <article
                      key={poll.id}
                      className="uii-admin-poll-item"
                      data-uii="polls-admin-item"
                      data-poll-id={poll.id}
                      data-status={status}
                    >
                      <div className="uii-admin-poll-head">
                        <div className="uii-admin-poll-title-wrap">
                          <div className="uii-admin-badges">
                            <h4 className="uii-admin-poll-question">{poll.question}</h4>
                            <span className="uii-badge" data-status={status}>
                              {statusLabel(status)}
                            </span>
                            <span className="uii-badge">{poll.language}</span>
                            {poll.max_choices > 1 && (
                              <span className="uii-badge">{labels.upToChoices(poll.max_choices)}</span>
                            )}
                            {poll.allow_vote_change && (
                              <span className="uii-badge">{labels.voteChangesAllowed}</span>
                            )}
                          </div>
                          <p className="uii-analytics-sub">
                            {labels.statsSummary(poll.total_voters, poll.total_votes)}
                          </p>
                        </div>
                        {isDraft ? (
                          <button
                            type="button"
                            className="uii-button uii-primary"
                            disabled={actionBusy}
                            onClick={() => handlePublish(poll.id)}
                          >
                            {isPublishingThis ? labels.publishingPoll : labels.publishPoll}
                          </button>
                        ) : !isClosed ? (
                          isConfirmingClose ? (
                            <div className="uii-actions" data-uii="polls-admin-close-confirm">
                              <span className="uii-analytics-sub">{labels.closeConfirmPrompt}</span>
                              <button
                                type="button"
                                className="uii-button uii-destructive"
                                disabled={actionBusy}
                                onClick={() => handleClose(poll.id)}
                              >
                                {isClosingThis ? labels.closingPoll : labels.confirmClosePoll}
                              </button>
                              <button
                                type="button"
                                className="uii-button uii-outline"
                                disabled={actionBusy}
                                onClick={() => setConfirmCloseId(null)}
                              >
                                {labels.cancelClosePoll}
                              </button>
                            </div>
                          ) : (
                            <button
                              type="button"
                              className="uii-button uii-outline"
                              disabled={actionBusy}
                              onClick={() => {
                                closeTask.reset()
                                setConfirmCloseId(poll.id)
                              }}
                            >
                              {isClosingThis ? labels.closingPoll : labels.closePoll}
                            </button>
                          )
                        ) : null}
                      </div>

                      <ul className="uii-poll-results">
                        {sortedOptions.map((opt) => {
                          const pct = Math.max(0, Math.min(100, Math.round(opt.voter_share * 100)))
                          return (
                            <li key={opt.id} className="uii-poll-result">
                              <div className="uii-poll-result-head">
                                <span className="uii-poll-result-label">{opt.label}</span>
                                <span className="uii-poll-result-pct">
                                  {opt.vote_count.toLocaleString()} ({pct}%)
                                </span>
                              </div>
                              <div className="uii-poll-bar" aria-hidden="true">
                                <div className="uii-poll-bar-fill" style={{ width: `${pct}%` }} />
                              </div>
                            </li>
                          )
                        })}
                      </ul>
                    </article>
                  )
                })}
              </div>
            )}

            {(pageIndex > 0 || hasMore || polls.length > 0) && !loadError && (
              <div className="uii-admin-pagination" data-uii="polls-admin-pagination">
                <p className="uii-analytics-sub">{labels.pageSummary(pageIndex + 1, polls.length)}</p>
                <div className="uii-analytics-controls">
                  <label className="uii-admin-per-page">
                    <span className="uii-analytics-sub">{labels.perPage}</span>
                    <select
                      className="uii-select uii-select-sm"
                      aria-label={labels.perPage}
                      value={String(pageSize)}
                      onChange={(e) => {
                        setPageSize(Number(e.target.value))
                        setCursorStack([undefined])
                      }}
                    >
                      {pageSizeOptions.map((size) => (
                        <option key={size} value={String(size)}>
                          {size}
                        </option>
                      ))}
                    </select>
                  </label>
                  <div className="uii-filters">
                    <button
                      type="button"
                      className="uii-button uii-outline"
                      aria-label={labels.firstPage}
                      disabled={pageIndex === 0 || loading}
                      onClick={() => setCursorStack([undefined])}
                    >
                      «
                    </button>
                    <button
                      type="button"
                      className="uii-button uii-outline"
                      aria-label={labels.previousPage}
                      disabled={pageIndex === 0 || loading}
                      onClick={() => setCursorStack((prev) => (prev.length > 1 ? prev.slice(0, -1) : prev))}
                    >
                      ‹
                    </button>
                    <button
                      type="button"
                      className="uii-button uii-outline"
                      aria-label={labels.nextPage}
                      disabled={!hasMore || loading}
                      onClick={() => {
                        if (!nextCursor) return
                        setCursorStack((prev) => [...prev, nextCursor])
                      }}
                    >
                      ›
                    </button>
                  </div>
                </div>
              </div>
            )}
          </>
        )}
      </div>
    </section>
  )
}
