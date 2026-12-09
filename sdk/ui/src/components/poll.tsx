import { useEffect, useId, useMemo, useRef, useState } from "react"
import { rootProps, type InboxAppearance } from "../appearance.js"
import { toInboxError, type InboxError } from "../client/errors.js"
import type { PollQuestion, PollsClient } from "../polls.js"
import { useTask } from "../react/task.js"

export interface PollLabels {
  /** Hint shown on multi-select polls (max_choices > 1). */
  chooseUpTo: (maxChoices: number, selectedCount: number) => string
  /** Submit button label on initial vote. */
  submit: string
  /** Submit button label while submitting. */
  submitting: string
  /** Submit button label when updating an existing vote. */
  updateVote: string
  /** Button label shown on results view when allow_vote_change is true. */
  changeVote: string
  /** Button label to cancel editing an existing vote. */
  cancel: string
  /** Badge shown when the poll is closed. */
  closed: string
  /** Total voters footer label. */
  voters: (count: number) => string
  /** Loading text when fetching by questionId. */
  loading: string
  /** Error messages. */
  loadFailed: string
  alreadyVoted: string
  pollClosed: string
  tooManyChoices: string
  voteFailed: string
}

const DEFAULT_LABELS: PollLabels = {
  chooseUpTo: (max, selected) => `Choose up to ${max} (${selected}/${max})`,
  submit: "Vote",
  submitting: "Voting…",
  updateVote: "Update vote",
  changeVote: "Change vote",
  cancel: "Cancel",
  closed: "Closed",
  voters: (count) => (count === 1 ? "1 voter" : `${count} voters`),
  loading: "Loading poll…",
  loadFailed: "Poll could not be loaded.",
  alreadyVoted: "You have already voted in this poll.",
  pollClosed: "This poll is closed.",
  tooManyChoices: "Too many options selected.",
  voteFailed: "Your vote could not be submitted. Try again.",
}

export interface PollProps {
  /** Polls client created via createPollsClient. */
  client: PollsClient
  /** Initial or server-rendered poll question. Either question or questionId must be provided. */
  question?: PollQuestion
  /** Loads the poll question via client.getQuestion(questionId) when question is omitted. */
  questionId?: string
  /** Called with the updated question after a vote succeeds. */
  onVoted?: (question: PollQuestion) => void
  /** Called when loading or voting fails. */
  onError?: (error: InboxError) => void
  appearance?: InboxAppearance
  labels?: Partial<PollLabels>
  className?: string
}

function isPollOpen(q: PollQuestion): boolean {
  if (!q.is_active) return false
  const now = Date.now()
  const liveAt = Date.parse(q.live_at)
  if (!Number.isNaN(liveAt) && now < liveAt) return false
  if (q.closes_at) {
    const closesAt = Date.parse(q.closes_at)
    if (!Number.isNaN(closesAt) && now >= closesAt) return false
  }
  return true
}

function formatError(err: InboxError, labels: PollLabels): string {
  switch (err.code) {
    case "already_voted":
      return labels.alreadyVoted
    case "poll_closed":
      return labels.pollClosed
    case "too_many_choices":
      return labels.tooManyChoices
    default:
      return labels.voteFailed
  }
}

/**
 * Single-select (radio) and multi-select (checkbox) poll component.
 * Shows horizontal percentage bars (% of unique voters) after voting or once
 * closed, with an optional "Change vote" action when allow_vote_change is true.
 */
export function Poll({ client, question: initialQuestion, questionId, onVoted, onError, appearance, labels: customLabels, className }: PollProps) {
  const t = useMemo(() => ({ ...DEFAULT_LABELS, ...customLabels }), [customLabels])
  const groupName = useId()
  const alertId = useId()

  const [question, setQuestion] = useState<PollQuestion | null>(initialQuestion ?? null)
  const [loading, setLoading] = useState(!initialQuestion && Boolean(questionId))
  const [loadError, setLoadError] = useState<InboxError | null>(null)
  const [selected, setSelected] = useState<string[]>(() => initialQuestion?.viewer_choices ?? [])
  const [editing, setEditing] = useState(false)
  const submitTask = useTask()
  const { reset: resetSubmit } = submitTask
  const onErrorRef = useRef(onError)
  const onVotedRef = useRef(onVoted)
  const voteControllerRef = useRef<AbortController | null>(null)
  const activeQuestionIdRef = useRef<string | null>(initialQuestion?.id ?? questionId ?? null)

  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])

  useEffect(() => {
    onVotedRef.current = onVoted
  }, [onVoted])

  useEffect(() => {
    return () => {
      voteControllerRef.current?.abort()
    }
  }, [])

  useEffect(() => {
    if (initialQuestion) {
      voteControllerRef.current?.abort()
      voteControllerRef.current = null
      activeQuestionIdRef.current = initialQuestion.id
      resetSubmit()
      setQuestion(initialQuestion)
      setSelected(initialQuestion.viewer_choices)
      setEditing(false)
      setLoading(false)
      setLoadError(null)
    }
  }, [initialQuestion, resetSubmit])

  useEffect(() => {
    if (initialQuestion || !questionId) return
    voteControllerRef.current?.abort()
    voteControllerRef.current = null
    activeQuestionIdRef.current = questionId
    resetSubmit()
    const controller = new AbortController()
    setLoading(true)
    setLoadError(null)
    void client
      .getQuestion(questionId, controller.signal)
      .then((loaded) => {
        if (controller.signal.aborted) return
        activeQuestionIdRef.current = loaded.id
        setQuestion(loaded)
        setSelected(loaded.viewer_choices)
        setEditing(false)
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
  }, [client, initialQuestion, questionId, resetSubmit])

  useEffect(() => {
    if (submitTask.error) onErrorRef.current?.(submitTask.error)
  }, [submitTask.error])

  const root = rootProps(appearance, className ? `uii-poll ${className}` : "uii-poll")

  if (loading) {
    return (
      <section {...root} data-uii="poll" aria-busy="true">
        <div className="uii-loading">
          <span className="uii-spinner" aria-hidden="true" />
          <span className="uii-sr-only">{t.loading}</span>
        </div>
      </section>
    )
  }

  if (loadError || !question) {
    return (
      <section {...root} data-uii="poll">
        <p role="alert" className="uii-error">
          {t.loadFailed}
        </p>
      </section>
    )
  }

  const open = isPollOpen(question)
  const hasVoted = question.viewer_choices.length > 0
  const showResults = !open || (hasVoted && !editing)
  const multi = question.max_choices > 1
  const viewerChoiceSet = new Set(question.viewer_choices)

  const toggleOption = (optionId: string) => {
    if (!multi) {
      setSelected([optionId])
      return
    }
    setSelected((prev) => {
      if (prev.includes(optionId)) {
        return prev.filter((id) => id !== optionId)
      }
      if (prev.length >= question.max_choices) {
        return prev
      }
      return [...prev, optionId]
    })
  }

  if (showResults) {
    return (
      <section {...root} data-uii="poll" data-state={open ? "voted" : "closed"}>
        <div className="uii-poll-header">
          <h2 className="uii-title uii-poll-question">{question.question}</h2>
          {!open && <span className="uii-badge">{t.closed}</span>}
        </div>
        <ul className="uii-poll-results">
          {question.options.map((opt) => {
            const pct = Math.max(0, Math.min(100, Math.round(opt.voter_share * 100)))
            const chosen = viewerChoiceSet.has(opt.id)
            return (
              <li key={opt.id} className="uii-poll-result" data-selected={chosen ? "true" : "false"}>
                <div className="uii-poll-result-head">
                  <span className="uii-poll-result-label">
                    {opt.label}
                    {chosen && (
                      <span className="uii-poll-check" aria-hidden="true">
                        {" "}
                        ✓
                      </span>
                    )}
                  </span>
                  <span className="uii-poll-result-pct">{pct}%</span>
                </div>
                <div className="uii-poll-bar" aria-hidden="true">
                  <div className="uii-poll-bar-fill" style={{ width: `${pct}%` }} />
                </div>
              </li>
            )
          })}
        </ul>
        <div className="uii-poll-footer">
          <span className="uii-poll-voters">{t.voters(question.total_voters)}</span>
          {open && question.allow_vote_change && (
            <button
              type="button"
              className="uii-button uii-outline"
              onClick={() => {
                setSelected(question.viewer_choices)
                setEditing(true)
              }}
            >
              {t.changeVote}
            </button>
          )}
        </div>
      </section>
    )
  }

  const atLimit = multi && selected.length >= question.max_choices

  return (
    <form
      {...root}
      data-uii="poll"
      data-state="voting"
      aria-busy={submitTask.busy}
      onSubmit={(event) => {
        event.preventDefault()
        if (selected.length === 0 || submitTask.busy) return
        const targetQuestionId = question.id
        const choices = [...selected]
        const controller = new AbortController()
        voteControllerRef.current?.abort()
        voteControllerRef.current = controller
        void submitTask.run(async () => {
          try {
            const updated = await client.vote(targetQuestionId, choices, controller.signal)
            if (controller.signal.aborted || activeQuestionIdRef.current !== targetQuestionId) return
            setQuestion(updated)
            setSelected(updated.viewer_choices)
            setEditing(false)
            onVotedRef.current?.(updated)
          } catch (err) {
            if (controller.signal.aborted || activeQuestionIdRef.current !== targetQuestionId) return
            throw err
          } finally {
            if (voteControllerRef.current === controller) {
              voteControllerRef.current = null
            }
          }
        })
      }}
    >
      <div className="uii-poll-header">
        <h2 className="uii-title uii-poll-question">{question.question}</h2>
        {multi && <p className="uii-poll-hint">{t.chooseUpTo(question.max_choices, selected.length)}</p>}
      </div>
      <div className="uii-poll-options" role={multi ? "group" : "radiogroup"} aria-label={question.question}>
        {question.options.map((opt) => {
          const checked = selected.includes(opt.id)
          const disabled = submitTask.busy || (multi && !checked && atLimit)
          return (
            <label
              key={opt.id}
              className="uii-poll-option"
              data-checked={checked ? "true" : "false"}
              data-disabled={disabled ? "true" : "false"}
            >
              <input
                type={multi ? "checkbox" : "radio"}
                name={groupName}
                value={opt.id}
                checked={checked}
                disabled={disabled}
                className="uii-poll-option-input"
                aria-describedby={submitTask.error ? alertId : undefined}
                onChange={() => toggleOption(opt.id)}
              />
              <span className="uii-poll-option-label">{opt.label}</span>
            </label>
          )
        })}
      </div>
      {submitTask.error && (
        <p id={alertId} role="alert" className="uii-error">
          {formatError(submitTask.error, t)}
        </p>
      )}
      <div className="uii-actions">
        <button type="submit" className="uii-button uii-primary" disabled={selected.length === 0 || submitTask.busy}>
          {submitTask.busy ? t.submitting : editing ? t.updateVote : t.submit}
        </button>
        {editing && (
          <button
            type="button"
            className="uii-button uii-outline"
            disabled={submitTask.busy}
            onClick={() => {
              setSelected(question.viewer_choices)
              setEditing(false)
            }}
          >
            {t.cancel}
          </button>
        )}
      </div>
    </form>
  )
}
