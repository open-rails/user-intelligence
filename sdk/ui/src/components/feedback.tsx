import { useEffect, useId, useRef, useState } from "react"
import { rootProps, type InboxAppearance } from "../appearance.js"
import type { InboxClient } from "../client/client.js"
import type { InboxError } from "../client/errors.js"
import { FEEDBACK_MAX_LENGTH, type FeedbackAnswer, type FeedbackSubject } from "../client/types.js"
import type { InboxMessages } from "../messages.js"
import { useTask } from "../react/task.js"
import { useMessages } from "./shared.js"

export interface FeedbackBoxProps {
  /** The signed-in user's client (createInboxClient). */
  client: InboxClient
  /** What asks, such as "cancellation". */
  prompt: string
  /** What the answer is about; the user's claim, kept as context. */
  subject?: FeedbackSubject | null
  /** Called with the recorded answer. */
  onSubmitted?: (answer: FeedbackAnswer) => void
  onError?: (error: InboxError) => void
  appearance?: InboxAppearance
  /** Any messages over the built-in English; feedbackLabel is the question shown. */
  messages?: Partial<InboxMessages>
  className?: string
}

/**
 * A free-text answer: a labelled textarea and a send button, then thanks in
 * its place. Each send is a new answer; remount it (a new key) to ask again.
 */
export function FeedbackBox({ client, prompt, subject, onSubmitted, onError, appearance, messages, className }: FeedbackBoxProps) {
  const t = useMessages(messages)
  const field = useId()
  const alert = useId()
  const [text, setText] = useState("")
  const [sent, setSent] = useState(false)
  const send = useTask()
  const thanks = useRef<HTMLParagraphElement>(null)
  const onErrorRef = useRef(onError)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])
  useEffect(() => {
    if (send.error) onErrorRef.current?.(send.error)
  }, [send.error])
  // The send button is gone; the thanks take its focus.
  useEffect(() => {
    if (sent) thanks.current?.focus()
  }, [sent])

  const root = rootProps(appearance, className ? `uii-feedback ${className}` : "uii-feedback")
  if (sent) {
    return (
      <div {...root} data-uii="feedback-box">
        <p ref={thanks} tabIndex={-1} role="status">
          {t.feedbackSent}
        </p>
      </div>
    )
  }
  const blank = !text.trim()
  return (
    <form
      {...root}
      data-uii="feedback-box"
      aria-busy={send.busy}
      onSubmit={(event) => {
        event.preventDefault()
        if (blank) return
        void send.run(async () => {
          const answer = await client.submitFeedback({ prompt, subject, text })
          setSent(true)
          onSubmitted?.(answer)
        })
      }}
    >
      <label htmlFor={field} className="uii-label">
        {t.feedbackLabel}
      </label>
      <textarea
        id={field}
        className="uii-textarea"
        rows={4}
        maxLength={FEEDBACK_MAX_LENGTH}
        required
        value={text}
        readOnly={send.busy}
        aria-describedby={send.error ? alert : undefined}
        onChange={(event) => setText(event.target.value)}
      />
      {send.error && (
        <p id={alert} role="alert" className="uii-error">
          {send.error.code === "unauthenticated" ? t.feedbackSignIn : t.feedbackFailed}
        </p>
      )}
      <button type="submit" className="uii-button uii-primary" disabled={blank || send.busy}>
        {send.busy ? t.feedbackSending : t.feedbackSubmit}
      </button>
    </form>
  )
}
