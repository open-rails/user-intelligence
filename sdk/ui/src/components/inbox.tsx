import { useEffect, useId, useRef, useState } from "react"
import type { NotificationItem } from "../client/types.js"
import type { InboxMessages } from "../messages.js"
import { rootProps } from "../appearance.js"
import { useNotificationInbox } from "../react/inbox.js"
import { useTask } from "../react/task.js"
import { RefreshIcon, relativeTime, useMessages, type NotificationInboxProps } from "./shared.js"

const FILTERS = ["all", "unread", "archived"] as const

/** The user's inbox: cursor pages, a filter, and read and archive state of its own. */
export function NotificationInbox({
  client,
  renderItem,
  renderActions,
  pageSize,
  initialFilter = "all",
  onSignIn,
  onError,
  appearance,
  messages,
  className,
}: NotificationInboxProps) {
  const t = useMessages(messages)
  const heading = useId()
  const [filter, setFilter] = useState(initialFilter)
  const inbox = useNotificationInbox(client, { pageSize, unread: filter === "unread", dismissed: filter === "archived" })
  const filterButton = useRef<HTMLButtonElement>(null)
  const onErrorRef = useRef(onError)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])
  useEffect(() => {
    if (inbox.error) onErrorRef.current?.(inbox.error)
  }, [inbox.error])

  return (
    <section {...rootProps(appearance, className)} data-uii="notification-inbox" aria-labelledby={heading}>
      <header className="uii-header">
        <h2 id={heading} className="uii-title">
          {t.title}
        </h2>
        {!inbox.signedOut && (
          <button type="button" className="uii-button uii-icon" aria-label={t.refresh} disabled={inbox.loading} onClick={inbox.reload}>
            <RefreshIcon />
          </button>
        )}
      </header>
      {inbox.signedOut ? (
        <div className="uii-signed-out">
          <p>{t.signInHint}</p>
          {onSignIn && (
            <button type="button" className="uii-button uii-outline" onClick={onSignIn}>
              {t.signIn}
            </button>
          )}
        </div>
      ) : (
        <>
          <div className="uii-filters" role="group" aria-label={t.filter}>
            {FILTERS.map((value) => (
              <button
                type="button"
                key={value}
                ref={filter === value ? filterButton : undefined}
                className="uii-button"
                aria-pressed={filter === value}
                onClick={() => setFilter(value)}
              >
                {t[value]}
              </button>
            ))}
          </div>
          {inbox.error && (
            <div className="uii-failed">
              <p role="alert">{t.loadFailed}</p>
              <button type="button" className="uii-button uii-outline" onClick={inbox.reload}>
                {t.tryAgain}
              </button>
            </div>
          )}
          {inbox.loading && !inbox.items.length ? (
            <div role="status" aria-label={t.loading} className="uii-loading">
              <span className="uii-spinner" aria-hidden="true" />
            </div>
          ) : !inbox.items.length && !inbox.error ? (
            <p role="status" className="uii-empty">
              {filter === "unread" ? t.emptyUnread : t.empty}
            </p>
          ) : (
            <ul className="uii-list" aria-busy={inbox.loading}>
              {inbox.items.map((item) => (
                <Row
                  key={item.id}
                  item={item}
                  t={t}
                  renderItem={renderItem}
                  renderActions={renderActions}
                  onError={onError}
                  onRead={async (read) => {
                    const changed = await inbox.setRead(item.id, read)
                    if (filter === "unread" && read) filterButton.current?.focus()
                    return changed
                  }}
                  onDismiss={async (dismissed) => {
                    const changed = await inbox.setDismissed(item.id, dismissed)
                    filterButton.current?.focus()
                    return changed
                  }}
                />
              ))}
            </ul>
          )}
          {inbox.hasMore && (
            <button type="button" className="uii-button uii-outline" disabled={inbox.loadingMore || inbox.loading} onClick={() => void inbox.loadMore()}>
              {inbox.loadingMore ? t.loading : t.loadMore}
            </button>
          )}
        </>
      )}
    </section>
  )
}

function Row({
  item,
  t,
  renderItem,
  renderActions,
  onError,
  onRead,
  onDismiss,
}: Pick<NotificationInboxProps, "renderItem" | "renderActions" | "onError"> & {
  item: NotificationItem
  t: InboxMessages
  onRead: (read: boolean) => Promise<NotificationItem>
  onDismiss: (dismissed: boolean) => Promise<NotificationItem>
}) {
  const read = useTask()
  const dismiss = useTask()
  const error = read.error ?? dismiss.error
  const onErrorRef = useRef(onError)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])
  useEffect(() => {
    if (error) onErrorRef.current?.(error)
  }, [error])
  const label = useId()
  const status = item.status === "open" ? t.open : item.status === "resolved" ? t.resolved : item.status === "dismissed" ? t.dismissed : undefined
  return (
    <li className="uii-item" data-uii="notification-item" data-unread={!item.read_at}>
      <div className="uii-meta">
        {!item.read_at && <span className="uii-badge">{t.unread}</span>}
        {status && (
          <span className="uii-badge" data-status={item.status}>
            {status}
          </span>
        )}
        <time dateTime={item.created_at} title={new Date(item.created_at).toLocaleString()}>
          {relativeTime(item.created_at)}
        </time>
      </div>
      <div id={label} className="uii-body">
        {renderItem?.(item) ?? <Message item={item} t={t} />}
      </div>
      <div className="uii-actions">
        {renderActions?.(item)}
        <button
          type="button"
          className="uii-button"
          aria-describedby={label}
          disabled={read.busy || dismiss.busy}
          onClick={() => void read.run(() => onRead(!item.read_at))}
        >
          {item.read_at ? t.markUnread : t.markRead}
        </button>
        <button
          type="button"
          className="uii-button"
          aria-describedby={label}
          disabled={read.busy || dismiss.busy}
          onClick={() => void dismiss.run(() => onDismiss(!item.dismissed_at))}
        >
          {item.dismissed_at ? t.restore : t.dismiss}
        </button>
      </div>
      {error && (
        <p role="alert" className="uii-error">
          {error.code === "not_found" ? t.gone : t.actionFailed}
        </p>
      )}
    </li>
  )
}

function text(v: unknown): string | null {
  return typeof v === "string" && v.trim() ? v : null
}

function safeLink(raw: unknown): { href: string; label: string } | null {
  let rawUrl: string | null = null
  let rawLabel: string | null = null
  if (typeof raw === "string") {
    rawUrl = text(raw)
  } else if (raw && typeof raw === "object" && !Array.isArray(raw)) {
    const record = raw as Record<string, unknown>
    rawUrl = text(record.url)
    rawLabel = text(record.label)
  }
  if (!rawUrl) return null
  try {
    const parsed = new URL(rawUrl.trim())
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return null
    return { href: parsed.href, label: rawLabel ?? parsed.href }
  } catch {
    return null
  }
}

// The default content: data.title, data.body (or legacy data.message), and a
// safe http(s) data.link when present.
function Message({ item, t }: { item: NotificationItem; t: InboxMessages }) {
  const data = item.data && typeof item.data === "object" && !Array.isArray(item.data) ? item.data : {}
  const title = text(data.title)
  const body = text(data.body) ?? text(data.message)
  const link = safeLink(data.link)
  return (
    <div className="uii-message">
      {title && <p className="uii-message-title">{title}</p>}
      {body ? <p>{body}</p> : !title && !link && <p>{t.newNotice}</p>}
      {link && (
        <p>
          <a className="uii-message-link" href={link.href} rel="noopener noreferrer">
            {link.label}
          </a>
        </p>
      )}
    </div>
  )
}
