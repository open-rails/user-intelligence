import type { ReactNode } from "react"
import type { InboxAppearance } from "../appearance.js"
import type { InboxClient } from "../client/client.js"
import type { InboxError } from "../client/errors.js"
import type { NotificationItem } from "../client/types.js"
import { en, type InboxMessages } from "../messages.js"

export interface NotificationInboxProps {
  /** The signed-in user's client (createInboxClient). */
  client: InboxClient
  /** Content for known kinds; null or undefined uses the plain default. */
  renderItem?: (item: NotificationItem) => ReactNode
  /** Domain actions or links; the inbox itself never runs a source's workflow. */
  renderActions?: (item: NotificationItem) => ReactNode
  pageSize?: number
  initialFilter?: "all" | "unread" | "archived"
  /** Shown as a button beside the sign-in hint when the server answers 401. */
  onSignIn?: () => void
  onError?: (error: InboxError) => void
  appearance?: InboxAppearance
  /** Any messages over the built-in English (or a locale's bundle). */
  messages?: Partial<InboxMessages>
  className?: string
}

export function useMessages(messages: Partial<InboxMessages> | undefined): InboxMessages {
  return messages ? { ...en, ...messages } : en
}

const UNITS: [Intl.RelativeTimeFormatUnit, number][] = [
  ["year", 31_536_000],
  ["month", 2_592_000],
  ["week", 604_800],
  ["day", 86_400],
  ["hour", 3_600],
  ["minute", 60],
]

// In the page's language, or the browser's.
export function relativeTime(iso: string, now = Date.now()): string {
  const ms = new Date(iso).getTime()
  if (Number.isNaN(ms)) return iso
  const locale = typeof document !== "undefined" ? document.documentElement.lang || undefined : undefined
  let fmt: Intl.RelativeTimeFormat
  try {
    fmt = new Intl.RelativeTimeFormat(locale, { numeric: "auto" })
  } catch {
    fmt = new Intl.RelativeTimeFormat("en", { numeric: "auto" })
  }
  const diff = (ms - now) / 1000
  for (const [unit, secs] of UNITS) {
    if (Math.abs(diff) >= secs) return fmt.format(Math.round(diff / secs), unit)
  }
  return fmt.format(0, "second")
}

export function BellIcon() {
  return (
    <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9" />
      <path d="M10.3 21a1.94 1.94 0 0 0 3.4 0" />
    </svg>
  )
}

export function RefreshIcon() {
  return (
    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d="M21 12a9 9 0 0 1-15.5 6.2L3 16" />
      <path d="M3 21v-5h5" />
      <path d="M3 12a9 9 0 0 1 15.5-6.2L21 8" />
      <path d="M21 3v5h-5" />
    </svg>
  )
}
