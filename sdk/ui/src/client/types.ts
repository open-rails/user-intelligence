/** "" is a notice; the rest are a work item's workflow states. */
export type NotificationStatus = "" | "open" | "resolved" | "dismissed"

/** The producer system, scope and ID a notification came from. */
export interface NotificationOrigin {
  system: string
  scope: string
  id: string
}

/** One notification as its recipient sees it (inbox.Notification). */
export interface NotificationItem {
  id: string
  kind: string
  /** The producer's JSON object, holding only what the recipient may see. */
  data: Record<string, unknown>
  origin: NotificationOrigin
  severity: string
  status: NotificationStatus
  action_requested: boolean
  created_at: string
  updated_at: string
  read_at: string | null
  dismissed_at: string | null
  resolved_at: string | null
  /** Changes with every change to the item: the version a host's action names. */
  revision: number
}

/** A newest-first page; next_cursor is "" and has_more is false at the end. */
export interface NotificationPage {
  items: NotificationItem[]
  next_cursor: string
  has_more: boolean
}

export interface NotificationListOptions {
  /** 1-100; the server's default is 20. */
  limit?: number
  cursor?: string
  unread?: boolean
  /** The archive instead of the inbox. */
  dismissed?: boolean
}

/** The longest answer the server records, in characters. */
export const FEEDBACK_MAX_LENGTH = 5000

/** What an answer is about: an object in another system, such as an OpenRails subscription. */
export interface FeedbackSubject {
  system: string
  type: string
  id: string
}

export interface FeedbackInput {
  /** What asked, such as "cancellation": a-z, 0-9, "-" and "_". */
  prompt: string
  /** The user's claim, kept as context; nothing checks it. */
  subject?: FeedbackSubject | null
  /** 1 to FEEDBACK_MAX_LENGTH characters; the server trims it. */
  text: string
}

/** One recorded answer as its author sees it (inbox.Answer). */
export interface FeedbackAnswer {
  id: string
  prompt: string
  subject: FeedbackSubject | null
  text: string
  created_at: string
}
