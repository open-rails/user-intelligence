export { createInboxClient, type InboxClient, type InboxClientOptions } from "./client.js"
export { InboxError, readInboxError, toInboxError, type InboxErrorCode } from "./errors.js"
export { FEEDBACK_MAX_LENGTH } from "./types.js"
export type {
  FeedbackAnswer,
  FeedbackInput,
  FeedbackSubject,
  NotificationItem,
  NotificationListOptions,
  NotificationOrigin,
  NotificationPage,
  NotificationStatus,
} from "./types.js"
