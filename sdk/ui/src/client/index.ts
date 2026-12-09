export { createInboxClient, type InboxClient, type InboxClientOptions } from "./client.js"
export {
  InboxError,
  UserIntelligenceError,
  readInboxError,
  toInboxError,
  type InboxErrorCode,
} from "./errors.js"
export type { BaseClientOptions } from "./headers.js"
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
export {
  DEFAULT_ANONYMOUS_ID_STORAGE_KEY,
  createEventTracker,
  type BatchRejection,
  type EventAttribution,
  type EventBatchResult,
  type EventInput,
  type EventStorage,
  type EventSubject,
  type EventTracker,
  type EventTrackerOptions,
  type IdentifyResult,
  type RecordedEvent,
  type TrackAuthCompletedInput,
  type TrackAuthStartedInput,
  type TrackCTAInput,
  type TrackCheckoutStartedInput,
  type TrackPageViewInput,
} from "../events.js"
export {
  createPollsClient,
  type PollListOptions,
  type PollOption,
  type PollQuestion,
  type PollsClient,
  type PollsClientOptions,
  type PollSubject,
} from "../polls.js"
export {
  createEmailAnalyticsClient,
  type AnalyticsTotals,
  type CategoryAnalytics,
  type DeliveryField,
  type DeliveryLink,
  type DeliveryListOptions,
  type DeliveryPage,
  type DeliveryRecord,
  type DeliveryStatus,
  type EmailAnalyticsChannel,
  type EmailAnalyticsClient,
  type EmailAnalyticsClientOptions,
  type EmailAnalyticsQueryOptions,
  type EmailAnalyticsRange,
  type EmailAnalyticsSummary,
  type EmailAnalyticsTotals,
  type EmailCategoryAnalytics,
  type EmailFailureSummary,
} from "../analytics.js"
