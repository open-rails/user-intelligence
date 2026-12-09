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
  createJourneyTracker,
  type JourneyAttribution,
  type JourneyEventKind,
  type JourneyStorage,
  type JourneyTracker,
  type JourneyTrackerOptions,
  type TrackAuthCompletedInput,
  type TrackAuthStartedInput,
  type TrackCTAInput,
  type TrackPageViewInput,
} from "../journey.js"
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
export {
  createBehaviorClient,
  type BehaviorClient,
  type BehaviorClientOptions,
  type BehaviorEventInput,
  type BehaviorRecordResult,
  type BehaviorSubject,
} from "../behavior.js"
