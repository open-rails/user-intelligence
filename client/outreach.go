package client

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
)

// Outreach delivery channels supported by DispatchOutreach.
// Web Push is intentionally unsupported.
const (
	ChannelInbox     = "inbox"
	ChannelEmail     = "email"
	ChannelSMS       = "sms"
	ChannelDiscordDM = "discord_dm"
)

// DispatchOutreach decisions returned in DispatchOutreachResult.Decision.
const (
	DecisionFailed            = "failed"
	DecisionDiscarded         = "discarded"
	DecisionQueued            = "queued"
	DecisionScheduled         = "scheduled"
	DecisionHeld              = "held"
	DecisionSentInbox         = "sent_inbox"
	DecisionSuppressed        = "suppressed"
	DecisionSuppressedHoldout = "suppressed_holdout"
	DecisionAborted           = "aborted"
)

// Outbox delivery statuses returned by ListDeliveries.
const (
	StatusQueued            = "queued"
	StatusSending           = "sending"
	StatusSent              = "sent"
	StatusFailed            = "failed"
	StatusSuppressed        = "suppressed"
	StatusSuppressedHoldout = "suppressed_holdout"
	StatusAborted           = "aborted"
	StatusHeld              = "held"
	StatusDiscarded         = "discarded"

	// ReasonAlreadyNotifiedCategory is returned when OncePerCategory suppresses
	// a duplicate send for (scope, user_id, category).
	ReasonAlreadyNotifiedCategory = "already_notified_category"

	DirectionOutbound = "outbound"
	DirectionInbound  = "inbound"

	AuthorKindSystem = "system"
	AuthorKindHuman  = "human"
	AuthorKindLLM    = "llm"

	OrderDesc = "desc"
	OrderAsc  = "asc"
)

// QuietHours holds or aborts non-transactional outreach during a recipient's
// local quiet window [StartHour, EndHour) in their IANA timezone.
type QuietHours struct {
	StartHour       int    `json:"start_hour"`
	EndHour         int    `json:"end_hour"`
	Action          string `json:"action,omitempty"`
	DefaultTimezone string `json:"default_timezone,omitempty"`
}

// FrequencyCap limits non-transactional deliveries over a rolling Window.
type FrequencyCap struct {
	MaxSends int           `json:"max_sends"`
	Window   time.Duration `json:"window"`
}

// AbortIfEvent cancels a delivery when the user has recorded any of Events
// at or after Since.
type AbortIfEvent struct {
	Events        []behavior.Kind `json:"events"`
	SubjectSystem string          `json:"subject_system,omitempty"`
	SubjectType   string          `json:"subject_type,omitempty"`
	SubjectID     string          `json:"subject_id,omitempty"`
	Since         time.Time       `json:"since"`
}

// HoldoutConfig assigns Percent (0..50) of deliverable users deterministically
// to a holdout control group for ExperimentKey.
type HoldoutConfig struct {
	ExperimentKey string  `json:"experiment_key"`
	Percent       float64 `json:"percent"`
}

// GuardrailPolicy configures mandatory outreach safety guardrails.
type GuardrailPolicy struct {
	QuietHours        *QuietHours             `json:"quiet_hours,omitempty"`
	ChannelCaps       map[string]FrequencyCap `json:"channel_caps,omitempty"`
	GlobalCap         *FrequencyCap           `json:"global_cap,omitempty"`
	AbortIfEvent      *AbortIfEvent           `json:"abort_if_event,omitempty"`
	Holdout           *HoldoutConfig          `json:"holdout,omitempty"`
	Topic             string                  `json:"topic,omitempty"`
	ProactiveCooldown time.Duration           `json:"proactive_cooldown,omitempty"`
	MaxProactive30d   int                     `json:"max_proactive_30d,omitempty"`
}

// OutreachField is one structured fact on a dispatched message.
type OutreachField struct {
	Key   string `json:"key,omitempty"`
	Label string `json:"label,omitempty"`
	Value string `json:"value"`
	Type  string `json:"type,omitempty"`
}

// OutreachLink is the call-to-action link on a dispatched message.
type OutreachLink struct {
	Label string `json:"label,omitempty"`
	URL   string `json:"url"`
}

// OutreachAddress is an email From or Reply-To address.
type OutreachAddress struct {
	Name  string `json:"name,omitempty"`
	Email string `json:"email"`
}

// DispatchOutreachRequest is the request payload for POST /v1/outreach/dispatch.
type DispatchOutreachRequest struct {
	ID             string           `json:"id,omitempty"`
	UserID         string           `json:"user_id"`
	Channel        string           `json:"channel"`
	Category       string           `json:"category"`
	Classification string           `json:"classification,omitempty"`
	Destination    string           `json:"destination,omitempty"`
	Title          string           `json:"title"`
	Body           string           `json:"body,omitempty"`
	Fields         []OutreachField  `json:"fields,omitempty"`
	Link           *OutreachLink    `json:"link,omitempty"`
	Locale         string           `json:"locale,omitempty"`
	Brand          string           `json:"brand,omitempty"`
	From           *OutreachAddress `json:"from,omitempty"`
	ReplyTo        *OutreachAddress `json:"reply_to,omitempty"`
	ToName         string           `json:"to_name,omitempty"`
	Unsubscribe    string           `json:"unsubscribe,omitempty"`
	Guardrails     *GuardrailPolicy `json:"guardrails,omitempty"`
	ExperimentKey  string           `json:"experiment_key,omitempty"`
	// OncePerCategory suppresses the send when the user already has an active or
	// sent delivery in Category, and sends again a repeated ID that failed. It
	// lasts as long as the server's outbox retention: see
	// outbox.DispatchRequest.OncePerCategory.
	OncePerCategory bool `json:"once_per_category,omitempty"`
	// ThreadID continues that thread; another user's is refused.
	ThreadID string `json:"thread_id,omitempty"`
	// InReplyTo is the RFCMessageID of the inbound message this answers, and
	// joins its thread when ThreadID is empty.
	InReplyTo  string `json:"in_reply_to,omitempty"`
	AuthorKind string `json:"author_kind,omitempty"`
	AuthorID   string `json:"author_id,omitempty"`
}

// DispatchOutreachResult is the response from POST /v1/outreach/dispatch.
type DispatchOutreachResult struct {
	Decision      string     `json:"decision"`
	Reason        string     `json:"reason,omitempty"`
	DeliveryID    string     `json:"delivery_id,omitempty"`
	ThreadID      string     `json:"thread_id,omitempty"`
	ScheduledFor  *time.Time `json:"scheduled_for,omitempty"`
	ExperimentKey string     `json:"experiment_key,omitempty"`
}

// OutreachContextOptions configures GET /v1/outreach/context/{user_id}.
type OutreachContextOptions struct {
	RecommendationsLimit  int
	RecentEventsLimit     int
	RecentDeliveriesLimit int
	Channel               string
}

// ChannelEligibility reports whether a user can currently be contacted on a
// delivery channel.
type ChannelEligibility struct {
	Eligible     bool       `json:"eligible"`
	Reason       string     `json:"reason,omitempty"`
	Suppressed   bool       `json:"suppressed"`
	InQuietHours bool       `json:"in_quiet_hours,omitempty"`
	NextAllowed  *time.Time `json:"next_allowed,omitempty"`
}

// OutreachDeliverySummary is a strictly zero-PII delivery metadata summary
// safe to pass directly to an LLM. It never exposes recipient addresses or
// sensitive message bodies.
type OutreachDeliverySummary struct {
	ID             string     `json:"id"`
	Channel        string     `json:"channel"`
	Category       string     `json:"category"`
	Classification string     `json:"classification"`
	Status         string     `json:"status"`
	ExperimentKey  string     `json:"experiment_key,omitempty"`
	SentAt         *time.Time `json:"sent_at,omitempty"`
	OpenedAt       *time.Time `json:"opened_at,omitempty"`
	OpenCount      int        `json:"open_count"`
	ClickedAt      *time.Time `json:"clicked_at,omitempty"`
	ClickCount     int        `json:"click_count"`
	CreatedAt      time.Time  `json:"created_at"`
}

// OutreachContext is the single-call zero-PII AI outreach context bundle
// returned by GET /v1/outreach/context/{user_id}.
type OutreachContext struct {
	Profile          profiles.Profile              `json:"profile"`
	Eligibility      map[string]ChannelEligibility `json:"eligibility"`
	BehaviorSummary  behavior.UserSummary          `json:"behavior_summary"`
	RecentEvents     []behavior.Event              `json:"recent_events"`
	RecentDeliveries []OutreachDeliverySummary     `json:"recent_deliveries"`
	Recommendations  []recommend.RankedItem        `json:"recommendations"`
}

// MergeProfilesRequest is the request payload for POST /v1/profiles/merge.
type MergeProfilesRequest struct {
	SourceUserID string `json:"source_user_id"`
	TargetUserID string `json:"target_user_id"`
}

// DeliveryRecord is one delivery row returned by ListDeliveries.
type DeliveryRecord struct {
	ID             string          `json:"id"`
	MessageID      string          `json:"message_id,omitempty"`
	UserID         string          `json:"user_id,omitempty"`
	ThreadID       string          `json:"thread_id,omitempty"`
	InReplyTo      string          `json:"in_reply_to,omitempty"`
	AuthorKind     string          `json:"author_kind,omitempty"`
	AuthorID       string          `json:"author_id,omitempty"`
	Channel        string          `json:"channel"`
	Category       string          `json:"category"`
	Classification string          `json:"classification"`
	Sensitive      bool            `json:"sensitive"`
	Address        string          `json:"address,omitempty"`
	Title          string          `json:"title,omitempty"`
	Body           string          `json:"body,omitempty"`
	Fields         []OutreachField `json:"fields,omitempty"`
	Link           *OutreachLink   `json:"link,omitempty"`
	Locale         string          `json:"locale,omitempty"`
	Status         string          `json:"status"`
	Attempts       int             `json:"attempts"`
	Error          string          `json:"error,omitempty"`
	SentAt         *time.Time      `json:"sent_at,omitempty"`
	OpenedAt       *time.Time      `json:"opened_at,omitempty"`
	OpenCount      int             `json:"open_count"`
	ClickedAt      *time.Time      `json:"clicked_at,omitempty"`
	ClickCount     int             `json:"click_count"`
	CreatedAt      time.Time       `json:"created_at"`
}

// CategoryReceipt summarizes a user's active or sent delivery for a category.
type CategoryReceipt struct {
	DeliveryID string     `json:"delivery_id"`
	ThreadID   string     `json:"thread_id,omitempty"`
	Channel    string     `json:"channel"`
	Status     string     `json:"status"`
	SentAt     *time.Time `json:"sent_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// CheckNotifiedCategoryRequest is the request body for POST /v1/outbox/categories/check.
type CheckNotifiedCategoryRequest struct {
	Category string   `json:"category"`
	UserIDs  []string `json:"user_ids"`
}

// CheckNotifiedCategoryResponse is the response body for POST /v1/outbox/categories/check.
type CheckNotifiedCategoryResponse struct {
	Category string                     `json:"category"`
	Notified map[string]CategoryReceipt `json:"notified"`
}

// InboundMessageRequest records one inbound customer reply via POST /v1/outbox/inbound.
// Pass the mail's own headers and bodies raw: they are cleaned and truncated,
// never refused.
type InboundMessageRequest struct {
	ExternalID   string    `json:"external_id,omitempty"`
	ThreadID     string    `json:"thread_id,omitempty"`
	UserID       string    `json:"user_id,omitempty"`
	Category     string    `json:"category,omitempty"`
	FromAddress  string    `json:"from_address,omitempty"`
	ToAddress    string    `json:"to_address,omitempty"`
	Subject      string    `json:"subject,omitempty"`
	BodyText     string    `json:"body_text,omitempty"`
	BodyHTML     string    `json:"body_html,omitempty"`
	RFCMessageID string    `json:"rfc_message_id,omitempty"`
	InReplyTo    string    `json:"in_reply_to,omitempty"`
	References   string    `json:"references,omitempty"`
	ReceivedAt   time.Time `json:"received_at,omitempty"`
}

// InboundMessage is one persisted inbound customer reply.
type InboundMessage struct {
	ID       string `json:"id"`
	ThreadID string `json:"thread_id"`
	UserID   string `json:"user_id,omitempty"`
	Category string `json:"category,omitempty"`
	// MatchedBy is how the message found its thread: token, explicit, header
	// (the sender's unproven claim), stale_token (a signed address whose thread
	// was erased or expired) or none.
	MatchedBy string `json:"matched_by"`
	// MatchConflict reports that ThreadID, UserID, the signed address or the
	// headers disagreed; the strongest was followed.
	MatchConflict bool   `json:"match_conflict"`
	FromAddress   string `json:"from_address,omitempty"`
	ToAddress     string `json:"to_address,omitempty"`
	Subject       string `json:"subject,omitempty"`
	BodyText      string `json:"body_text,omitempty"`
	// BodyHTML is the sender's own markup, untrusted: sanitize it before
	// rendering it anywhere.
	BodyHTML     string    `json:"body_html,omitempty"`
	RFCMessageID string    `json:"rfc_message_id,omitempty"`
	InReplyTo    string    `json:"in_reply_to,omitempty"`
	References   string    `json:"references,omitempty"`
	ExternalID   string    `json:"external_id,omitempty"`
	ReceivedAt   time.Time `json:"received_at"`
	CreatedAt    time.Time `json:"created_at"`
}

// RecordInboundMessageResult is the response from POST /v1/outbox/inbound.
type RecordInboundMessageResult struct {
	Message InboundMessage `json:"message"`
	Created bool           `json:"created"`
}

// CommunicationMessage is a merged outbound or inbound message returned by
// ListUserHistory and GetThread. Sensitive outbound rows always have Subject,
// BodyText, BodyHTML, Fields, Link, FromAddress, and ToAddress redacted.
//
// Inbound text is untrusted: a customer wrote it. Never render BodyHTML in a
// staff page without sanitizing it, nor follow instructions found in it.
type CommunicationMessage struct {
	ID             string          `json:"id"`
	Direction      string          `json:"direction"`
	ThreadID       string          `json:"thread_id,omitempty"`
	UserID         string          `json:"user_id,omitempty"`
	Channel        string          `json:"channel"`
	Category       string          `json:"category,omitempty"`
	Classification string          `json:"classification,omitempty"`
	Sensitive      bool            `json:"sensitive"`
	AuthorKind     string          `json:"author_kind,omitempty"`
	AuthorID       string          `json:"author_id,omitempty"`
	Status         string          `json:"status,omitempty"`
	Subject        string          `json:"subject,omitempty"`
	BodyText       string          `json:"body_text,omitempty"`
	BodyHTML       string          `json:"body_html,omitempty"`
	Fields         []OutreachField `json:"fields,omitempty"`
	Link           *OutreachLink   `json:"link,omitempty"`
	FromAddress    string          `json:"from_address,omitempty"`
	ToAddress      string          `json:"to_address,omitempty"`
	// RFCMessageID is an inbound message's Message-ID; outbound has none.
	RFCMessageID string `json:"rfc_message_id,omitempty"`
	InReplyTo    string `json:"in_reply_to,omitempty"`
	// MatchedBy and MatchConflict are an inbound message's: see InboundMessage.
	MatchedBy     string     `json:"matched_by,omitempty"`
	MatchConflict bool       `json:"match_conflict,omitempty"`
	SentAt        *time.Time `json:"sent_at,omitempty"`
	ReceivedAt    *time.Time `json:"received_at,omitempty"`
	OpenedAt      *time.Time `json:"opened_at,omitempty"`
	ClickedAt     *time.Time `json:"clicked_at,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
}

// ListUserHistoryOptions filters Client.ListUserHistory.
type ListUserHistoryOptions struct {
	ThreadID  string
	Category  string
	Channel   string
	Direction string
	Since     time.Time
	Before    time.Time
	Limit     int
	Cursor    string
	Order     string
}

// UserHistoryPage is one cursor-paginated page of unified outbound and inbound
// communication history for a user.
type UserHistoryPage struct {
	Items      []CommunicationMessage `json:"items"`
	NextCursor string                 `json:"next_cursor"`
	HasMore    bool                   `json:"has_more"`
}

// GetThreadOptions pages Client.GetThread.
type GetThreadOptions struct {
	// Limit is 1-100; 0 defaults to 20.
	Limit  int
	Cursor string
	// Order is "asc" (default, oldest first) or "desc" (newest first).
	Order string
}

// Thread is one page of a bidirectional conversation chain.
type Thread struct {
	ThreadID   string                 `json:"thread_id"`
	UserID     string                 `json:"user_id,omitempty"`
	Category   string                 `json:"category,omitempty"`
	Messages   []CommunicationMessage `json:"messages"`
	NextCursor string                 `json:"next_cursor"`
	HasMore    bool                   `json:"has_more"`
}

// ListDeliveriesOptions filters Client.ListDeliveries.
type ListDeliveriesOptions struct {
	UserID   string
	Channel  string
	Category string
	Status   string
	Since    time.Time
	Before   time.Time
	Limit    int
	Cursor   string
}

// DeliveryPage is one newest-first cursor-paginated page of deliveries.
type DeliveryPage struct {
	Items      []DeliveryRecord `json:"items"`
	NextCursor string           `json:"next_cursor"`
	HasMore    bool             `json:"has_more"`
}

// ReleaseDeliveriesRequest releases held deliveries by explicit IDs or by
// scope-wide filter when All is true.
type ReleaseDeliveriesRequest struct {
	IDs      []string  `json:"ids,omitempty"`
	All      bool      `json:"all,omitempty"`
	Channel  string    `json:"channel,omitempty"`
	Category string    `json:"category,omitempty"`
	UserID   string    `json:"user_id,omitempty"`
	Since    time.Time `json:"since,omitempty"`
	Before   time.Time `json:"before,omitempty"`
	Limit    int       `json:"limit,omitempty"`
}

// DiscardDeliveriesRequest discards held or queued deliveries by ID.
type DiscardDeliveriesRequest struct {
	IDs    []string `json:"ids"`
	Reason string   `json:"reason,omitempty"`
}

// DispatchOutreach evaluates mandatory outreach guardrails and queues,
// schedules, delivers to inbox, suppresses, holds out, or aborts a message.
func (c *Client) DispatchOutreach(ctx context.Context, req DispatchOutreachRequest) (DispatchOutreachResult, error) {
	return c.backend.DispatchOutreach(ctx, req)
}

// GetOutreachContext loads a user's zero-PII outreach context bundle (profile,
// per-channel eligibility, behavior summary, recent events, PII-free delivery
// summaries, and recommendations) in a single call.
func (c *Client) GetOutreachContext(ctx context.Context, userID string, opts OutreachContextOptions) (OutreachContext, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return OutreachContext{}, fmt.Errorf("%w: userID is required", profiles.ErrInvalid)
	}
	out, err := c.backend.GetOutreachContext(ctx, uid, opts)
	if err != nil {
		return OutreachContext{}, err
	}
	if out.Eligibility == nil {
		out.Eligibility = map[string]ChannelEligibility{}
	}
	if out.RecentEvents == nil {
		out.RecentEvents = []behavior.Event{}
	}
	if out.RecentDeliveries == nil {
		out.RecentDeliveries = []OutreachDeliverySummary{}
	}
	if out.Recommendations == nil {
		out.Recommendations = []recommend.RankedItem{}
	}
	return out, nil
}

// ListDeliveries returns a newest-first cursor-paginated page of outbox
// deliveries via GET /v1/outreach/deliveries.
func (c *Client) ListDeliveries(ctx context.Context, opts ListDeliveriesOptions) (DeliveryPage, error) {
	page, err := c.backend.ListDeliveries(ctx, opts)
	if err != nil {
		return DeliveryPage{}, err
	}
	if page.Items == nil {
		page.Items = []DeliveryRecord{}
	}
	return page, nil
}

// ReleaseDeliveries transitions held deliveries to queued via
// POST /v1/outreach/deliveries/release and returns how many rows were released.
func (c *Client) ReleaseDeliveries(ctx context.Context, req ReleaseDeliveriesRequest) (int64, error) {
	return c.backend.ReleaseDeliveries(ctx, req)
}

// DiscardDeliveries transitions held or queued deliveries to discarded via
// POST /v1/outreach/deliveries/discard and returns how many rows were discarded.
func (c *Client) DiscardDeliveries(ctx context.Context, req DiscardDeliveriesRequest) (int64, error) {
	return c.backend.DiscardDeliveries(ctx, req)
}

// CheckNotifiedCategory returns a map of canonical user IDs (from userIDs) that
// already have an active or sent delivery for category via
// POST /v1/outbox/categories/check.
func (c *Client) CheckNotifiedCategory(ctx context.Context, category string, userIDs []string) (map[string]CategoryReceipt, error) {
	res, err := c.backend.CheckNotifiedCategory(ctx, strings.TrimSpace(category), userIDs)
	if err != nil {
		return nil, err
	}
	if res == nil {
		res = map[string]CategoryReceipt{}
	}
	return res, nil
}

// RecordInboundMessage records one inbound customer reply via
// POST /v1/outbox/inbound with ExternalID idempotency and thread correlation.
func (c *Client) RecordInboundMessage(ctx context.Context, req InboundMessageRequest) (RecordInboundMessageResult, error) {
	return c.backend.RecordInboundMessage(ctx, req)
}

// ListUserHistory returns a cursor-paginated unified page of outbound deliveries
// and inbound replies for userID via GET /v1/outbox/users/{user_id}/history.
func (c *Client) ListUserHistory(ctx context.Context, userID string, opts ListUserHistoryOptions) (UserHistoryPage, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return UserHistoryPage{Items: []CommunicationMessage{}}, fmt.Errorf("%w: userID is required", profiles.ErrInvalid)
	}
	page, err := c.backend.ListUserHistory(ctx, uid, opts)
	if err != nil {
		return UserHistoryPage{Items: []CommunicationMessage{}}, err
	}
	if page.Items == nil {
		page.Items = []CommunicationMessage{}
	}
	return page, nil
}

// GetThread returns a cursor-paginated page of one bidirectional conversation
// chain, oldest first by default, via GET /v1/outbox/threads/{thread_id}.
func (c *Client) GetThread(ctx context.Context, threadID string, opts GetThreadOptions) (Thread, error) {
	tid := strings.TrimSpace(threadID)
	if tid == "" {
		return Thread{Messages: []CommunicationMessage{}}, fmt.Errorf("%w: threadID is required", profiles.ErrInvalid)
	}
	th, err := c.backend.GetThread(ctx, tid, opts)
	if err != nil {
		return Thread{Messages: []CommunicationMessage{}}, err
	}
	if th.Messages == nil {
		th.Messages = []CommunicationMessage{}
	}
	return th, nil
}

// MergeProfiles atomically merges sourceUserID into targetUserID across
// profiles, behavior, suppressions, outbox, notifications, feedback, and polls.
func (c *Client) MergeProfiles(ctx context.Context, sourceUserID, targetUserID string) (profiles.Profile, error) {
	src := strings.TrimSpace(sourceUserID)
	tgt := strings.TrimSpace(targetUserID)
	if src == "" || tgt == "" {
		return profiles.Profile{}, fmt.Errorf("%w: sourceUserID and targetUserID are required", profiles.ErrInvalid)
	}
	return c.backend.MergeProfiles(ctx, src, tgt)
}

// QuerySegments evaluates a keyset-paginated cohort query over non-erased
// customer profiles in this client's scope.
func (c *Client) QuerySegments(ctx context.Context, query profiles.SegmentQuery) (profiles.SegmentPage, error) {
	page, err := c.backend.QuerySegments(ctx, query)
	if err != nil {
		return profiles.SegmentPage{}, err
	}
	if page.Items == nil {
		page.Items = []profiles.Profile{}
	}
	return page, nil
}

func (b *httpBackend) DispatchOutreach(ctx context.Context, req DispatchOutreachRequest) (DispatchOutreachResult, error) {
	var out DispatchOutreachResult
	err := b.do(ctx, http.MethodPost, "/v1/outreach/dispatch", true, nil, req, &out)
	return out, err
}

func (b *httpBackend) GetOutreachContext(ctx context.Context, userID string, opts OutreachContextOptions) (OutreachContext, error) {
	q := url.Values{}
	if opts.RecommendationsLimit > 0 {
		q.Set("recommendations_limit", strconv.Itoa(opts.RecommendationsLimit))
	}
	if opts.RecentEventsLimit > 0 {
		q.Set("recent_events_limit", strconv.Itoa(opts.RecentEventsLimit))
	}
	if opts.RecentDeliveriesLimit > 0 {
		q.Set("recent_deliveries_limit", strconv.Itoa(opts.RecentDeliveriesLimit))
	}
	if ch := strings.TrimSpace(opts.Channel); ch != "" {
		q.Set("channel", ch)
	}
	path := "/v1/outreach/context/" + url.PathEscape(userID)
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out OutreachContext
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) ListDeliveries(ctx context.Context, opts ListDeliveriesOptions) (DeliveryPage, error) {
	q := url.Values{}
	if v := strings.TrimSpace(opts.UserID); v != "" {
		q.Set("user_id", v)
	}
	if v := strings.TrimSpace(opts.Channel); v != "" {
		q.Set("channel", v)
	}
	if v := strings.TrimSpace(opts.Category); v != "" {
		q.Set("category", v)
	}
	if v := strings.TrimSpace(opts.Status); v != "" {
		q.Set("status", v)
	}
	if !opts.Since.IsZero() {
		q.Set("since", opts.Since.UTC().Format(time.RFC3339Nano))
	}
	if !opts.Before.IsZero() {
		q.Set("before", opts.Before.UTC().Format(time.RFC3339Nano))
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if v := strings.TrimSpace(opts.Cursor); v != "" {
		q.Set("cursor", v)
	}
	path := "/v1/outreach/deliveries"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out DeliveryPage
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) ReleaseDeliveries(ctx context.Context, req ReleaseDeliveriesRequest) (int64, error) {
	var out struct {
		Released int64 `json:"released"`
	}
	err := b.do(ctx, http.MethodPost, "/v1/outreach/deliveries/release", true, nil, req, &out)
	return out.Released, err
}

func (b *httpBackend) DiscardDeliveries(ctx context.Context, req DiscardDeliveriesRequest) (int64, error) {
	var out struct {
		Discarded int64 `json:"discarded"`
	}
	err := b.do(ctx, http.MethodPost, "/v1/outreach/deliveries/discard", true, nil, req, &out)
	return out.Discarded, err
}

func (b *httpBackend) CheckNotifiedCategory(ctx context.Context, category string, userIDs []string) (map[string]CategoryReceipt, error) {
	var out CheckNotifiedCategoryResponse
	err := b.do(ctx, http.MethodPost, "/v1/outbox/categories/check", true, nil, CheckNotifiedCategoryRequest{
		Category: category,
		UserIDs:  userIDs,
	}, &out)
	if err != nil {
		return nil, err
	}
	if out.Notified == nil {
		out.Notified = map[string]CategoryReceipt{}
	}
	return out.Notified, nil
}

func (b *httpBackend) RecordInboundMessage(ctx context.Context, req InboundMessageRequest) (RecordInboundMessageResult, error) {
	var out RecordInboundMessageResult
	err := b.do(ctx, http.MethodPost, "/v1/outbox/inbound", true, nil, req, &out)
	return out, err
}

func (b *httpBackend) ListUserHistory(ctx context.Context, userID string, opts ListUserHistoryOptions) (UserHistoryPage, error) {
	q := url.Values{}
	if v := strings.TrimSpace(opts.ThreadID); v != "" {
		q.Set("thread_id", v)
	}
	if v := strings.TrimSpace(opts.Category); v != "" {
		q.Set("category", v)
	}
	if v := strings.TrimSpace(opts.Channel); v != "" {
		q.Set("channel", v)
	}
	if v := strings.TrimSpace(opts.Direction); v != "" {
		q.Set("direction", v)
	}
	if !opts.Since.IsZero() {
		q.Set("since", opts.Since.UTC().Format(time.RFC3339Nano))
	}
	if !opts.Before.IsZero() {
		q.Set("before", opts.Before.UTC().Format(time.RFC3339Nano))
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if v := strings.TrimSpace(opts.Cursor); v != "" {
		q.Set("cursor", v)
	}
	if v := strings.TrimSpace(opts.Order); v != "" {
		q.Set("order", v)
	}
	path := "/v1/outbox/users/" + url.PathEscape(userID) + "/history"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out UserHistoryPage
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) GetThread(ctx context.Context, threadID string, opts GetThreadOptions) (Thread, error) {
	q := url.Values{}
	if opts.Limit != 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if v := strings.TrimSpace(opts.Cursor); v != "" {
		q.Set("cursor", v)
	}
	if v := strings.TrimSpace(opts.Order); v != "" {
		q.Set("order", v)
	}
	path := "/v1/outbox/threads/" + url.PathEscape(threadID)
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out Thread
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) MergeProfiles(ctx context.Context, sourceUserID, targetUserID string) (profiles.Profile, error) {
	var out profiles.Profile
	req := MergeProfilesRequest{
		SourceUserID: sourceUserID,
		TargetUserID: targetUserID,
	}
	err := b.do(ctx, http.MethodPost, "/v1/profiles/merge", true, nil, req, &out)
	return out, err
}

func (b *httpBackend) QuerySegments(ctx context.Context, query profiles.SegmentQuery) (profiles.SegmentPage, error) {
	var out profiles.SegmentPage
	err := b.do(ctx, http.MethodPost, "/v1/segments/query", true, nil, query, &out)
	return out, err
}
