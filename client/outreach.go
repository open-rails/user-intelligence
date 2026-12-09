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
	DecisionQueued            = "queued"
	DecisionScheduled         = "scheduled"
	DecisionSentInbox         = "sent_inbox"
	DecisionSuppressed        = "suppressed"
	DecisionSuppressedHoldout = "suppressed_holdout"
	DecisionAborted           = "aborted"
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
}

// DispatchOutreachResult is the response from POST /v1/outreach/dispatch.
type DispatchOutreachResult struct {
	Decision      string     `json:"decision"`
	Reason        string     `json:"reason,omitempty"`
	DeliveryID    string     `json:"delivery_id,omitempty"`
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
