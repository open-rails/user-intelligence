// Package client provides User Intelligence's unified, zero-PostgreSQL Go SDK.
// One *client.Client handle works identically whether backed by an in-process
// embedded.Engine (zero HTTP/JSON/network hops via NewWithBackend) or a remote
// standalone/SaaS User Intelligence HTTP server (via New).
//
// It depends only on the Go standard library and pure domain types (profiles,
// behavior, catalog, recommend, feedback, journey, polls).
package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
)

// DefaultTimeout is the default per-request HTTP timeout.
const DefaultTimeout = 30 * time.Second

// Protocol headers mirrored with the standalone server.
const (
	HeaderExpectedScope = "X-UI-Expected-Scope"
	HeaderBoundScope    = "X-UI-Bound-Scope"
	HeaderUserID        = "X-UI-User-Id"
	HeaderVisitorID     = "X-UI-Visitor-Id"

	maxResponseBytes = 8 << 20
)

var (
	// ErrInvalidConfig indicates a missing or malformed Config field.
	ErrInvalidConfig = errors.New("client: invalid config")
	// ErrScopeMismatch indicates the remote server's bound scope did not match ExpectedScope.
	ErrScopeMismatch = errors.New("client: scope mismatch")
)

// APIError is returned when the User Intelligence server answers with a non-2xx HTTP status.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string {
	if e.Code != "" && e.Message != "" {
		return fmt.Sprintf("user-intelligence API error (%d %s): %s", e.StatusCode, e.Code, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("user-intelligence API error (%d): %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("user-intelligence API error (%d)", e.StatusCode)
}

// Unwrap lets errors.Is(err, ErrScopeMismatch) match a 403 scope_mismatch response.
func (e *APIError) Unwrap() error {
	if e.Code == "scope_mismatch" {
		return ErrScopeMismatch
	}
	return nil
}

// ScopeMismatchError is returned when the server's X-UI-Bound-Scope header does
// not match Config.ExpectedScope.
type ScopeMismatchError struct {
	Expected string
	Actual   string
}

func (e *ScopeMismatchError) Error() string {
	return fmt.Sprintf("user-intelligence: bound scope %q does not match expected scope %q", e.Actual, e.Expected)
}

func (e *ScopeMismatchError) Unwrap() error {
	return ErrScopeMismatch
}

// Config configures a remote User Intelligence HTTP Client.
type Config struct {
	// BaseURL is the root URL of the User Intelligence server (e.g. "https://ui.example.com").
	BaseURL string
	// APIKey is the scope-bound bearer API key.
	APIKey string
	// ExpectedScope, when non-empty, is sent as X-UI-Expected-Scope on every
	// authenticated request and verified against X-UI-Bound-Scope on every response.
	ExpectedScope string
	// HTTPClient overrides the underlying HTTP client. A shallow copy is made
	// with redirects disabled so Authorization headers are never leaked.
	HTTPClient *http.Client
	// Timeout bounds each HTTP request; defaults to DefaultTimeout (30s).
	Timeout time.Duration
}

// EraseParams configures optional address erasure passed to Backend.EraseUser.
type EraseParams struct {
	Email         string `json:"email,omitempty"`
	Phone         string `json:"phone,omitempty"`
	DiscordUserID string `json:"discord_user_id,omitempty"`
}

// PollListParams holds parsed filter options passed to Backend.ListPolls.
type PollListParams struct {
	Language string
	Subject  *polls.Subject
}

// Backend executes User Intelligence operations either over HTTP (via New) or
// directly in-process (via embedded.Engine.Scope).
type Backend interface {
	Live(ctx context.Context) error
	Ready(ctx context.Context) error

	UpsertProfile(ctx context.Context, profile ProfileUpsert) (profiles.Profile, error)
	GetProfile(ctx context.Context, userID string) (profiles.Profile, error)
	EraseUser(ctx context.Context, userID string, params EraseParams) error

	RecordBehavior(ctx context.Context, events []behavior.EventInput) ([]behavior.Event, error)
	IdentifyBehavior(ctx context.Context, visitorToken, userID string) (int64, error)
	ListUserBehavior(ctx context.Context, userID string, opts BehaviorListOptions) (BehaviorPage, error)
	UserBehaviorSummary(ctx context.Context, userID string, opts BehaviorSummaryOptions) (behavior.UserSummary, error)
	SearchNoResults(ctx context.Context, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error)
	SearchAnalytics(ctx context.Context, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error)

	RecordFeedback(ctx context.Context, req feedback.Input) (feedback.Answer, error)
	ListFeedback(ctx context.Context, opts feedback.ListOptions) (feedback.Page, error)

	EvaluateJourneyFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error)

	ListPolls(ctx context.Context, viewer polls.ViewerRef, params PollListParams) ([]polls.Question, error)
	GetPoll(ctx context.Context, pollID string, viewer polls.ViewerRef) (polls.Question, error)
	VotePoll(ctx context.Context, pollID string, optionIDs []string, viewer polls.ViewerRef) (polls.Question, error)
	CreatePoll(ctx context.Context, req polls.CreateQuestionInput) (polls.Question, error)
	ClosePoll(ctx context.Context, pollID string) (polls.Question, error)

	UpsertCatalogItems(ctx context.Context, items []catalog.Item) error
	DeleteCatalogItems(ctx context.Context, refs []catalog.DeleteRef) error
	Rankings(ctx context.Context, query recommend.RankingsQuery) (recommend.RankingsResult, error)
	Recommend(ctx context.Context, query recommend.RecommendQuery) (recommend.RecommendResult, error)
	Search(ctx context.Context, query recommend.SearchQuery) (recommend.SearchResult, error)

	RecordDeliverabilityEvents(ctx context.Context, events []DeliverabilityEvent) (DeliverabilityIngestResult, error)
	ListSuppressions(ctx context.Context, opts ListSuppressionsOptions) ([]Suppression, error)
	LiftSuppression(ctx context.Context, req LiftSuppressionRequest) (int64, error)

	DispatchOutreach(ctx context.Context, req DispatchOutreachRequest) (DispatchOutreachResult, error)
	GetOutreachContext(ctx context.Context, userID string, opts OutreachContextOptions) (OutreachContext, error)
	MergeProfiles(ctx context.Context, sourceUserID, targetUserID string) (profiles.Profile, error)
	QuerySegments(ctx context.Context, query profiles.SegmentQuery) (profiles.SegmentPage, error)
}

// Client is a safe-for-concurrent-use unified handle for User Intelligence,
// backed either by a remote HTTP server (New) or an in-process embedded engine
// (NewWithBackend / embedded.Engine.Scope).
type Client struct {
	backend Backend
}

// New validates cfg and creates a Client backed by the remote HTTP transport
// with redirects disabled so Authorization headers are never leaked.
func New(cfg Config) (*Client, error) {
	b, err := newHTTPBackend(cfg)
	if err != nil {
		return nil, err
	}
	return &Client{backend: b}, nil
}

// NewWithBackend creates a Client dispatching directly to backend without HTTP
// or JSON serialization. Used by embedded.Engine.Scope.
func NewWithBackend(backend Backend) *Client {
	if backend == nil {
		panic("client: NewWithBackend requires a non-nil Backend")
	}
	return &Client{backend: backend}
}

// Live checks liveness (GET /livez in remote mode).
func (c *Client) Live(ctx context.Context) error {
	return c.backend.Live(ctx)
}

// Ready checks readiness (GET /readyz in remote mode).
func (c *Client) Ready(ctx context.Context) error {
	return c.backend.Ready(ctx)
}

// --- Profiles ---

// ProfileUpsert updates traits, billing snapshot, consent flags, and/or IANA
// timezone on a customer profile via PUT /v1/profiles/{user_id}.
type ProfileUpsert struct {
	UserID   string            `json:"-"`
	Traits   map[string]any    `json:"traits,omitempty"`
	Billing  *profiles.Billing `json:"billing,omitempty"`
	Consent  *profiles.Consent `json:"consent,omitempty"`
	Timezone string            `json:"timezone,omitempty"`
}

// UpsertProfile creates or updates a customer profile.
func (c *Client) UpsertProfile(ctx context.Context, profile ProfileUpsert) (profiles.Profile, error) {
	uid := strings.TrimSpace(profile.UserID)
	if uid == "" {
		return profiles.Profile{}, fmt.Errorf("%w: UserID is required", profiles.ErrInvalid)
	}
	profile.UserID = uid
	return c.backend.UpsertProfile(ctx, profile)
}

// GetProfile loads one customer profile via GET /v1/profiles/{user_id}.
func (c *Client) GetProfile(ctx context.Context, userID string) (profiles.Profile, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return profiles.Profile{}, fmt.Errorf("%w: userID is required", profiles.ErrInvalid)
	}
	return c.backend.GetProfile(ctx, uid)
}

// EraseOption configures optional email/phone address erasure on EraseUser.
type EraseOption func(*EraseParams)

// WithEraseEmail also erases outbox records addressed to email in the same transaction.
func WithEraseEmail(email string) EraseOption {
	return func(p *EraseParams) { p.Email = strings.TrimSpace(email) }
}

// WithErasePhone also erases outbox records addressed to phone in the same transaction.
func WithErasePhone(phone string) EraseOption {
	return func(p *EraseParams) { p.Phone = strings.TrimSpace(phone) }
}

// WithEraseDiscordUserID also erases outbox and suppression records addressed
// to discordUserID in the same transaction.
func WithEraseDiscordUserID(discordUserID string) EraseOption {
	return func(p *EraseParams) { p.DiscordUserID = strings.TrimSpace(discordUserID) }
}

// EraseUser triggers atomic cross-subsystem GDPR erasure.
func (c *Client) EraseUser(ctx context.Context, userID string, opts ...EraseOption) error {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return fmt.Errorf("%w: userID is required", profiles.ErrInvalid)
	}
	var params EraseParams
	for _, opt := range opts {
		if opt != nil {
			opt(&params)
		}
	}
	return c.backend.EraseUser(ctx, uid, params)
}

// --- Behavior ---

// RecordBehavior records one or more behavioral events.
func (c *Client) RecordBehavior(ctx context.Context, events ...behavior.EventInput) ([]behavior.Event, error) {
	if len(events) == 0 {
		return []behavior.Event{}, nil
	}
	out, err := c.backend.RecordBehavior(ctx, events)
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []behavior.Event{}
	}
	return out, nil
}

// IdentifyBehavior links an anonymous visitorToken to userID.
func (c *Client) IdentifyBehavior(ctx context.Context, visitorToken, userID string) (int64, error) {
	return c.backend.IdentifyBehavior(ctx, strings.TrimSpace(visitorToken), strings.TrimSpace(userID))
}

// BehaviorListOptions filters ListUserBehavior.
type BehaviorListOptions struct {
	Kinds         []behavior.Kind
	SubjectSystem string
	SubjectType   string
	Surface       string
	Since         time.Time
	Before        time.Time
	Limit         int
	Cursor        string
}

// BehaviorPage is one newest-first page of behavioral events.
type BehaviorPage struct {
	Events     []behavior.Event `json:"events"`
	NextCursor string           `json:"next_cursor"`
}

// ListUserBehavior lists a user's behavioral timeline.
func (c *Client) ListUserBehavior(ctx context.Context, userID string, opts BehaviorListOptions) (BehaviorPage, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return BehaviorPage{}, fmt.Errorf("%w: userID is required", behavior.ErrInvalid)
	}
	page, err := c.backend.ListUserBehavior(ctx, uid, opts)
	if page.Events == nil {
		page.Events = []behavior.Event{}
	}
	return page, err
}

// BehaviorSummaryOptions filters UserBehaviorSummary.
type BehaviorSummaryOptions struct {
	SubjectSystem string
	Kinds         []behavior.Kind
	Limit         int
}

// UserBehaviorSummary returns aggregated recent behavioral counts and subjects.
func (c *Client) UserBehaviorSummary(ctx context.Context, userID string, opts BehaviorSummaryOptions) (behavior.UserSummary, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return behavior.UserSummary{}, fmt.Errorf("%w: userID is required", behavior.ErrInvalid)
	}
	return c.backend.UserBehaviorSummary(ctx, uid, opts)
}

// SearchNoResults returns the top normalized zero-result search queries.
func (c *Client) SearchNoResults(ctx context.Context, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	out, err := c.backend.SearchNoResults(ctx, opts)
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []behavior.NoResultQuery{}
	}
	return out, nil
}

// SearchAnalytics returns aggregated search volume, zero-result rate, CTR,
// average click position, MRR, and top zero-result queries.
func (c *Client) SearchAnalytics(ctx context.Context, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	out, err := c.backend.SearchAnalytics(ctx, opts)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}
	if out.TopNoResultQueries == nil {
		out.TopNoResultQueries = []behavior.NoResultQuery{}
	}
	return out, nil
}

// --- Feedback ---

// RecordFeedback records one customer feedback answer.
func (c *Client) RecordFeedback(ctx context.Context, req feedback.Input) (feedback.Answer, error) {
	return c.backend.RecordFeedback(ctx, req)
}

// ListFeedback lists feedback answers.
func (c *Client) ListFeedback(ctx context.Context, opts feedback.ListOptions) (feedback.Page, error) {
	page, err := c.backend.ListFeedback(ctx, opts)
	if page.Answers == nil {
		page.Answers = []feedback.Answer{}
	}
	return page, err
}

// --- Journey ---

// EvaluateJourneyFunnel evaluates a saved or inline buying funnel.
func (c *Client) EvaluateJourneyFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	return c.backend.EvaluateJourneyFunnel(ctx, params)
}

// --- Polls ---

// PollListOption configures optional filters on ListPolls.
type PollListOption func(url.Values)

// WithPollLanguage filters ListPolls by BCP-47 language tag.
func WithPollLanguage(language string) PollListOption {
	return func(q url.Values) {
		if l := strings.TrimSpace(language); l != "" {
			q.Set("language", l)
		}
	}
}

// WithPollSubject filters ListPolls by external subject reference.
func WithPollSubject(subject polls.Subject) PollListOption {
	return func(q url.Values) {
		q.Set("subject_system", subject.System)
		q.Set("subject_type", subject.Type)
		q.Set("subject_id", subject.ID)
	}
}

func parsePollListOptions(opts []PollListOption) PollListParams {
	q := url.Values{}
	for _, opt := range opts {
		if opt != nil {
			opt(q)
		}
	}
	params := PollListParams{
		Language: strings.TrimSpace(q.Get("language")),
	}
	sys := strings.TrimSpace(q.Get("subject_system"))
	typ := strings.TrimSpace(q.Get("subject_type"))
	id := strings.TrimSpace(q.Get("subject_id"))
	if sys != "" || typ != "" || id != "" {
		params.Subject = &polls.Subject{System: sys, Type: typ, ID: id}
	}
	return params
}

// ListPolls lists active live polls.
func (c *Client) ListPolls(ctx context.Context, viewer polls.ViewerRef, opts ...PollListOption) ([]polls.Question, error) {
	questions, err := c.backend.ListPolls(ctx, viewer, parsePollListOptions(opts))
	if err != nil {
		return nil, err
	}
	if questions == nil {
		questions = []polls.Question{}
	}
	return questions, nil
}

// GetPoll loads one poll question.
func (c *Client) GetPoll(ctx context.Context, pollID string, viewer polls.ViewerRef) (polls.Question, error) {
	return c.backend.GetPoll(ctx, strings.TrimSpace(pollID), viewer)
}

// VotePoll submits a single or multi-select vote.
func (c *Client) VotePoll(ctx context.Context, pollID string, optionIDs []string, viewer polls.ViewerRef) (polls.Question, error) {
	return c.backend.VotePoll(ctx, strings.TrimSpace(pollID), optionIDs, viewer)
}

// CreatePoll creates a poll question.
func (c *Client) CreatePoll(ctx context.Context, req polls.CreateQuestionInput) (polls.Question, error) {
	return c.backend.CreatePoll(ctx, req)
}

// ClosePoll closes a poll question.
func (c *Client) ClosePoll(ctx context.Context, pollID string) (polls.Question, error) {
	return c.backend.ClosePoll(ctx, strings.TrimSpace(pollID))
}

// --- Catalog & Intelligence ---

// UpsertCatalogItems creates or updates one or more lightweight catalog items.
func (c *Client) UpsertCatalogItems(ctx context.Context, items ...catalog.Item) error {
	if len(items) == 0 {
		return nil
	}
	return c.backend.UpsertCatalogItems(ctx, items)
}

// DeleteCatalogItems deletes one or more catalog items by composite reference.
func (c *Client) DeleteCatalogItems(ctx context.Context, refs ...catalog.DeleteRef) error {
	if len(refs) == 0 {
		return nil
	}
	return c.backend.DeleteCatalogItems(ctx, refs)
}

// Rankings returns popular active catalog IDs ranked over query.Window.
func (c *Client) Rankings(ctx context.Context, query recommend.RankingsQuery) (recommend.RankingsResult, error) {
	res, err := c.backend.Rankings(ctx, query)
	if err != nil {
		return recommend.RankingsResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	return res, nil
}

// Recommend returns personalized active catalog IDs for a user or visitor.
func (c *Client) Recommend(ctx context.Context, query recommend.RecommendQuery) (recommend.RecommendResult, error) {
	res, err := c.backend.Recommend(ctx, query)
	if err != nil {
		return recommend.RecommendResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	return res, nil
}

// Search searches active catalog items, optionally boosted by user/visitor affinity.
func (c *Client) Search(ctx context.Context, query recommend.SearchQuery) (recommend.SearchResult, error) {
	res, err := c.backend.Search(ctx, query)
	if err != nil {
		return recommend.SearchResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	return res, nil
}
