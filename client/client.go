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
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/activity"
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
	HeaderAnonymousID   = "X-UI-Anonymous-Id"

	maxResponseBytes = 8 << 20
)

// BatchRejection reports one rejected item in a partial-failure batch request.
type BatchRejection struct {
	Index   int    `json:"index"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// BatchResult reports the accepted count and per-item rejections for batch
// writes (such as catalog upsert and delete). Rejected is always non-nil.
type BatchResult struct {
	Accepted int              `json:"accepted"`
	Rejected []BatchRejection `json:"rejected"`
}

// EventBatchResult reports accepted count, per-item rejections, and persisted
// events for POST /v1/events. Rejected and Events are always non-nil.
type EventBatchResult struct {
	Accepted int              `json:"accepted"`
	Rejected []BatchRejection `json:"rejected"`
	Events   []behavior.Event `json:"events"`
}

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
	Language        string
	Subject         *polls.Subject
	IncludeClosed   bool
	IncludeInactive bool
	Limit           int
	Cursor          string
}

// Backend executes User Intelligence operations either over HTTP (via New) or
// directly in-process (via embedded.Engine.Scope).
type Backend interface {
	Live(ctx context.Context) error
	Ready(ctx context.Context) error

	UpsertProfile(ctx context.Context, profile ProfileUpsert) (profiles.Profile, error)
	GetProfile(ctx context.Context, userID string) (profiles.Profile, error)
	EraseUser(ctx context.Context, userID string, params EraseParams) error

	RecordEvents(ctx context.Context, events []behavior.EventInput) (EventBatchResult, error)
	Identify(ctx context.Context, anonymousID, userID string) (int64, error)
	ListEvents(ctx context.Context, opts behavior.ListEventsOptions) (behavior.EventPage, error)
	GetEventSchema(ctx context.Context) (behavior.SchemaSpec, error)
	RegisterEventSchema(ctx context.Context, rules []behavior.EventRule) (behavior.SchemaSpec, error)
	PutEventSchema(ctx context.Context, spec behavior.SchemaSpec) (behavior.SchemaSpec, error)
	ProfileSummary(ctx context.Context, userID string, opts ProfileSummaryOptions) (behavior.UserSummary, error)
	SearchNoResults(ctx context.Context, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error)
	SearchAnalytics(ctx context.Context, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error)
	EventUsage(ctx context.Context, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error)

	RecordFeedback(ctx context.Context, req feedback.Input) (feedback.Answer, error)
	ListFeedback(ctx context.Context, opts feedback.ListOptions) (feedback.Page, error)

	EvaluateFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error)

	ListPolls(ctx context.Context, viewer polls.ViewerRef, params PollListParams) (polls.QuestionPage, error)
	GetPoll(ctx context.Context, pollID string, viewer polls.ViewerRef) (polls.Question, error)
	VotePoll(ctx context.Context, pollID string, optionIDs []string, viewer polls.ViewerRef) (polls.Question, error)
	CreatePoll(ctx context.Context, req polls.CreateQuestionInput) (polls.Question, error)
	ClosePoll(ctx context.Context, pollID string) (polls.Question, error)

	UpsertCatalogItems(ctx context.Context, items []catalog.Item) (BatchResult, error)
	DeleteCatalogItems(ctx context.Context, refs []catalog.DeleteRef) (BatchResult, error)
	UnpublishCatalogItems(ctx context.Context, refs []catalog.DeleteRef) (BatchResult, error)
	DeleteCatalogItem(ctx context.Context, ref catalog.DeleteRef) error
	UnpublishCatalogItem(ctx context.Context, ref catalog.DeleteRef) error
	ListCatalogIDs(ctx context.Context, query catalog.ListCatalogIDsQuery) (catalog.ListCatalogIDsResult, error)
	Rankings(ctx context.Context, query recommend.RankingsQuery) (recommend.RankingsResult, error)
	Recommend(ctx context.Context, query recommend.RecommendQuery) (recommend.RecommendResult, error)
	Search(ctx context.Context, query recommend.SearchQuery) (recommend.SearchResult, error)
	Similar(ctx context.Context, query recommend.SimilarQuery) (recommend.SimilarResult, error)

	RecordDeliverabilityEvents(ctx context.Context, events []DeliverabilityEvent) (DeliverabilityIngestResult, error)
	ListSuppressions(ctx context.Context, opts ListSuppressionsOptions) ([]Suppression, error)
	LiftSuppression(ctx context.Context, req LiftSuppressionRequest) (int64, error)

	DispatchOutreach(ctx context.Context, req DispatchOutreachRequest) (DispatchOutreachResult, error)
	GetOutreachContext(ctx context.Context, userID string, opts OutreachContextOptions) (OutreachContext, error)
	ListDeliveries(ctx context.Context, opts ListDeliveriesOptions) (DeliveryPage, error)
	ReleaseDeliveries(ctx context.Context, req ReleaseDeliveriesRequest) (int64, error)
	DiscardDeliveries(ctx context.Context, req DiscardDeliveriesRequest) (int64, error)
	CheckNotifiedCategory(ctx context.Context, category string, userIDs []string) (map[string]CategoryReceipt, error)
	RecordInboundMessage(ctx context.Context, req InboundMessageRequest) (RecordInboundMessageResult, error)
	ListUserHistory(ctx context.Context, userID string, opts ListUserHistoryOptions) (UserHistoryPage, error)
	GetThread(ctx context.Context, threadID string, opts GetThreadOptions) (Thread, error)
	MergeProfiles(ctx context.Context, sourceUserID, targetUserID string) (profiles.Profile, error)
	QuerySegments(ctx context.Context, query profiles.SegmentQuery) (profiles.SegmentPage, error)

	ListReadingState(ctx context.Context, userID string, opts activity.ListReadingStateOptions) (activity.ReadingStatePage, error)
	DeleteReadingState(ctx context.Context, userID, contentID string) error
	ClearReadingState(ctx context.Context, userID, contentKind string) (int64, error)
	ListReadingStateChanges(ctx context.Context, opts activity.ListReadingStateChangesOptions) (activity.ReadingStateChangesPage, error)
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

// --- Events & Profile Summary ---

// RecordEvents records one or more events via POST /v1/events with per-item
// partial-failure reporting. Valid events persist in one transaction; invalid
// items are reported in EventBatchResult.Rejected. When every event is
// rejected, RecordEvents returns (result, err) with Accepted == 0 and Rejected
// populated.
func (c *Client) RecordEvents(ctx context.Context, events ...behavior.EventInput) (EventBatchResult, error) {
	if len(events) == 0 {
		return EventBatchResult{Rejected: []BatchRejection{}, Events: []behavior.Event{}}, nil
	}
	res, err := c.backend.RecordEvents(ctx, events)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	if res.Events == nil {
		res.Events = []behavior.Event{}
	}
	return res, err
}

// RecordEvent records one event via POST /v1/events and returns the persisted
// event.
func (c *Client) RecordEvent(ctx context.Context, event behavior.EventInput) (behavior.Event, error) {
	res, err := c.RecordEvents(ctx, event)
	if err != nil {
		return behavior.Event{}, err
	}
	if len(res.Events) == 0 {
		return behavior.Event{}, fmt.Errorf("%w: event was rejected", behavior.ErrInvalid)
	}
	return res.Events[0], nil
}

// Identify links an anonymous ID to userID via POST /v1/identify and returns
// the number of backfilled events.
func (c *Client) Identify(ctx context.Context, anonymousID, userID string) (int64, error) {
	return c.backend.Identify(ctx, strings.TrimSpace(anonymousID), strings.TrimSpace(userID))
}

// ListEvents lists cursor-paginated events via GET /v1/events.
func (c *Client) ListEvents(ctx context.Context, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	page, err := c.backend.ListEvents(ctx, opts)
	if page.Items == nil {
		page.Items = []behavior.Event{}
	}
	return page, err
}

// GetEventSchema loads the scope's declarative event schema via
// GET /v1/events/schema.
func (c *Client) GetEventSchema(ctx context.Context) (behavior.SchemaSpec, error) {
	spec, err := c.backend.GetEventSchema(ctx)
	if spec.Rules == nil {
		spec.Rules = []behavior.EventRule{}
	}
	return spec, err
}

// RegisterEventSchema validates and upserts one or more custom EventRules into
// the scope's declarative event schema via POST /v1/events/schema.
func (c *Client) RegisterEventSchema(ctx context.Context, rules ...behavior.EventRule) (behavior.SchemaSpec, error) {
	spec, err := c.backend.RegisterEventSchema(ctx, rules)
	if spec.Rules == nil {
		spec.Rules = []behavior.EventRule{}
	}
	return spec, err
}

// PutEventSchema replaces the scope's declarative event schema specification
// (Strict flag and custom rules) via PUT /v1/events/schema.
func (c *Client) PutEventSchema(ctx context.Context, spec behavior.SchemaSpec) (behavior.SchemaSpec, error) {
	out, err := c.backend.PutEventSchema(ctx, spec)
	if out.Rules == nil {
		out.Rules = []behavior.EventRule{}
	}
	return out, err
}

// ProfileSummaryOptions filters ProfileSummary.
type ProfileSummaryOptions struct {
	SubjectSystem string
	Events        []behavior.Kind
	Limit         int
}

// ProfileSummary returns aggregated recent behavioral counts and subjects via
// GET /v1/profiles/{user_id}/summary.
func (c *Client) ProfileSummary(ctx context.Context, userID string, opts ProfileSummaryOptions) (behavior.UserSummary, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return behavior.UserSummary{}, fmt.Errorf("%w: userID is required", behavior.ErrInvalid)
	}
	return c.backend.ProfileSummary(ctx, uid, opts)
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
// average click position, MRR, top queries, and top zero-result queries.
func (c *Client) SearchAnalytics(ctx context.Context, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	out, err := c.backend.SearchAnalytics(ctx, opts)
	if err != nil {
		return behavior.SearchAnalyticsSummary{}, err
	}
	if out.TopQueries == nil {
		out.TopQueries = []behavior.TopSearchQuery{}
	}
	if out.TopNoResultQueries == nil {
		out.TopNoResultQueries = []behavior.NoResultQuery{}
	}
	return out, nil
}

// EventUsage returns aggregated behavioral event volume, distinct subjects,
// breakdown by event kind and surface, and daily UTC buckets.
func (c *Client) EventUsage(ctx context.Context, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	out, err := c.backend.EventUsage(ctx, opts)
	if err != nil {
		return behavior.EventUsageSummary{}, err
	}
	if out.ByKind == nil {
		out.ByKind = []behavior.EventKindCount{}
	}
	if out.BySurface == nil {
		out.BySurface = []behavior.EventSurfaceCount{}
	}
	if out.Daily == nil {
		out.Daily = []behavior.EventUsageBucket{}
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

// --- Funnels ---

// EvaluateFunnel evaluates a saved or inline buying funnel via POST /v1/funnels/evaluate.
func (c *Client) EvaluateFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	return c.backend.EvaluateFunnel(ctx, params)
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

// WithPollIncludeClosed includes closed polls in ListPolls results.
func WithPollIncludeClosed(v bool) PollListOption {
	return func(q url.Values) {
		q.Set("include_closed", strconv.FormatBool(v))
	}
}

// WithPollIncludeInactive includes inactive/draft/scheduled polls in ListPolls results.
func WithPollIncludeInactive(v bool) PollListOption {
	return func(q url.Values) {
		q.Set("include_inactive", strconv.FormatBool(v))
	}
}

// WithPollLimit bounds the number of polls returned per page (1-100).
func WithPollLimit(limit int) PollListOption {
	return func(q url.Values) {
		if limit > 0 {
			q.Set("limit", strconv.Itoa(limit))
		}
	}
}

// WithPollCursor sets the pagination cursor for ListPolls.
func WithPollCursor(cursor string) PollListOption {
	return func(q url.Values) {
		if c := strings.TrimSpace(cursor); c != "" {
			q.Set("cursor", c)
		}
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
		Cursor:   strings.TrimSpace(q.Get("cursor")),
	}
	if v := strings.TrimSpace(q.Get("include_closed")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			params.IncludeClosed = b
		}
	}
	if v := strings.TrimSpace(q.Get("include_inactive")); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			params.IncludeInactive = b
		}
	}
	if v := strings.TrimSpace(q.Get("limit")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			params.Limit = n
		}
	}
	sys := strings.TrimSpace(q.Get("subject_system"))
	typ := strings.TrimSpace(q.Get("subject_type"))
	id := strings.TrimSpace(q.Get("subject_id"))
	if sys != "" || typ != "" || id != "" {
		params.Subject = &polls.Subject{System: sys, Type: typ, ID: id}
	}
	return params
}

// ListPolls lists cursor-paginated polls via GET /v1/polls.
func (c *Client) ListPolls(ctx context.Context, viewer polls.ViewerRef, opts ...PollListOption) (polls.QuestionPage, error) {
	page, err := c.backend.ListPolls(ctx, viewer, parsePollListOptions(opts))
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, err
	}
	if page.Items == nil {
		page.Items = []polls.Question{}
	}
	return page, nil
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

// UpsertCatalogItems creates or updates one or more lightweight catalog items
// via POST /v1/catalog/items with per-item partial-failure reporting.
func (c *Client) UpsertCatalogItems(ctx context.Context, items ...catalog.Item) (BatchResult, error) {
	if len(items) == 0 {
		return BatchResult{Rejected: []BatchRejection{}}, nil
	}
	res, err := c.backend.UpsertCatalogItems(ctx, items)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	return res, err
}

// DeleteCatalogItems deletes one or more catalog items by composite reference
// via POST /v1/catalog/items/delete with per-item partial-failure reporting.
func (c *Client) DeleteCatalogItems(ctx context.Context, refs ...catalog.DeleteRef) (BatchResult, error) {
	if len(refs) == 0 {
		return BatchResult{Rejected: []BatchRejection{}}, nil
	}
	res, err := c.backend.DeleteCatalogItems(ctx, refs)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	return res, err
}

// UnpublishCatalogItems marks one or more catalog items inactive (active=false)
// via POST /v1/catalog/items/unpublish with per-item partial-failure reporting.
// Backends without LifecycleStore fall back to deleting the referenced items.
func (c *Client) UnpublishCatalogItems(ctx context.Context, refs ...catalog.DeleteRef) (BatchResult, error) {
	if len(refs) == 0 {
		return BatchResult{Rejected: []BatchRejection{}}, nil
	}
	res, err := c.backend.UnpublishCatalogItems(ctx, refs)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	return res, err
}

// DeleteCatalogItem immediately deletes one catalog item by composite reference
// via DELETE /v1/catalog/items/{system}/{type}/{id}. Idempotent.
func (c *Client) DeleteCatalogItem(ctx context.Context, ref catalog.DeleteRef) error {
	v, err := catalog.ValidateDeleteRef(ref)
	if err != nil {
		return err
	}
	return c.backend.DeleteCatalogItem(ctx, v)
}

// UnpublishCatalogItem immediately marks one catalog item inactive via
// POST /v1/catalog/items/{system}/{type}/{id}/unpublish. Idempotent.
func (c *Client) UnpublishCatalogItem(ctx context.Context, ref catalog.DeleteRef) error {
	v, err := catalog.ValidateDeleteRef(ref)
	if err != nil {
		return err
	}
	return c.backend.UnpublishCatalogItem(ctx, v)
}

// ListCatalogIDs returns a keyset-paginated page of catalog item IDs ordered
// deterministically by id ASC via GET /v1/catalog/items/ids for stale-item
// reconciliation.
func (c *Client) ListCatalogIDs(ctx context.Context, query catalog.ListCatalogIDsQuery) (catalog.ListCatalogIDsResult, error) {
	res, err := c.backend.ListCatalogIDs(ctx, query)
	if err != nil {
		return catalog.ListCatalogIDsResult{IDs: []string{}}, err
	}
	if res.IDs == nil {
		res.IDs = []string{}
	}
	return res, nil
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

// Similar returns active catalog items similar to the seed item identified by
// (query.System, query.Type, query.ID) via POST /v1/similar.
func (c *Client) Similar(ctx context.Context, query recommend.SimilarQuery) (recommend.SimilarResult, error) {
	res, err := c.backend.Similar(ctx, query)
	if err != nil {
		return recommend.SimilarResult{}, err
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	return res, nil
}
