// Package client provides a thin, zero-PostgreSQL HTTP client SDK for the
// standalone User Intelligence server. It depends only on the Go standard
// library and pure domain types (profiles, behavior, feedback, journey, polls).
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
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

// Client is a safe-for-concurrent-use HTTP client for the standalone User Intelligence server.
type Client struct {
	baseURL       string
	apiKey        string
	expectedScope string
	httpClient    *http.Client
}

// New validates cfg and creates a Client that never follows HTTP redirects.
func New(cfg Config) (*Client, error) {
	rawBase := strings.TrimSpace(cfg.BaseURL)
	u, err := url.Parse(rawBase)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("%w: BaseURL must be an http or https URL", ErrInvalidConfig)
	}
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, fmt.Errorf("%w: APIKey is required", ErrInvalidConfig)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}

	var hc http.Client
	if cfg.HTTPClient != nil {
		hc = *cfg.HTTPClient
		if hc.Timeout <= 0 {
			hc.Timeout = timeout
		}
	} else {
		hc = http.Client{Timeout: timeout}
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	return &Client{
		baseURL:       strings.TrimRight(rawBase, "/"),
		apiKey:        apiKey,
		expectedScope: strings.TrimSpace(cfg.ExpectedScope),
		httpClient:    &hc,
	}, nil
}

// Live checks GET /livez.
func (c *Client) Live(ctx context.Context) error {
	return c.do(ctx, http.MethodGet, "/livez", false, nil, nil, nil)
}

// Ready checks GET /readyz.
func (c *Client) Ready(ctx context.Context) error {
	return c.do(ctx, http.MethodGet, "/readyz", false, nil, nil, nil)
}

// --- Profiles ---

// ProfileUpsert updates traits, billing snapshot, and/or consent flags on a
// customer profile via PUT /v1/profiles/{user_id}.
type ProfileUpsert struct {
	UserID  string            `json:"-"`
	Traits  map[string]any    `json:"traits,omitempty"`
	Billing *profiles.Billing `json:"billing,omitempty"`
	Consent *profiles.Consent `json:"consent,omitempty"`
}

// UpsertProfile creates or updates a customer profile.
func (c *Client) UpsertProfile(ctx context.Context, profile ProfileUpsert) (profiles.Profile, error) {
	uid := strings.TrimSpace(profile.UserID)
	if uid == "" {
		return profiles.Profile{}, fmt.Errorf("%w: UserID is required", profiles.ErrInvalid)
	}
	var out profiles.Profile
	err := c.do(ctx, http.MethodPut, "/v1/profiles/"+url.PathEscape(uid), true, nil, profile, &out)
	return out, err
}

// GetProfile loads one customer profile via GET /v1/profiles/{user_id}.
func (c *Client) GetProfile(ctx context.Context, userID string) (profiles.Profile, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return profiles.Profile{}, fmt.Errorf("%w: userID is required", profiles.ErrInvalid)
	}
	var out profiles.Profile
	err := c.do(ctx, http.MethodGet, "/v1/profiles/"+url.PathEscape(uid), true, nil, nil, &out)
	return out, err
}

// EraseOption configures optional email/phone address erasure on EraseUser.
type EraseOption func(*erasePayload)

type erasePayload struct {
	Email string `json:"email,omitempty"`
	Phone string `json:"phone,omitempty"`
}

// WithEraseEmail also erases outbox records addressed to email in the same transaction.
func WithEraseEmail(email string) EraseOption {
	return func(p *erasePayload) { p.Email = strings.TrimSpace(email) }
}

// WithErasePhone also erases outbox records addressed to phone in the same transaction.
func WithErasePhone(phone string) EraseOption {
	return func(p *erasePayload) { p.Phone = strings.TrimSpace(phone) }
}

// EraseUser triggers atomic cross-subsystem GDPR erasure via DELETE /v1/profiles/{user_id}.
func (c *Client) EraseUser(ctx context.Context, userID string, opts ...EraseOption) error {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return fmt.Errorf("%w: userID is required", profiles.ErrInvalid)
	}
	var payload erasePayload
	for _, opt := range opts {
		if opt != nil {
			opt(&payload)
		}
	}
	var body any
	if payload.Email != "" || payload.Phone != "" {
		body = payload
	}
	return c.do(ctx, http.MethodDelete, "/v1/profiles/"+url.PathEscape(uid), true, nil, body, nil)
}

// --- Behavior ---

type behaviorEventWire struct {
	Kind         behavior.Kind     `json:"kind"`
	UserID       string            `json:"user_id,omitempty"`
	VisitorToken string            `json:"visitor_token,omitempty"`
	Subject      *behavior.Subject `json:"subject,omitempty"`
	Surface      string            `json:"surface,omitempty"`
	Value        *float64          `json:"value,omitempty"`
	Properties   map[string]any    `json:"properties,omitempty"`
	OccurredAt   time.Time         `json:"occurred_at,omitempty"`
}

// RecordBehavior records one or more behavioral events via POST /v1/behavior/events.
func (c *Client) RecordBehavior(ctx context.Context, events ...behavior.EventInput) ([]behavior.Event, error) {
	if len(events) == 0 {
		return []behavior.Event{}, nil
	}
	wire := make([]behaviorEventWire, len(events))
	for i, ev := range events {
		wire[i] = behaviorEventWire{
			Kind:         ev.Kind,
			UserID:       ev.UserID,
			VisitorToken: ev.VisitorToken,
			Subject:      ev.Subject,
			Surface:      ev.Surface,
			Value:        ev.Value,
			Properties:   ev.Properties,
			OccurredAt:   ev.OccurredAt,
		}
	}
	var body any
	if len(wire) == 1 {
		body = wire[0]
	} else {
		body = map[string]any{"events": wire}
	}
	var resp struct {
		Events []behavior.Event `json:"events"`
	}
	if err := c.do(ctx, http.MethodPost, "/v1/behavior/events", true, nil, body, &resp); err != nil {
		return nil, err
	}
	if resp.Events == nil {
		resp.Events = []behavior.Event{}
	}
	return resp.Events, nil
}

// IdentifyBehavior links an anonymous visitorToken to userID via POST /v1/behavior/identify.
func (c *Client) IdentifyBehavior(ctx context.Context, visitorToken, userID string) (int64, error) {
	var resp struct {
		Backfilled int64 `json:"backfilled"`
	}
	body := map[string]string{
		"visitor_token": strings.TrimSpace(visitorToken),
		"user_id":       strings.TrimSpace(userID),
	}
	err := c.do(ctx, http.MethodPost, "/v1/behavior/identify", true, nil, body, &resp)
	return resp.Backfilled, err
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

// ListUserBehavior lists a user's behavioral timeline via GET /v1/behavior/users/{user_id}/events.
func (c *Client) ListUserBehavior(ctx context.Context, userID string, opts BehaviorListOptions) (BehaviorPage, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return BehaviorPage{}, fmt.Errorf("%w: userID is required", behavior.ErrInvalid)
	}
	q := url.Values{}
	for _, k := range opts.Kinds {
		if strings.TrimSpace(string(k)) != "" {
			q.Add("kind", string(k))
		}
	}
	if opts.SubjectSystem != "" {
		q.Set("subject_system", opts.SubjectSystem)
	}
	if opts.SubjectType != "" {
		q.Set("subject_type", opts.SubjectType)
	}
	if opts.Surface != "" {
		q.Set("surface", opts.Surface)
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
	if opts.Cursor != "" {
		q.Set("cursor", opts.Cursor)
	}

	path := "/v1/behavior/users/" + url.PathEscape(uid) + "/events"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out BehaviorPage
	err := c.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	if out.Events == nil {
		out.Events = []behavior.Event{}
	}
	return out, err
}

// BehaviorSummaryOptions filters UserBehaviorSummary.
type BehaviorSummaryOptions struct {
	SubjectSystem string
	Kinds         []behavior.Kind
	Limit         int
}

// UserBehaviorSummary returns aggregated recent behavioral counts and subjects
// via GET /v1/behavior/users/{user_id}/summary.
func (c *Client) UserBehaviorSummary(ctx context.Context, userID string, opts BehaviorSummaryOptions) (behavior.UserSummary, error) {
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return behavior.UserSummary{}, fmt.Errorf("%w: userID is required", behavior.ErrInvalid)
	}
	q := url.Values{}
	if opts.SubjectSystem != "" {
		q.Set("subject_system", opts.SubjectSystem)
	}
	for _, k := range opts.Kinds {
		if strings.TrimSpace(string(k)) != "" {
			q.Add("kind", string(k))
		}
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	path := "/v1/behavior/users/" + url.PathEscape(uid) + "/summary"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out behavior.UserSummary
	err := c.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

// --- Feedback ---

type feedbackRecordWire struct {
	ID         string            `json:"id,omitempty"`
	CustomerID string            `json:"customer_id,omitempty"`
	Prompt     string            `json:"prompt"`
	Subject    *feedback.Subject `json:"subject,omitempty"`
	Text       string            `json:"text"`
	Producer   string            `json:"producer,omitempty"`
	CreatedAt  time.Time         `json:"created_at,omitempty"`
}

// RecordFeedback records one customer feedback answer via POST /v1/feedback.
func (c *Client) RecordFeedback(ctx context.Context, req feedback.Input) (feedback.Answer, error) {
	wire := feedbackRecordWire{
		ID:         req.ID,
		CustomerID: req.CustomerID,
		Prompt:     req.Prompt,
		Subject:    req.Subject,
		Text:       req.Text,
		Producer:   req.Producer,
		CreatedAt:  req.CreatedAt,
	}
	var out feedback.Answer
	err := c.do(ctx, http.MethodPost, "/v1/feedback", true, nil, wire, &out)
	return out, err
}

// ListFeedback lists feedback answers via GET /v1/feedback.
func (c *Client) ListFeedback(ctx context.Context, opts feedback.ListOptions) (feedback.Page, error) {
	q := url.Values{}
	if opts.CustomerID != "" {
		q.Set("customer_id", opts.CustomerID)
	}
	if opts.Prompt != "" {
		q.Set("prompt", opts.Prompt)
	}
	if opts.Subject != nil {
		q.Set("subject_system", opts.Subject.System)
		q.Set("subject_type", opts.Subject.Type)
		q.Set("subject_id", opts.Subject.ID)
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
	if opts.Cursor != "" {
		q.Set("cursor", opts.Cursor)
	}
	path := "/v1/feedback"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out feedback.Page
	err := c.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	if out.Answers == nil {
		out.Answers = []feedback.Answer{}
	}
	return out, err
}

// --- Journey ---

// JourneyEventRequest is one browser/edge buying-funnel event sent to POST /v1/journey/events.
type JourneyEventRequest struct {
	Kind        journey.EventKind   `json:"kind"`
	VisitorID   string              `json:"visitor_id,omitempty"`
	Path        string              `json:"path,omitempty"`
	ProductKey  string              `json:"product_key,omitempty"`
	Attribution journey.Attribution `json:"attribution,omitempty"`
	Properties  map[string]any      `json:"properties,omitempty"`
}

// JourneyAccepted is the server acknowledgement from POST /v1/journey/events.
type JourneyAccepted struct {
	ID         string    `json:"id"`
	OccurredAt time.Time `json:"occurred_at"`
}

// RecordJourney records one buying-funnel event via POST /v1/journey/events.
// Pass a non-empty userID to attribute the event to a signed-in user via X-UI-User-Id.
func (c *Client) RecordJourney(ctx context.Context, req JourneyEventRequest, userID string) (JourneyAccepted, error) {
	var hdr map[string]string
	if uid := strings.TrimSpace(userID); uid != "" {
		hdr = map[string]string{HeaderUserID: uid}
	}
	var out JourneyAccepted
	err := c.do(ctx, http.MethodPost, "/v1/journey/events", true, hdr, req, &out)
	return out, err
}

// IdentifyJourney stitches an anonymous visitorToken to userID via POST /v1/journey/identify.
func (c *Client) IdentifyJourney(ctx context.Context, visitorToken, userID string) error {
	hdr := map[string]string{HeaderUserID: strings.TrimSpace(userID)}
	body := map[string]string{"visitor_id": strings.TrimSpace(visitorToken)}
	return c.do(ctx, http.MethodPost, "/v1/journey/identify", true, hdr, body, nil)
}

// EvaluateJourneyFunnel evaluates a saved or inline funnel via POST /v1/journey/funnels.
func (c *Client) EvaluateJourneyFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	var out journey.EvaluatedFunnel
	err := c.do(ctx, http.MethodPost, "/v1/journey/funnels", true, nil, params, &out)
	return out, err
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

func pollViewerHeaders(viewer polls.ViewerRef) map[string]string {
	hdr := map[string]string{}
	if uid := strings.TrimSpace(viewer.UserID); uid != "" {
		hdr[HeaderUserID] = uid
	} else if tok := strings.TrimSpace(viewer.VisitorToken); tok != "" {
		hdr[polls.HeaderVisitorID] = tok
	}
	return hdr
}

// ListPolls lists active live polls via GET /v1/polls/questions.
func (c *Client) ListPolls(ctx context.Context, viewer polls.ViewerRef, opts ...PollListOption) ([]polls.Question, error) {
	q := url.Values{}
	for _, opt := range opts {
		if opt != nil {
			opt(q)
		}
	}
	path := "/v1/polls/questions"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Questions []polls.Question `json:"questions"`
	}
	if err := c.do(ctx, http.MethodGet, path, true, pollViewerHeaders(viewer), nil, &resp); err != nil {
		return nil, err
	}
	if resp.Questions == nil {
		resp.Questions = []polls.Question{}
	}
	return resp.Questions, nil
}

// GetPoll loads one poll question via GET /v1/polls/questions/{id}.
func (c *Client) GetPoll(ctx context.Context, pollID string, viewer polls.ViewerRef) (polls.Question, error) {
	var out polls.Question
	err := c.do(ctx, http.MethodGet, "/v1/polls/questions/"+url.PathEscape(strings.TrimSpace(pollID)), true, pollViewerHeaders(viewer), nil, &out)
	return out, err
}

// VotePoll submits a single or multi-select vote via POST /v1/polls/questions/{id}/vote.
func (c *Client) VotePoll(ctx context.Context, pollID string, optionIDs []string, viewer polls.ViewerRef) (polls.Question, error) {
	body := map[string]any{"option_ids": optionIDs}
	hdr := pollViewerHeaders(viewer)
	if strings.TrimSpace(viewer.UserID) == "" && strings.TrimSpace(viewer.VisitorToken) != "" {
		body["visitor_id"] = strings.TrimSpace(viewer.VisitorToken)
	}
	var out polls.Question
	err := c.do(ctx, http.MethodPost, "/v1/polls/questions/"+url.PathEscape(strings.TrimSpace(pollID))+"/vote", true, hdr, body, &out)
	return out, err
}

// CreatePoll creates a poll question via POST /v1/admin/polls/questions.
func (c *Client) CreatePoll(ctx context.Context, req polls.CreateQuestionInput) (polls.Question, error) {
	var out polls.Question
	err := c.do(ctx, http.MethodPost, "/v1/admin/polls/questions", true, nil, req, &out)
	return out, err
}

// ClosePoll closes a poll question via POST /v1/admin/polls/questions/{id}/close.
func (c *Client) ClosePoll(ctx context.Context, pollID string) (polls.Question, error) {
	var out polls.Question
	err := c.do(ctx, http.MethodPost, "/v1/admin/polls/questions/"+url.PathEscape(strings.TrimSpace(pollID))+"/close", true, nil, nil, &out)
	return out, err
}

// --- Core HTTP transport ---

func (c *Client) do(ctx context.Context, method, path string, authed bool, extraHeaders map[string]string, reqBody any, dst any) error {
	var rdr io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("client: marshal request: %w", err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rdr)
	if err != nil {
		return fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authed {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
		if c.expectedScope != "" {
			req.Header.Set(HeaderExpectedScope, c.expectedScope)
		}
	}
	for k, v := range extraHeaders {
		if v != "" {
			req.Header.Set(k, v)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("client: read response: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var env struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(rawResp, &env)
		apiErr := &APIError{
			StatusCode: resp.StatusCode,
			Code:       env.Error.Code,
			Message:    env.Error.Message,
		}
		if apiErr.Message == "" {
			apiErr.Message = http.StatusText(resp.StatusCode)
		}
		return apiErr
	}

	// Verify X-UI-Bound-Scope on authenticated responses when ExpectedScope is set.
	if authed && c.expectedScope != "" {
		bound := strings.TrimSpace(resp.Header.Get(HeaderBoundScope))
		if bound != c.expectedScope {
			return &ScopeMismatchError{
				Expected: c.expectedScope,
				Actual:   bound,
			}
		}
	}

	if dst != nil && len(bytes.TrimSpace(rawResp)) > 0 {
		if err := json.Unmarshal(rawResp, dst); err != nil {
			return fmt.Errorf("client: decode response: %w", err)
		}
	}
	return nil
}
