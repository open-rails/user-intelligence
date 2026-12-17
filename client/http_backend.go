package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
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

type httpBackend struct {
	baseURL       string
	apiKey        string
	expectedScope string
	httpClient    *http.Client
}

var _ Backend = (*httpBackend)(nil)

func newHTTPBackend(cfg Config) (*httpBackend, error) {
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

	return &httpBackend{
		baseURL:       strings.TrimRight(rawBase, "/"),
		apiKey:        apiKey,
		expectedScope: strings.TrimSpace(cfg.ExpectedScope),
		httpClient:    &hc,
	}, nil
}

func (b *httpBackend) Live(ctx context.Context) error {
	return b.do(ctx, http.MethodGet, "/livez", false, nil, nil, nil)
}

func (b *httpBackend) Ready(ctx context.Context) error {
	return b.do(ctx, http.MethodGet, "/readyz", false, nil, nil, nil)
}

func (b *httpBackend) UpsertProfile(ctx context.Context, profile ProfileUpsert) (profiles.Profile, error) {
	var out profiles.Profile
	err := b.do(ctx, http.MethodPut, "/v1/profiles/"+url.PathEscape(profile.UserID), true, nil, profile, &out)
	return out, err
}

func (b *httpBackend) GetProfile(ctx context.Context, userID string) (profiles.Profile, error) {
	var out profiles.Profile
	err := b.do(ctx, http.MethodGet, "/v1/profiles/"+url.PathEscape(userID), true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) EraseUser(ctx context.Context, userID string, params EraseParams) error {
	var body any
	if params.Email != "" || params.Phone != "" || params.DiscordUserID != "" {
		body = params
	}
	return b.do(ctx, http.MethodDelete, "/v1/profiles/"+url.PathEscape(userID), true, nil, body, nil)
}

type behaviorEventWire struct {
	Event             behavior.Kind     `json:"event"`
	UserID            string            `json:"user_id,omitempty"`
	AnonymousID       string            `json:"anonymous_id,omitempty"`
	ItemID            string            `json:"item_id,omitempty"`
	Subject           *behavior.Subject `json:"subject,omitempty"`
	Surface           string            `json:"surface,omitempty"`
	Value             *float64          `json:"value,omitempty"`
	ValueCurrency     string            `json:"value_currency,omitempty"`
	IdempotencyKey    string            `json:"idempotency_key,omitempty"`
	RequestID         string            `json:"request_id,omitempty"`
	Position          *int              `json:"position,omitempty"`
	ResultCount       *int              `json:"result_count,omitempty"`
	SignedIn          bool              `json:"signed_in,omitempty"`
	Country           string            `json:"country,omitempty"`
	DeviceClass       string            `json:"device_class,omitempty"`
	Path              string            `json:"path,omitempty"`
	ProductKey        string            `json:"product_key,omitempty"`
	CheckoutSessionID string            `json:"checkout_session_id,omitempty"`
	UTMSource         string            `json:"utm_source,omitempty"`
	UTMMedium         string            `json:"utm_medium,omitempty"`
	UTMCampaign       string            `json:"utm_campaign,omitempty"`
	Referrer          string            `json:"referrer,omitempty"`
	Affiliate         string            `json:"affiliate,omitempty"`
	Properties        map[string]any    `json:"properties,omitempty"`
	OccurredAt        time.Time         `json:"occurred_at,omitempty"`
}

func (b *httpBackend) RecordEvents(ctx context.Context, events []behavior.EventInput) (EventBatchResult, error) {
	wire := make([]behaviorEventWire, len(events))
	for i, ev := range events {
		wire[i] = behaviorEventWire{
			Event:             ev.Event,
			UserID:            ev.UserID,
			AnonymousID:       ev.AnonymousID,
			ItemID:            ev.ItemID,
			Subject:           ev.Subject,
			Surface:           ev.Surface,
			Value:             ev.Value,
			ValueCurrency:     ev.ValueCurrency,
			IdempotencyKey:    ev.IdempotencyKey,
			RequestID:         ev.RequestID,
			Position:          ev.Position,
			ResultCount:       ev.ResultCount,
			SignedIn:          ev.SignedIn,
			Country:           ev.Country,
			DeviceClass:       ev.DeviceClass,
			Path:              ev.Path,
			ProductKey:        ev.ProductKey,
			CheckoutSessionID: ev.CheckoutSessionID,
			UTMSource:         ev.UTMSource,
			UTMMedium:         ev.UTMMedium,
			UTMCampaign:       ev.UTMCampaign,
			Referrer:          ev.Referrer,
			Affiliate:         ev.Affiliate,
			Properties:        ev.Properties,
			OccurredAt:        ev.OccurredAt,
		}
	}
	var body any
	if len(wire) == 1 {
		body = wire[0]
	} else {
		body = map[string]any{"events": wire}
	}
	var res EventBatchResult
	err := b.doWithErrorDst(ctx, http.MethodPost, "/v1/events", true, nil, body, &res, &res)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	if res.Events == nil {
		res.Events = []behavior.Event{}
	}
	return res, err
}

func (b *httpBackend) Identify(ctx context.Context, anonymousID, userID string) (int64, error) {
	var resp struct {
		Backfilled int64 `json:"backfilled"`
	}
	body := map[string]string{
		"anonymous_id": anonymousID,
		"user_id":      userID,
	}
	err := b.do(ctx, http.MethodPost, "/v1/identify", true, nil, body, &resp)
	return resp.Backfilled, err
}

func (b *httpBackend) ListEvents(ctx context.Context, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	q := url.Values{}
	if uid := strings.TrimSpace(opts.UserID); uid != "" {
		q.Set("user_id", uid)
	}
	if ev := strings.TrimSpace(string(opts.Event)); ev != "" {
		q.Add("event", ev)
	}
	for _, k := range opts.Events {
		if strings.TrimSpace(string(k)) != "" {
			q.Add("event", string(k))
		}
	}
	if opts.ItemID != "" {
		q.Set("item_id", opts.ItemID)
	}
	if opts.SubjectSystem != "" {
		q.Set("subject_system", opts.SubjectSystem)
	}
	if opts.SubjectType != "" {
		q.Set("subject_type", opts.SubjectType)
	}
	if opts.SubjectID != "" {
		q.Set("subject_id", opts.SubjectID)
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
	path := "/v1/events"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out behavior.EventPage
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) GetEventSchema(ctx context.Context) (behavior.SchemaSpec, error) {
	var out behavior.SchemaSpec
	err := b.do(ctx, http.MethodGet, "/v1/events/schema", true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) RegisterEventSchema(ctx context.Context, rules []behavior.EventRule) (behavior.SchemaSpec, error) {
	var out behavior.SchemaSpec
	err := b.do(ctx, http.MethodPost, "/v1/events/schema", true, nil, map[string]any{"rules": rules}, &out)
	return out, err
}

func (b *httpBackend) PutEventSchema(ctx context.Context, spec behavior.SchemaSpec) (behavior.SchemaSpec, error) {
	var out behavior.SchemaSpec
	err := b.do(ctx, http.MethodPut, "/v1/events/schema", true, nil, spec, &out)
	return out, err
}

func (b *httpBackend) ProfileSummary(ctx context.Context, userID string, opts ProfileSummaryOptions) (behavior.UserSummary, error) {
	q := url.Values{}
	if opts.SubjectSystem != "" {
		q.Set("subject_system", opts.SubjectSystem)
	}
	for _, k := range opts.Events {
		if strings.TrimSpace(string(k)) != "" {
			q.Add("event", string(k))
		}
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	path := "/v1/profiles/" + url.PathEscape(userID) + "/summary"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out behavior.UserSummary
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func searchAnalyticsQueryValues(opts behavior.SearchAnalyticsOptions) url.Values {
	q := url.Values{}
	if !opts.Since.IsZero() {
		q.Set("since", opts.Since.UTC().Format(time.RFC3339Nano))
	}
	if !opts.Until.IsZero() {
		q.Set("until", opts.Until.UTC().Format(time.RFC3339Nano))
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	return q
}

func (b *httpBackend) SearchNoResults(ctx context.Context, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error) {
	path := "/v1/analytics/search/no-results"
	if enc := searchAnalyticsQueryValues(opts).Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Items []behavior.NoResultQuery `json:"items"`
	}
	if err := b.do(ctx, http.MethodGet, path, true, nil, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Items, nil
}

func (b *httpBackend) SearchAnalytics(ctx context.Context, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	path := "/v1/analytics/search/summary"
	if enc := searchAnalyticsQueryValues(opts).Encode(); enc != "" {
		path += "?" + enc
	}
	var out behavior.SearchAnalyticsSummary
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func eventUsageQueryValues(opts behavior.EventUsageOptions) url.Values {
	q := url.Values{}
	if !opts.Since.IsZero() {
		q.Set("since", opts.Since.UTC().Format(time.RFC3339Nano))
	}
	if !opts.Until.IsZero() {
		q.Set("until", opts.Until.UTC().Format(time.RFC3339Nano))
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	return q
}

func (b *httpBackend) EventUsage(ctx context.Context, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	path := "/v1/analytics/events/summary"
	if enc := eventUsageQueryValues(opts).Encode(); enc != "" {
		path += "?" + enc
	}
	var out behavior.EventUsageSummary
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

type feedbackRecordWire struct {
	ID        string            `json:"id,omitempty"`
	UserID    string            `json:"user_id,omitempty"`
	Prompt    string            `json:"prompt"`
	Subject   *feedback.Subject `json:"subject,omitempty"`
	Text      string            `json:"text"`
	Producer  string            `json:"producer,omitempty"`
	CreatedAt time.Time         `json:"created_at,omitempty"`
}

func (b *httpBackend) RecordFeedback(ctx context.Context, req feedback.Input) (feedback.Answer, error) {
	wire := feedbackRecordWire{
		ID:        req.ID,
		UserID:    req.CustomerID,
		Prompt:    req.Prompt,
		Subject:   req.Subject,
		Text:      req.Text,
		Producer:  req.Producer,
		CreatedAt: req.CreatedAt,
	}
	var out feedback.Answer
	err := b.do(ctx, http.MethodPost, "/v1/feedback", true, nil, wire, &out)
	return out, err
}

func (b *httpBackend) ListFeedback(ctx context.Context, opts feedback.ListOptions) (feedback.Page, error) {
	q := url.Values{}
	if opts.CustomerID != "" {
		q.Set("user_id", opts.CustomerID)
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
	err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) EvaluateFunnel(ctx context.Context, params journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error) {
	var out journey.EvaluatedFunnel
	err := b.do(ctx, http.MethodPost, "/v1/funnels/evaluate", true, nil, params, &out)
	return out, err
}

func pollViewerHeaders(viewer polls.ViewerRef) map[string]string {
	hdr := map[string]string{}
	if uid := strings.TrimSpace(viewer.UserID); uid != "" {
		hdr[HeaderUserID] = uid
	} else if tok := strings.TrimSpace(viewer.AnonymousID); tok != "" {
		hdr[HeaderAnonymousID] = tok
	}
	return hdr
}

func (b *httpBackend) ListPolls(ctx context.Context, viewer polls.ViewerRef, params PollListParams) (polls.QuestionPage, error) {
	q := url.Values{}
	if params.Language != "" {
		q.Set("language", params.Language)
	}
	if params.Subject != nil {
		q.Set("subject_system", params.Subject.System)
		q.Set("subject_type", params.Subject.Type)
		q.Set("subject_id", params.Subject.ID)
	}
	if params.IncludeClosed {
		q.Set("include_closed", "true")
	}
	if params.IncludeInactive {
		q.Set("include_inactive", "true")
	}
	if params.Limit > 0 {
		q.Set("limit", strconv.Itoa(params.Limit))
	}
	if params.Cursor != "" {
		q.Set("cursor", params.Cursor)
	}
	path := "/v1/polls"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var page polls.QuestionPage
	if err := b.do(ctx, http.MethodGet, path, true, pollViewerHeaders(viewer), nil, &page); err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, err
	}
	return page, nil
}

func (b *httpBackend) GetPoll(ctx context.Context, pollID string, viewer polls.ViewerRef) (polls.Question, error) {
	var out polls.Question
	err := b.do(ctx, http.MethodGet, "/v1/polls/"+url.PathEscape(pollID), true, pollViewerHeaders(viewer), nil, &out)
	return out, err
}

func (b *httpBackend) VotePoll(ctx context.Context, pollID string, optionIDs []string, viewer polls.ViewerRef) (polls.Question, error) {
	body := map[string]any{"option_ids": optionIDs}
	hdr := pollViewerHeaders(viewer)
	if strings.TrimSpace(viewer.UserID) == "" && strings.TrimSpace(viewer.AnonymousID) != "" {
		body["anonymous_id"] = strings.TrimSpace(viewer.AnonymousID)
	}
	var out polls.Question
	err := b.do(ctx, http.MethodPost, "/v1/polls/"+url.PathEscape(pollID)+"/vote", true, hdr, body, &out)
	return out, err
}

func (b *httpBackend) CreatePoll(ctx context.Context, req polls.CreateQuestionInput) (polls.Question, error) {
	var out polls.Question
	err := b.do(ctx, http.MethodPost, "/v1/polls", true, nil, req, &out)
	return out, err
}

func (b *httpBackend) ClosePoll(ctx context.Context, pollID string) (polls.Question, error) {
	var out polls.Question
	err := b.do(ctx, http.MethodPost, "/v1/polls/"+url.PathEscape(pollID)+"/close", true, nil, nil, &out)
	return out, err
}

func (b *httpBackend) UpsertCatalogItems(ctx context.Context, items []catalog.Item) (BatchResult, error) {
	body := map[string]any{"items": items}
	var res BatchResult
	err := b.doWithErrorDst(ctx, http.MethodPost, "/v1/catalog/items", true, nil, body, &res, &res)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	return res, err
}

func (b *httpBackend) DeleteCatalogItems(ctx context.Context, refs []catalog.DeleteRef) (BatchResult, error) {
	body := map[string]any{"refs": refs}
	var res BatchResult
	err := b.doWithErrorDst(ctx, http.MethodPost, "/v1/catalog/items/delete", true, nil, body, &res, &res)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	return res, err
}

func (b *httpBackend) UnpublishCatalogItems(ctx context.Context, refs []catalog.DeleteRef) (BatchResult, error) {
	body := map[string]any{"refs": refs}
	var res BatchResult
	err := b.doWithErrorDst(ctx, http.MethodPost, "/v1/catalog/items/unpublish", true, nil, body, &res, &res)
	if res.Rejected == nil {
		res.Rejected = []BatchRejection{}
	}
	return res, err
}

func (b *httpBackend) DeleteCatalogItem(ctx context.Context, ref catalog.DeleteRef) error {
	path := "/v1/catalog/items/" + url.PathEscape(ref.System) + "/" + url.PathEscape(ref.Type) + "/" + url.PathEscape(ref.ID)
	return b.do(ctx, http.MethodDelete, path, true, nil, nil, nil)
}

func (b *httpBackend) UnpublishCatalogItem(ctx context.Context, ref catalog.DeleteRef) error {
	path := "/v1/catalog/items/" + url.PathEscape(ref.System) + "/" + url.PathEscape(ref.Type) + "/" + url.PathEscape(ref.ID) + "/unpublish"
	return b.do(ctx, http.MethodPost, path, true, nil, nil, nil)
}

func (b *httpBackend) ListCatalogIDs(ctx context.Context, query catalog.ListCatalogIDsQuery) (catalog.ListCatalogIDsResult, error) {
	q := url.Values{}
	if sys := strings.TrimSpace(query.System); sys != "" {
		q.Set("system", sys)
	}
	if itemType := strings.TrimSpace(query.ItemType); itemType != "" {
		q.Set("item_type", itemType)
	}
	if afterID := strings.TrimSpace(query.AfterID); afterID != "" {
		q.Set("after_id", afterID)
	}
	if query.Limit != 0 {
		q.Set("limit", strconv.Itoa(query.Limit))
	}
	if query.IncludeUnpublished {
		q.Set("include_unpublished", "true")
	}
	path := "/v1/catalog/items/ids"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var out catalog.ListCatalogIDsResult
	if err := b.do(ctx, http.MethodGet, path, true, nil, nil, &out); err != nil {
		return catalog.ListCatalogIDsResult{IDs: []string{}}, err
	}
	if out.IDs == nil {
		out.IDs = []string{}
	}
	return out, nil
}

func (b *httpBackend) Rankings(ctx context.Context, query recommend.RankingsQuery) (recommend.RankingsResult, error) {
	var out recommend.RankingsResult
	err := b.do(ctx, http.MethodPost, "/v1/rankings", true, nil, query, &out)
	return out, err
}

func (b *httpBackend) Recommend(ctx context.Context, query recommend.RecommendQuery) (recommend.RecommendResult, error) {
	var out recommend.RecommendResult
	err := b.do(ctx, http.MethodPost, "/v1/recommend", true, nil, query, &out)
	return out, err
}

func (b *httpBackend) Search(ctx context.Context, query recommend.SearchQuery) (recommend.SearchResult, error) {
	var out recommend.SearchResult
	err := b.do(ctx, http.MethodPost, "/v1/search", true, nil, query, &out)
	return out, err
}

func (b *httpBackend) Similar(ctx context.Context, query recommend.SimilarQuery) (recommend.SimilarResult, error) {
	var out recommend.SimilarResult
	err := b.do(ctx, http.MethodPost, "/v1/similar", true, nil, query, &out)
	return out, err
}

func (b *httpBackend) RecordDeliverabilityEvents(ctx context.Context, events []DeliverabilityEvent) (DeliverabilityIngestResult, error) {
	var body any
	if len(events) == 1 {
		body = events[0]
	} else {
		body = map[string]any{"events": events}
	}
	var out DeliverabilityIngestResult
	err := b.do(ctx, http.MethodPost, "/v1/deliverability/events", true, nil, body, &out)
	return out, err
}

func (b *httpBackend) ListSuppressions(ctx context.Context, opts ListSuppressionsOptions) ([]Suppression, error) {
	q := url.Values{}
	if ch := strings.TrimSpace(opts.Channel); ch != "" {
		q.Set("channel", ch)
	}
	if uid := strings.TrimSpace(opts.UserID); uid != "" {
		q.Set("user_id", uid)
	}
	if reason := strings.TrimSpace(opts.Reason); reason != "" {
		q.Set("reason", reason)
	}
	if opts.IncludeLifted {
		q.Set("include_lifted", "true")
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	path := "/v1/suppressions"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp struct {
		Suppressions []Suppression `json:"suppressions"`
	}
	if err := b.do(ctx, http.MethodGet, path, true, nil, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Suppressions, nil
}

func (b *httpBackend) LiftSuppression(ctx context.Context, req LiftSuppressionRequest) (int64, error) {
	var resp struct {
		Lifted int64 `json:"lifted"`
	}
	if err := b.do(ctx, http.MethodPost, "/v1/suppressions/lift", true, nil, req, &resp); err != nil {
		return 0, err
	}
	return resp.Lifted, nil
}

func (b *httpBackend) do(ctx context.Context, method, path string, authed bool, extraHeaders map[string]string, reqBody any, dst any) error {
	return b.doWithErrorDst(ctx, method, path, authed, extraHeaders, reqBody, dst, nil)
}

func (b *httpBackend) doWithErrorDst(ctx context.Context, method, path string, authed bool, extraHeaders map[string]string, reqBody any, dst any, errDst any) error {
	var rdr io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("client: marshal request: %w", err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.baseURL+path, rdr)
	if err != nil {
		return fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authed {
		req.Header.Set("Authorization", "Bearer "+b.apiKey)
		if b.expectedScope != "" {
			req.Header.Set(HeaderExpectedScope, b.expectedScope)
		}
	}
	for k, v := range extraHeaders {
		if v != "" {
			req.Header.Set(k, v)
		}
	}

	resp, err := b.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("client: read response: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if errDst != nil && len(bytes.TrimSpace(rawResp)) > 0 {
			_ = json.Unmarshal(rawResp, errDst)
		}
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
	if authed && b.expectedScope != "" {
		bound := strings.TrimSpace(resp.Header.Get(HeaderBoundScope))
		if bound != b.expectedScope {
			return &ScopeMismatchError{
				Expected: b.expectedScope,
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
