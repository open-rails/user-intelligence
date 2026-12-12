package behavior

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// MaxAnalyticsWindow bounds explicit since..until windows on AdminAnalyticsHandler.
const MaxAnalyticsWindow = 366 * 24 * time.Hour

// Operator identifies an authorized staff/operator caller and the tenant scope
// they are permitted to inspect.
type Operator struct {
	Scope string
}

// IdentifyOperator authenticates and authorizes an operator analytics request.
// Return an error wrapping ErrUnauthenticated (401) or ErrForbidden (403); any
// other non-nil error answers 500.
type IdentifyOperator func(*http.Request) (Operator, error)

// SearchAnalyticsReader reads search volume, top queries, zero-result queries,
// and click-through metrics for a scope. Implemented by *behavior/postgres.Store,
// *activity/clickhouse.Store, and *embedded.Engine.
type SearchAnalyticsReader interface {
	SearchAnalytics(ctx context.Context, scope string, opts SearchAnalyticsOptions) (SearchAnalyticsSummary, error)
}

// EventUsageReader reads behavioral event volume, distinct subjects, event kind
// breakdown, surface breakdown, and daily buckets for a scope. Implemented by
// *behavior/postgres.Store, *activity/clickhouse.Store, and *embedded.Engine.
type EventUsageReader interface {
	EventUsage(ctx context.Context, scope string, opts EventUsageOptions) (EventUsageSummary, error)
}

// AnalyticsStore combines SearchAnalyticsReader and EventUsageReader for
// AdminAnalyticsHandler. *behavior/postgres.Store, *activity/clickhouse.Store,
// and *embedded.Engine implement AnalyticsStore directly.
type AnalyticsStore interface {
	SearchAnalyticsReader
	EventUsageReader
}

// ScopedAnalyticsReader is the single-scope analytics interface satisfied by
// *client.Client (including embedded.Engine.Scope(scope)).
type ScopedAnalyticsReader interface {
	SearchAnalytics(ctx context.Context, opts SearchAnalyticsOptions) (SearchAnalyticsSummary, error)
	EventUsage(ctx context.Context, opts EventUsageOptions) (EventUsageSummary, error)
}

type scopedAnalyticsStore struct {
	reader ScopedAnalyticsReader
}

func (s scopedAnalyticsStore) SearchAnalytics(ctx context.Context, _ string, opts SearchAnalyticsOptions) (SearchAnalyticsSummary, error) {
	return s.reader.SearchAnalytics(ctx, opts)
}

func (s scopedAnalyticsStore) EventUsage(ctx context.Context, _ string, opts EventUsageOptions) (EventUsageSummary, error) {
	return s.reader.EventUsage(ctx, opts)
}

// NewScopedAnalyticsStore adapts a scope-bound client (such as *client.Client
// returned by embedded.Engine.Scope) to AnalyticsStore for AdminAnalyticsHandler.
func NewScopedAnalyticsStore(reader ScopedAnalyticsReader) AnalyticsStore {
	if reader == nil {
		panic("behavior: NewScopedAnalyticsStore needs a non-nil reader")
	}
	return scopedAnalyticsStore{reader: reader}
}

// AdminAnalyticsOption configures AdminAnalyticsHandler.
type AdminAnalyticsOption func(*adminAnalyticsHandler)

// WithAdminAnalyticsLogger overrides the logger used for internal handler failures.
func WithAdminAnalyticsLogger(log *slog.Logger) AdminAnalyticsOption {
	return func(h *adminAnalyticsHandler) {
		if log != nil {
			h.log = log
		}
	}
}

// WithAdminAnalyticsNow overrides the clock used for relative lookback ranges
// (24h, 7d, 30d, 90d).
func WithAdminAnalyticsNow(now func() time.Time) AdminAnalyticsOption {
	return func(h *adminAnalyticsHandler) {
		if now != nil {
			h.now = now
		}
	}
}

// AdminAnalyticsHandler serves operator-facing search and behavioral
// event-usage analytics routes relative to where the host mounts it
// (http.StripPrefix):
//
//	GET /search/summary  ?range=24h|7d|30d|90d&since=&until=&limit=
//	GET /events/summary  ?range=24h|7d|30d|90d&since=&until=&limit=
//
// Mount behind staff/operator authentication via identify; never expose to
// regular end users.
func AdminAnalyticsHandler(store AnalyticsStore, identify IdentifyOperator, opts ...AdminAnalyticsOption) http.Handler {
	if store == nil {
		panic("behavior: AdminAnalyticsHandler needs an AnalyticsStore")
	}
	if identify == nil {
		panic("behavior: AdminAnalyticsHandler needs an IdentifyOperator function")
	}
	h := &adminAnalyticsHandler{
		store:    store,
		identify: identify,
		log:      slog.Default(),
		now:      time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /search/summary", h.searchSummary)
	mux.HandleFunc("GET /events/summary", h.eventUsage)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})
	return mux
}

type adminAnalyticsHandler struct {
	store    AnalyticsStore
	identify IdentifyOperator
	log      *slog.Logger
	now      func() time.Time
}

func (h *adminAnalyticsHandler) resolveOperator(w http.ResponseWriter, r *http.Request) (Operator, bool) {
	op, err := h.identify(r)
	switch {
	case errors.Is(err, ErrUnauthenticated):
		replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
		return Operator{}, false
	case errors.Is(err, ErrForbidden):
		replyError(w, http.StatusForbidden, CodeForbidden, "operator access required")
		return Operator{}, false
	case err != nil:
		h.internal(w, r, "identify", err)
		return Operator{}, false
	}
	scope, err := ValidateScope(op.Scope)
	if err != nil {
		h.internal(w, r, "identify", err)
		return Operator{}, false
	}
	op.Scope = scope
	return op, true
}

func (h *adminAnalyticsHandler) searchSummary(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	since, until, limit, err := h.parseAnalyticsQuery(r, MaxSearchAnalyticsLimit)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	summary, err := h.store.SearchAnalytics(r.Context(), op.Scope, SearchAnalyticsOptions{
		Since: since,
		Until: until,
		Limit: limit,
	})
	if err != nil {
		h.fail(w, r, "search_summary", err)
		return
	}
	if summary.TopQueries == nil {
		summary.TopQueries = []TopSearchQuery{}
	}
	if summary.TopNoResultQueries == nil {
		summary.TopNoResultQueries = []NoResultQuery{}
	}
	writeJSON(w, http.StatusOK, summary)
}

func (h *adminAnalyticsHandler) eventUsage(w http.ResponseWriter, r *http.Request) {
	op, ok := h.resolveOperator(w, r)
	if !ok {
		return
	}
	since, until, limit, err := h.parseAnalyticsQuery(r, MaxEventUsageLimit)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	summary, err := h.store.EventUsage(r.Context(), op.Scope, EventUsageOptions{
		Since: since,
		Until: until,
		Limit: limit,
	})
	if err != nil {
		h.fail(w, r, "events_summary", err)
		return
	}
	if summary.ByKind == nil {
		summary.ByKind = []EventKindCount{}
	}
	if summary.BySurface == nil {
		summary.BySurface = []EventSurfaceCount{}
	}
	if summary.Daily == nil {
		summary.Daily = []EventUsageBucket{}
	}
	writeJSON(w, http.StatusOK, summary)
}

func (h *adminAnalyticsHandler) parseAnalyticsQuery(r *http.Request, maxLimit int) (time.Time, time.Time, int, error) {
	q := r.URL.Query()
	rangeRaw := strings.ToLower(strings.TrimSpace(q.Get("range")))
	sinceRaw := strings.TrimSpace(q.Get("since"))
	untilRaw := strings.TrimSpace(q.Get("until"))

	if rangeRaw != "" && (sinceRaw != "" || untilRaw != "") {
		return time.Time{}, time.Time{}, 0, errors.New("range cannot be combined with since or until")
	}

	var since, until time.Time
	if sinceRaw != "" || untilRaw != "" {
		if sinceRaw != "" {
			t, err := time.Parse(time.RFC3339Nano, sinceRaw)
			if err != nil {
				return time.Time{}, time.Time{}, 0, errors.New("since must be an RFC3339 timestamp")
			}
			since = t.UTC()
		}
		if untilRaw != "" {
			t, err := time.Parse(time.RFC3339Nano, untilRaw)
			if err != nil {
				return time.Time{}, time.Time{}, 0, errors.New("until must be an RFC3339 timestamp")
			}
			until = t.UTC()
		}
		if !since.IsZero() && !until.IsZero() {
			if !since.Before(until) {
				return time.Time{}, time.Time{}, 0, errors.New("since must precede until")
			}
			if until.Sub(since) > MaxAnalyticsWindow {
				return time.Time{}, time.Time{}, 0, errors.New("time range must not exceed 366 days")
			}
		}
	} else {
		if rangeRaw == "" {
			rangeRaw = "30d"
		}
		var dur time.Duration
		switch rangeRaw {
		case "24h":
			dur = 24 * time.Hour
		case "7d":
			dur = 7 * 24 * time.Hour
		case "30d":
			dur = 30 * 24 * time.Hour
		case "90d":
			dur = 90 * 24 * time.Hour
		default:
			return time.Time{}, time.Time{}, 0, errors.New("range must be one of 24h, 7d, 30d, 90d")
		}
		since = h.now().UTC().Add(-dur)
	}

	var limit int
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxLimit {
			return time.Time{}, time.Time{}, 0, fmt.Errorf("limit must be 1-%d", maxLimit)
		}
		limit = n
	}

	return since, until, limit, nil
}

func (h *adminAnalyticsHandler) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	if errors.Is(err, ErrForbidden) {
		replyError(w, http.StatusForbidden, CodeForbidden, err.Error())
		return
	}
	if errors.Is(err, ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	h.internal(w, r, op, err)
}

func (h *adminAnalyticsHandler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.log.ErrorContext(r.Context(), "behavior admin analytics request failed", "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	replyError(w, http.StatusInternalServerError, CodeInternal, "behavior analytics request failed")
}
