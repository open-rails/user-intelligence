package behavior

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type spyAnalyticsStore struct {
	lastSearchScope string
	lastSearchOpts  SearchAnalyticsOptions
	searchSummary   SearchAnalyticsSummary
	searchErr       error

	lastEventsScope string
	lastEventsOpts  EventUsageOptions
	eventsSummary   EventUsageSummary
	eventsErr       error
}

func (s *spyAnalyticsStore) SearchAnalytics(_ context.Context, scope string, opts SearchAnalyticsOptions) (SearchAnalyticsSummary, error) {
	s.lastSearchScope = scope
	s.lastSearchOpts = opts
	if s.searchErr != nil {
		return SearchAnalyticsSummary{}, s.searchErr
	}
	return s.searchSummary, nil
}

func (s *spyAnalyticsStore) EventUsage(_ context.Context, scope string, opts EventUsageOptions) (EventUsageSummary, error) {
	s.lastEventsScope = scope
	s.lastEventsOpts = opts
	if s.eventsErr != nil {
		return EventUsageSummary{}, s.eventsErr
	}
	return s.eventsSummary, nil
}

type spyScopedReader struct {
	searchSummary SearchAnalyticsSummary
	eventsSummary EventUsageSummary
	lastSearch    SearchAnalyticsOptions
	lastEvents    EventUsageOptions
}

func (s *spyScopedReader) SearchAnalytics(_ context.Context, opts SearchAnalyticsOptions) (SearchAnalyticsSummary, error) {
	s.lastSearch = opts
	return s.searchSummary, nil
}

func (s *spyScopedReader) EventUsage(_ context.Context, opts EventUsageOptions) (EventUsageSummary, error) {
	s.lastEvents = opts
	return s.eventsSummary, nil
}

func TestAdminAnalyticsHandlerSearchAndEvents(t *testing.T) {
	fixedNow := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	lastSeen := fixedNow.Add(-10 * time.Minute)
	store := &spyAnalyticsStore{
		searchSummary: SearchAnalyticsSummary{
			Scope:                "site-main",
			TotalSearches:        42,
			ZeroResultSearches:   6,
			ZeroResultRate:       6.0 / 42.0,
			AttributedClicks:     25,
			ClickThroughRate:     20.0 / 42.0,
			AverageClickPosition: 1.8,
			MRR:                  0.64,
			TopQueries: []TopSearchQuery{
				{Query: "mecha", Count: 18, ZeroResultCount: 0, AttributedClicks: 14, ClickThroughRate: 12.0 / 18.0, LastSeenAt: lastSeen},
			},
			TopNoResultQueries: []NoResultQuery{
				{Query: "rare ova", Count: 4, LastSeenAt: lastSeen},
			},
		},
		eventsSummary: EventUsageSummary{
			Scope:           "site-main",
			TotalEvents:     120,
			UniqueSubjects:  35,
			UniqueUsers:     20,
			UniqueAnonymous: 15,
			ByKind: []EventKindCount{
				{Kind: KindContentViewed, Action: "open", Count: 70, UniqueSubjects: 30},
				{Kind: KindSearchPerformed, Action: "search", Count: 42, UniqueSubjects: 18},
			},
			BySurface: []EventSurfaceCount{
				{Surface: "web", Count: 90},
				{Surface: "search", Count: 30},
			},
			Daily: []EventUsageBucket{
				{Day: "2026-12-10", TotalEvents: 50, UniqueSubjects: 18, Searches: 15},
				{Day: "2026-12-11", TotalEvents: 70, UniqueSubjects: 24, Searches: 27},
			},
		},
	}

	identify := func(r *http.Request) (Operator, error) {
		switch r.Header.Get("Authorization") {
		case "Bearer staff":
			return Operator{Scope: "site-main"}, nil
		case "Bearer user":
			return Operator{}, ErrForbidden
		case "Bearer broken":
			return Operator{}, errors.New("auth offline")
		case "Bearer badscope":
			return Operator{Scope: "   "}, nil
		default:
			return Operator{}, ErrUnauthenticated
		}
	}

	handler := AdminAnalyticsHandler(
		store,
		identify,
		WithAdminAnalyticsNow(func() time.Time { return fixedNow }),
		WithAdminAnalyticsLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)

	// 1. Default range (30d) on GET /search/summary.
	req := httptest.NewRequest(http.MethodGet, "/search/summary", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /search/summary = %d: %s", rec.Code, rec.Body.String())
	}
	if store.lastSearchScope != "site-main" {
		t.Fatalf("scope = %q, want site-main", store.lastSearchScope)
	}
	wantSince30d := fixedNow.Add(-30 * 24 * time.Hour)
	if !store.lastSearchOpts.Since.Equal(wantSince30d) || !store.lastSearchOpts.Until.IsZero() {
		t.Fatalf("default search opts = %+v, want Since=%v Until=zero", store.lastSearchOpts, wantSince30d)
	}
	var gotSearch SearchAnalyticsSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &gotSearch); err != nil {
		t.Fatalf("decode search summary: %v", err)
	}
	if gotSearch.TotalSearches != 42 || len(gotSearch.TopQueries) != 1 || gotSearch.TopQueries[0].Query != "mecha" {
		t.Fatalf("unexpected search summary: %+v", gotSearch)
	}

	// 2. Range 24h + limit on GET /search/summary.
	req = httptest.NewRequest(http.MethodGet, "/search/summary?range=24h&limit=15", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /search/summary?range=24h = %d: %s", rec.Code, rec.Body.String())
	}
	if !store.lastSearchOpts.Since.Equal(fixedNow.Add(-24*time.Hour)) || store.lastSearchOpts.Limit != 15 {
		t.Fatalf("24h search opts = %+v", store.lastSearchOpts)
	}

	// 3. Explicit since & until on GET /events/summary.
	since := "2026-12-01T00:00:00Z"
	until := "2026-12-11T00:00:00Z"
	req = httptest.NewRequest(http.MethodGet, "/events/summary?since="+since+"&until="+until+"&limit=25", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /events/summary = %d: %s", rec.Code, rec.Body.String())
	}
	if store.lastEventsScope != "site-main" || store.lastEventsOpts.Limit != 25 ||
		store.lastEventsOpts.Since.Format(time.RFC3339) != since ||
		store.lastEventsOpts.Until.Format(time.RFC3339) != until {
		t.Fatalf("events opts = %+v", store.lastEventsOpts)
	}
	var gotEvents EventUsageSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &gotEvents); err != nil {
		t.Fatalf("decode events summary: %v", err)
	}
	if gotEvents.TotalEvents != 120 || gotEvents.UniqueSubjects != 35 || len(gotEvents.ByKind) != 2 || len(gotEvents.Daily) != 2 {
		t.Fatalf("unexpected events summary: %+v", gotEvents)
	}

	// 4. Auth errors (401, 403, 500, invalid scope -> 500).
	authCases := []struct {
		auth       string
		wantStatus int
		wantCode   string
	}{
		{"", http.StatusUnauthorized, CodeUnauthenticated},
		{"Bearer user", http.StatusForbidden, CodeForbidden},
		{"Bearer broken", http.StatusInternalServerError, CodeInternal},
		{"Bearer badscope", http.StatusInternalServerError, CodeInternal},
	}
	for _, tc := range authCases {
		r := httptest.NewRequest(http.MethodGet, "/search/summary", nil)
		if tc.auth != "" {
			r.Header.Set("Authorization", tc.auth)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.wantStatus || !strings.Contains(w.Body.String(), tc.wantCode) {
			t.Fatalf("auth=%q -> %d %s, want %d %s", tc.auth, w.Code, w.Body.String(), tc.wantStatus, tc.wantCode)
		}
	}

	// 5. Query validation errors -> 400 invalid_request.
	badQueries := []string{
		"/search/summary?range=10d",
		"/search/summary?range=7d&since=2026-12-01T00:00:00Z",
		"/search/summary?since=not-a-time",
		"/search/summary?until=not-a-time",
		"/search/summary?since=2026-12-10T00:00:00Z&until=2026-12-09T00:00:00Z",
		"/search/summary?since=2025-01-01T00:00:00Z&until=2026-12-10T00:00:00Z",
		"/search/summary?limit=0",
		"/search/summary?limit=201",
		"/events/summary?limit=abc",
		"/events/summary?range=7d&until=2026-12-10T00:00:00Z",
	}
	for _, path := range badQueries {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer staff")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), CodeInvalidRequest) {
			t.Fatalf("GET %s = %d %s, want 400 %s", path, w.Code, w.Body.String(), CodeInvalidRequest)
		}
	}

	// 6. Unknown route -> 404.
	req = httptest.NewRequest(http.MethodGet, "/unknown", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), CodeNotFound) {
		t.Fatalf("GET /unknown = %d %s, want 404", rec.Code, rec.Body.String())
	}

	// 7. Nil slices normalize to [] on wire.
	emptyStore := &spyAnalyticsStore{
		searchSummary: SearchAnalyticsSummary{Scope: "site-main"},
		eventsSummary: EventUsageSummary{Scope: "site-main"},
	}
	emptyHandler := AdminAnalyticsHandler(emptyStore, identify, WithAdminAnalyticsNow(func() time.Time { return fixedNow }))
	req = httptest.NewRequest(http.MethodGet, "/search/summary?range=7d", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	emptyHandler.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), `"top_queries":[]`) || !strings.Contains(rec.Body.String(), `"top_no_result_queries":[]`) {
		t.Fatalf("expected non-null empty arrays in search summary: %s", rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/events/summary?range=90d", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	emptyHandler.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), `"by_kind":[]`) ||
		!strings.Contains(rec.Body.String(), `"by_surface":[]`) ||
		!strings.Contains(rec.Body.String(), `"daily":[]`) {
		t.Fatalf("expected non-null empty arrays in events summary: %s", rec.Body.String())
	}

	// 8. Store error mapping (ErrInvalid -> 400, other -> 500).
	store.searchErr = fmt.Errorf("%w: bad window", ErrInvalid)
	req = httptest.NewRequest(http.MethodGet, "/search/summary", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ErrInvalid -> %d, want 400", rec.Code)
	}
	store.searchErr = nil
	store.eventsErr = errors.New("db down")
	req = httptest.NewRequest(http.MethodGet, "/events/summary", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("internal err -> %d, want 500", rec.Code)
	}

	// 9. NewScopedAnalyticsStore adapter works with AdminAnalyticsHandler.
	scopedReader := &spyScopedReader{
		searchSummary: SearchAnalyticsSummary{Scope: "site-main", TotalSearches: 9},
		eventsSummary: EventUsageSummary{Scope: "site-main", TotalEvents: 33},
	}
	scopedHandler := AdminAnalyticsHandler(NewScopedAnalyticsStore(scopedReader), identify, WithAdminAnalyticsNow(func() time.Time { return fixedNow }))
	req = httptest.NewRequest(http.MethodGet, "/search/summary?range=7d", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	scopedHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"total_searches":9`) {
		t.Fatalf("scoped search = %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/events/summary?range=7d", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rec = httptest.NewRecorder()
	scopedHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"total_events":33`) {
		t.Fatalf("scoped events = %d %s", rec.Code, rec.Body.String())
	}
}
