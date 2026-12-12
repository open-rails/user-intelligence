package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/recommend"
)

type spyServerEngine struct {
	next          recommend.Engine
	rankingsCalls atomic.Int64
	searchCalls   atomic.Int64
}

func (s *spyServerEngine) Rankings(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
	s.rankingsCalls.Add(1)
	return s.next.Rankings(ctx, scope, q)
}

func (s *spyServerEngine) Recommend(ctx context.Context, scope string, q recommend.RecommendQuery) (recommend.RecommendResult, error) {
	return s.next.Recommend(ctx, scope, q)
}

func (s *spyServerEngine) Search(ctx context.Context, scope string, q recommend.SearchQuery) (recommend.SearchResult, error) {
	s.searchCalls.Add(1)
	return s.next.Search(ctx, scope, q)
}

func (s *spyServerEngine) Similar(ctx context.Context, scope string, q recommend.SimilarQuery) (recommend.SimilarResult, error) {
	return s.next.Similar(ctx, scope, q)
}

type spyServerActivityWriter struct {
	mu   sync.Mutex
	rows []activity.Row
}

func (w *spyServerActivityWriter) Start()                      {}
func (w *spyServerActivityWriter) Flush(context.Context) error { return nil }
func (w *spyServerActivityWriter) Close(context.Context) error { return nil }
func (w *spyServerActivityWriter) Add(_ string, rows ...activity.Row) {
	w.mu.Lock()
	w.rows = append(w.rows, rows...)
	w.mu.Unlock()
}

func (w *spyServerActivityWriter) snapshot() []activity.Row {
	w.mu.Lock()
	defer w.mu.Unlock()
	cp := make([]activity.Row, len(w.rows))
	copy(cp, w.rows)
	return cp
}

func TestServerDiscoveryCachePreservesSearchAnalyticsAndInvalidates(t *testing.T) {
	var mu sync.Mutex
	cur := time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}

	cat := newMemCatalogStore()
	base := recommend.NewBaseline(cat, nil, recommend.WithNow(nowFn))
	spy := &spyServerEngine{next: base}
	writer := &spyServerActivityWriter{}

	srv, err := New(Config{
		Keys: []APIKey{
			{Name: "svc", Scope: testScopeA, Role: RoleService, Secret: testSvcKey},
			{Name: "adm", Scope: testScopeA, Role: RoleAdmin, Secret: testAdminKey},
		},
		Catalog:        cat,
		Intelligence:   spy,
		ActivityWriter: writer,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Seed catalog via HTTP.
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/catalog/items", testAdminKey, nil, map[string]any{
		"items": []map[string]any{
			{"system": "contentkit", "type": "gallery", "id": "g1", "title": "Cyber Blade", "active": true},
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/catalog/items = %d, want 200", resp.StatusCode)
	}

	// 4 identical anonymous /v1/search calls -> 1 underlying Search call + 4 unique search_performed events.
	seen := make(map[uuid.UUID]struct{}, 4)
	for i := range 4 {
		if i == 2 {
			mu.Lock()
			cur = cur.Add(15 * time.Second)
			mu.Unlock()
		}
		resp := doReq(t, http.MethodPost, ts.URL+"/v1/search", testSvcKey, nil, map[string]any{
			"query": "cyber",
			"limit": 10,
		})
		var res recommend.SearchResult
		_ = json.NewDecoder(resp.Body).Decode(&res)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || len(res.Items) != 1 {
			t.Fatalf("POST /v1/search[%d] = %d items=%+v", i, resp.StatusCode, res.Items)
		}
		reqUUID := activity.RequestUUID(res.RequestID)
		if reqUUID == uuid.Nil {
			t.Fatalf("empty RequestID on call %d", i)
		}
		if _, dup := seen[reqUUID]; dup {
			t.Fatalf("duplicate RequestID %v on server cache hit %d", reqUUID, i)
		}
		seen[reqUUID] = struct{}{}
	}
	if got := spy.searchCalls.Load(); got != 1 {
		t.Fatalf("server Search calls = %d, want 1", got)
	}
	rows := writer.snapshot()
	if len(rows) != 4 {
		t.Fatalf("activityWriter rows = %d, want 4", len(rows))
	}
	for i, row := range rows {
		if row.Event != string(behavior.KindSearchPerformed) || row.Query != "cyber" {
			t.Fatalf("row[%d] = %+v", i, row)
		}
		if _, ok := seen[row.RequestID]; !ok {
			t.Fatalf("row[%d] RequestID %v not in response set", i, row.RequestID)
		}
	}

	// Catalog upsert via HTTP invalidates scope cache immediately.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/catalog/items", testAdminKey, nil, map[string]any{
		"items": []map[string]any{
			{"system": "contentkit", "type": "gallery", "id": "g2", "title": "Cyber Dawn", "active": true},
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/catalog/items 2 = %d, want 200", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/search", testSvcKey, nil, map[string]any{
		"query": "cyber",
		"limit": 10,
	})
	var afterRes recommend.SearchResult
	_ = json.NewDecoder(resp.Body).Decode(&afterRes)
	resp.Body.Close()
	if len(afterRes.Items) != 2 || spy.searchCalls.Load() != 2 {
		t.Fatalf("after catalog upsert: len=%d calls=%d, want 2/2", len(afterRes.Items), spy.searchCalls.Load())
	}

	// Verify /v1/rankings also caches and respects DiscoveryCache.Disabled option.
	for range 3 {
		resp := doReq(t, http.MethodPost, ts.URL+"/v1/rankings", testSvcKey, nil, map[string]any{
			"system": "contentkit", "type": "gallery", "limit": 5,
		})
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/rankings = %d, want 200", resp.StatusCode)
		}
	}
	if got := spy.rankingsCalls.Load(); got != 1 {
		t.Fatalf("server Rankings calls = %d, want 1", got)
	}

	// Disabled cache option bypasses caching completely.
	spyDisabled := &spyServerEngine{next: base}
	srvDisabled, err := New(Config{
		Keys:           []APIKey{{Name: "svc", Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		Catalog:        cat,
		Intelligence:   spyDisabled,
		DiscoveryCache: recommend.CacheConfig{Disabled: true},
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	tsDisabled := httptest.NewServer(srvDisabled)
	defer tsDisabled.Close()
	for range 3 {
		resp := doReq(t, http.MethodPost, tsDisabled.URL+"/v1/rankings", testSvcKey, nil, map[string]any{
			"system": "contentkit", "type": "gallery", "limit": 5,
		})
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("disabled POST /v1/rankings = %d", resp.StatusCode)
		}
	}
	if got := spyDisabled.rankingsCalls.Load(); got != 3 {
		t.Fatalf("disabled server Rankings calls = %d, want 3", got)
	}
}
