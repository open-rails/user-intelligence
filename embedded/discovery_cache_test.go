package embedded_test

import (
	"bytes"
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
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
)

type countingRecommendEngine struct {
	next           recommend.Engine
	rankingsCalls  atomic.Int64
	recommendCalls atomic.Int64
	searchCalls    atomic.Int64
	similarCalls   atomic.Int64
}

func (c *countingRecommendEngine) Rankings(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
	c.rankingsCalls.Add(1)
	return c.next.Rankings(ctx, scope, q)
}

func (c *countingRecommendEngine) Recommend(ctx context.Context, scope string, q recommend.RecommendQuery) (recommend.RecommendResult, error) {
	c.recommendCalls.Add(1)
	return c.next.Recommend(ctx, scope, q)
}

func (c *countingRecommendEngine) Search(ctx context.Context, scope string, q recommend.SearchQuery) (recommend.SearchResult, error) {
	c.searchCalls.Add(1)
	return c.next.Search(ctx, scope, q)
}

func (c *countingRecommendEngine) Similar(ctx context.Context, scope string, q recommend.SimilarQuery) (recommend.SimilarResult, error) {
	c.similarCalls.Add(1)
	return c.next.Similar(ctx, scope, q)
}

type spyActivityWriter struct {
	mu   sync.Mutex
	rows []activity.Row
}

func (w *spyActivityWriter) Start()                      {}
func (w *spyActivityWriter) Flush(context.Context) error { return nil }
func (w *spyActivityWriter) Close(context.Context) error { return nil }
func (w *spyActivityWriter) Add(_ string, rows ...activity.Row) {
	w.mu.Lock()
	w.rows = append(w.rows, rows...)
	w.mu.Unlock()
}

func (w *spyActivityWriter) snapshot() []activity.Row {
	w.mu.Lock()
	defer w.mu.Unlock()
	cp := make([]activity.Row, len(w.rows))
	copy(cp, w.rows)
	return cp
}

func TestEmbeddedDiscoveryCachePreservesSearchAnalyticsAndInvalidatesOnCatalogWrite(t *testing.T) {
	var mu sync.Mutex
	cur := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
	advance := func(d time.Duration) {
		mu.Lock()
		cur = cur.Add(d)
		mu.Unlock()
	}

	mem := newParityMemoryStore(nowFn)
	cat := parityCatalog{m: mem}
	base := recommend.NewBaseline(cat, mem, recommend.WithNow(nowFn))
	counter := &countingRecommendEngine{next: base}
	writer := &spyActivityWriter{}

	eng, err := embedded.NewWithStores(embedded.Stores{
		Profiles:       mem,
		Behavior:       mem,
		Catalog:        cat,
		Recommend:      counter,
		ActivityWriter: writer,
	}, embedded.WithNow(nowFn))
	if err != nil {
		t.Fatal(err)
	}

	ui := eng.Scope(parityScope)
	ctx := t.Context()
	if _, err := ui.UpsertCatalogItems(ctx,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g1", Title: "Dragon Quest", Tags: []string{"fantasy"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g2", Title: "Dragon Lore", Tags: []string{"fantasy"}, Active: true},
	); err != nil {
		t.Fatal(err)
	}

	// 1. Concurrent + sequential anonymous Scope().Search hits cache (1 store call)
	//    while emitting a search_performed event with a unique RequestID for EVERY call!
	const n = 5
	respIDs := make([]string, n)
	for i := range n {
		if i == 3 {
			advance(10 * time.Second)
		}
		res, err := ui.Search(ctx, recommend.SearchQuery{Query: "dragon", Surface: "header", Limit: 10})
		if err != nil {
			t.Fatalf("Search[%d]: %v", i, err)
		}
		if len(res.Items) != 2 {
			t.Fatalf("Search[%d] items = %+v, want 2", i, res.Items)
		}
		respIDs[i] = res.RequestID
	}
	if got := counter.searchCalls.Load(); got != 1 {
		t.Fatalf("Scope().Search underlying calls = %d, want 1", got)
	}
	rows := writer.snapshot()
	if len(rows) != n {
		t.Fatalf("activityWriter recorded %d search_performed rows, want %d", len(rows), n)
	}
	seenReq := make(map[uuid.UUID]struct{}, n)
	for i, row := range rows {
		if row.Event != string(behavior.KindSearchPerformed) || row.Query != "dragon" {
			t.Fatalf("row[%d] unexpected: %+v", i, row)
		}
		wantUUID := activity.RequestUUID(respIDs[i])
		if row.RequestID == uuid.Nil || row.RequestID != wantUUID {
			t.Fatalf("row[%d] RequestID=%v, want %v (from %q)", i, row.RequestID, wantUUID, respIDs[i])
		}
		if _, dup := seenReq[row.RequestID]; dup {
			t.Fatalf("duplicate search_performed RequestID %v on cache hit", row.RequestID)
		}
		seenReq[row.RequestID] = struct{}{}
	}
	if !rows[3].At.Equal(time.Date(2026, 12, 12, 12, 0, 10, 0, time.UTC)) {
		t.Fatalf("cached hit at +10s recorded At=%v, want 12:00:10Z", rows[3].At)
	}

	// 2. DiscoveryHandler HTTP /v1/search also hits the exact same cache AND records search_performed!
	signer, err := querytoken.NewSigner(querytoken.SigningKey{
		Name:   "k1",
		Scope:  parityScope,
		Secret: []byte("0123456789abcdef0123456789abcdef"),
	})
	if err != nil {
		t.Fatal(err)
	}
	signer.WithNow(nowFn)
	verifier, err := querytoken.NewVerifier(querytoken.SigningKey{
		Name:   "k1",
		Scope:  parityScope,
		Secret: []byte("0123456789abcdef0123456789abcdef"),
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(nowFn)
	anonTok, err := signer.Sign(querytoken.Claims{})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(eng.DiscoveryHandler(verifier))
	defer ts.Close()

	body, _ := json.Marshal(map[string]any{"query": "dragon", "surface": "header", "limit": 10})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/search", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+anonTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var httpRes recommend.SearchResult
	_ = json.NewDecoder(resp.Body).Decode(&httpRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(httpRes.Items) != 2 {
		t.Fatalf("HTTP /v1/search = %d items=%+v", resp.StatusCode, httpRes.Items)
	}
	if got := counter.searchCalls.Load(); got != 1 {
		t.Fatalf("DiscoveryHandler /v1/search missed shared cache: calls=%d, want 1", got)
	}
	rows = writer.snapshot()
	if len(rows) != n+1 {
		t.Fatalf("DiscoveryHandler /v1/search did not emit search_performed on cache hit: rows=%d, want %d", len(rows), n+1)
	}
	if _, dup := seenReq[rows[n].RequestID]; dup || rows[n].RequestID != activity.RequestUUID(httpRes.RequestID) {
		t.Fatalf("DiscoveryHandler hit RequestID mismatch or duplicate: %v", rows[n].RequestID)
	}

	// 3. Personalized Search (UserID != "") bypasses cache cleanly.
	if _, err := ui.Search(ctx, recommend.SearchQuery{Query: "dragon", UserID: parityAliceID, Limit: 10}); err != nil {
		t.Fatal(err)
	}
	if got := counter.searchCalls.Load(); got != 2 {
		t.Fatalf("personalized Search did not bypass cache: calls=%d, want 2", got)
	}

	// 4. Catalog mutation immediately invalidates the scope's discovery cache.
	if _, err := ui.UpsertCatalogItems(ctx, catalog.Item{
		System: "contentkit", Type: "gallery", ID: "g3", Title: "Dragon Rising", Tags: []string{"fantasy"}, Active: true,
	}); err != nil {
		t.Fatal(err)
	}
	afterUpsert, err := ui.Search(ctx, recommend.SearchQuery{Query: "dragon", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(afterUpsert.Items) != 3 || counter.searchCalls.Load() != 3 {
		t.Fatalf("after UpsertCatalogItems: len=%d calls=%d, want 3/3", len(afterUpsert.Items), counter.searchCalls.Load())
	}
}
