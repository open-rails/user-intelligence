package recommend_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/recommend"
)

type stubEngine struct {
	mu               sync.Mutex
	rankingsCalls    atomic.Int64
	recommendCalls   atomic.Int64
	searchCalls      atomic.Int64
	similarCalls     atomic.Int64
	lastRankingsQ    recommend.RankingsQuery
	lastSearchQ      recommend.SearchQuery
	lastSimilarQ     recommend.SimilarQuery
	rankingsFn       func(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error)
	recommendFn      func(ctx context.Context, scope string, q recommend.RecommendQuery) (recommend.RecommendResult, error)
	searchFn         func(ctx context.Context, scope string, q recommend.SearchQuery) (recommend.SearchResult, error)
	similarFn        func(ctx context.Context, scope string, q recommend.SimilarQuery) (recommend.SimilarResult, error)
	now              func() time.Time
}

func (s *stubEngine) Rankings(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
	n := s.rankingsCalls.Add(1)
	s.mu.Lock()
	s.lastRankingsQ = q
	s.mu.Unlock()
	if s.rankingsFn != nil {
		return s.rankingsFn(ctx, scope, q)
	}
	return recommend.RankingsResult{
		RequestID: fmt.Sprintf("rk-req-%d", n),
		Items: []recommend.RankedItem{{
			System: "contentkit",
			Type:   "gallery",
			ID:     fmt.Sprintf("%s:%s:%s:%d:%d", scope, q.Language, q.Country, q.Limit, q.Offset),
			Score:  10,
			Card:   map[string]any{"title": "orig", "nested": map[string]any{"k": "v"}},
		}},
		Total:       1,
		FacetCounts: map[string][]recommend.FacetCount{"tags": {{Value: "fantasy", Count: 5}}},
		Model:       recommend.ModelBaselinePopularity,
		GeneratedAt: s.curNow(),
	}, nil
}

func (s *stubEngine) Recommend(ctx context.Context, scope string, q recommend.RecommendQuery) (recommend.RecommendResult, error) {
	n := s.recommendCalls.Add(1)
	if s.recommendFn != nil {
		return s.recommendFn(ctx, scope, q)
	}
	return recommend.RecommendResult{
		RequestID: fmt.Sprintf("rec-req-%d", n),
		Items: []recommend.RankedItem{{
			System: "contentkit",
			Type:   "gallery",
			ID:     fmt.Sprintf("%s:%s:%d", scope, q.Language, q.Offset),
			Score:  8,
			Card:   map[string]any{"title": "rec"},
		}},
		Total:       1,
		FacetCounts: map[string][]recommend.FacetCount{"tags": {{Value: "mecha", Count: 3}}},
		Model:       recommend.ModelBaselineAffinity,
		GeneratedAt: s.curNow(),
	}, nil
}

func (s *stubEngine) Search(ctx context.Context, scope string, q recommend.SearchQuery) (recommend.SearchResult, error) {
	n := s.searchCalls.Add(1)
	s.mu.Lock()
	s.lastSearchQ = q
	s.mu.Unlock()
	if s.searchFn != nil {
		return s.searchFn(ctx, scope, q)
	}
	return recommend.SearchResult{
		RequestID: fmt.Sprintf("sr-req-%d", n),
		Items: []recommend.RankedItem{{
			System: "contentkit",
			Type:   "gallery",
			ID:     fmt.Sprintf("%s:%s:%s:%s:%d", scope, q.Query, q.Sort, q.RandomSeed, q.Offset),
			Score:  6,
			Card:   map[string]any{"title": "search", "nested": map[string]any{"k": "v"}},
		}},
		Total:       1,
		FacetCounts: map[string][]recommend.FacetCount{"tags": {{Value: "dragon", Count: 7}}},
		Model:       recommend.ModelBaselineSearch,
		GeneratedAt: s.curNow(),
	}, nil
}

func (s *stubEngine) Similar(ctx context.Context, scope string, q recommend.SimilarQuery) (recommend.SimilarResult, error) {
	n := s.similarCalls.Add(1)
	s.mu.Lock()
	s.lastSimilarQ = q
	s.mu.Unlock()
	if s.similarFn != nil {
		return s.similarFn(ctx, scope, q)
	}
	return recommend.SimilarResult{
		RequestID: fmt.Sprintf("sim-req-%d", n),
		Items: []recommend.RankedItem{{
			System: "contentkit",
			Type:   "gallery",
			ID:     fmt.Sprintf("%s:sim:%s:%d", scope, q.ID, q.Offset),
			Score:  4,
			Card:   map[string]any{"title": "similar"},
		}},
		Total:       1,
		FacetCounts: map[string][]recommend.FacetCount{"tags": {{Value: "sci-fi", Count: 2}}},
		Model:       recommend.ModelBaselineSimilar,
		GeneratedAt: s.curNow(),
	}, nil
}

func (s *stubEngine) curNow() time.Time {
	if s.now != nil {
		return s.now().UTC()
	}
	return time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
}

func TestCachedEngineSingleflightAndTTLExpiry(t *testing.T) {
	var mu sync.Mutex
	cur := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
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

	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	stub := &stubEngine{now: nowFn}
	stub.rankingsFn = func(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-gate
		return recommend.RankingsResult{
			RequestID:   "rk-origin",
			Items:       []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "g1", Score: 9}},
			Total:       1,
			Model:       recommend.ModelBaselinePopularity,
			GeneratedAt: nowFn(),
		}, nil
	}
	stub.recommendFn = func(ctx context.Context, scope string, q recommend.RecommendQuery) (recommend.RecommendResult, error) {
		time.Sleep(15 * time.Millisecond)
		return recommend.RecommendResult{
			RequestID:   "rec-origin",
			Items:       []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "g2", Score: 8}},
			Total:       1,
			Model:       recommend.ModelBaselineAffinity,
			GeneratedAt: nowFn(),
		}, nil
	}
	stub.searchFn = func(ctx context.Context, scope string, q recommend.SearchQuery) (recommend.SearchResult, error) {
		time.Sleep(15 * time.Millisecond)
		return recommend.SearchResult{
			RequestID:   "sr-origin",
			Items:       []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "g3", Score: 7}},
			Total:       1,
			Model:       recommend.ModelBaselineSearch,
			GeneratedAt: nowFn(),
		}, nil
	}
	stub.similarFn = func(ctx context.Context, scope string, q recommend.SimilarQuery) (recommend.SimilarResult, error) {
		time.Sleep(15 * time.Millisecond)
		return recommend.SimilarResult{
			RequestID:   "sim-origin",
			Items:       []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "g4", Score: 6}},
			Total:       1,
			Model:       recommend.ModelBaselineSimilar,
			GeneratedAt: nowFn(),
		}, nil
	}

	cached := recommend.NewCached(stub, recommend.CacheConfig{Now: nowFn})
	ctx := t.Context()

	// 1. 20 concurrent identical Rankings requests coalesce to 1 underlying call via singleflight.
	const workers = 20
	reqIDs := make([]string, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			res, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{
				System:             "contentkit",
				Type:               "gallery",
				Tags:               []string{"b", "a"},
				AllowedAccessTiers: []string{"pro", "free"},
				Limit:              24,
			})
			if err != nil {
				t.Errorf("Rankings[%d]: %v", idx, err)
				return
			}
			if len(res.Items) != 1 || res.Items[0].ID != "g1" {
				t.Errorf("Rankings[%d] items = %+v", idx, res.Items)
			}
			reqIDs[idx] = res.RequestID
		}(i)
	}
	<-started
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()

	if got := stub.rankingsCalls.Load(); got != 1 {
		t.Fatalf("Rankings storeCalls = %d, want 1 across %d concurrent callers", got, workers)
	}
	seenIDs := make(map[string]struct{}, workers)
	for i, id := range reqIDs {
		if id == "" {
			t.Fatalf("Rankings[%d] returned empty RequestID", i)
		}
		if _, dup := seenIDs[id]; dup {
			t.Fatalf("duplicate RequestID %q across concurrent singleflight callers", id)
		}
		seenIDs[id] = struct{}{}
	}

	// Equivalent normalized query (reordered tags/tiers, uppercase language) hits cache!
	hitRes, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{
		System:             "contentkit",
		Type:               "gallery",
		Tags:               []string{"A", "B"},
		AllowedAccessTiers: []string{"FREE", "PRO"},
		Limit:              24,
	})
	if err != nil {
		t.Fatalf("Rankings cache hit: %v", err)
	}
	if stub.rankingsCalls.Load() != 1 {
		t.Fatalf("expected cache hit for normalized equivalent query, got storeCalls=%d", stub.rankingsCalls.Load())
	}
	if _, dup := seenIDs[hitRes.RequestID]; dup || hitRes.RequestID == "" {
		t.Fatalf("cache hit RequestID = %q, want fresh unique ID", hitRes.RequestID)
	}

	// 2. 20 concurrent cold-start Recommend calls coalesce to 1 call.
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			if _, err := cached.Recommend(ctx, "site-a", recommend.RecommendQuery{System: "contentkit", Limit: 24}); err != nil {
				t.Errorf("Recommend: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := stub.recommendCalls.Load(); got != 1 {
		t.Fatalf("Recommend storeCalls = %d, want 1", got)
	}

	// 3. 20 concurrent anonymous Search calls coalesce to 1 call, all with unique RequestIDs.
	searchIDs := make([]string, workers)
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			res, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "dragon", Limit: 24})
			if err != nil {
				t.Errorf("Search[%d]: %v", idx, err)
				return
			}
			searchIDs[idx] = res.RequestID
		}(i)
	}
	wg.Wait()
	if got := stub.searchCalls.Load(); got != 1 {
		t.Fatalf("Search storeCalls = %d, want 1", got)
	}
	seenSearchIDs := make(map[string]struct{}, workers)
	for _, id := range searchIDs {
		if id == "" {
			t.Fatalf("empty search RequestID")
		}
		if _, dup := seenSearchIDs[id]; dup {
			t.Fatalf("duplicate Search RequestID %q", id)
		}
		seenSearchIDs[id] = struct{}{}
	}

	// 4. 20 concurrent anonymous Similar calls coalesce to 1 call.
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			if _, err := cached.Similar(ctx, "site-a", recommend.SimilarQuery{System: "contentkit", Type: "gallery", ID: "seed-1"}); err != nil {
				t.Errorf("Similar: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := stub.similarCalls.Load(); got != 1 {
		t.Fatalf("Similar storeCalls = %d, want 1", got)
	}

	// 5. Advance +20s: Search (30s TTL) still hits AND refreshes GeneratedAt + RequestID!
	advance(20 * time.Second)
	srHit, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "dragon", Limit: 24})
	if err != nil {
		t.Fatalf("Search hit at +20s: %v", err)
	}
	if stub.searchCalls.Load() != 1 {
		t.Fatalf("Search at +20s should hit cache, got calls=%d", stub.searchCalls.Load())
	}
	if !srHit.GeneratedAt.Equal(nowFn()) {
		t.Fatalf("Search hit GeneratedAt = %v, want refreshed %v", srHit.GeneratedAt, nowFn())
	}
	if _, dup := seenSearchIDs[srHit.RequestID]; dup || srHit.RequestID == "" {
		t.Fatalf("Search hit RequestID = %q, want fresh unique ID", srHit.RequestID)
	}

	// 6. Advance +11s (total +31s): Search (30s TTL) expires; Rankings/Recommend/Similar (45s TTL) still hit!
	advance(11 * time.Second)
	if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "dragon", Limit: 24}); err != nil {
		t.Fatal(err)
	}
	if stub.searchCalls.Load() != 2 {
		t.Fatalf("Search after 30s TTL = %d calls, want 2", stub.searchCalls.Load())
	}
	if _, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{
		System:             "contentkit",
		Type:               "gallery",
		Tags:               []string{"a", "b"},
		AllowedAccessTiers: []string{"free", "pro"},
		Limit:              24,
	}); err != nil {
		t.Fatal(err)
	}
	if stub.rankingsCalls.Load() != 1 {
		t.Fatalf("Rankings at +31s should still hit cache, got calls=%d", stub.rankingsCalls.Load())
	}

	// 7. Advance +15s (total +46s): Rankings, Recommend, and Similar expire and refresh!
	advance(15 * time.Second)
	if _, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{
		System:             "contentkit",
		Type:               "gallery",
		Tags:               []string{"a", "b"},
		AllowedAccessTiers: []string{"free", "pro"},
		Limit:              24,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Recommend(ctx, "site-a", recommend.RecommendQuery{System: "contentkit", Limit: 24}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Similar(ctx, "site-a", recommend.SimilarQuery{System: "contentkit", Type: "gallery", ID: "seed-1"}); err != nil {
		t.Fatal(err)
	}
	if stub.rankingsCalls.Load() != 2 || stub.recommendCalls.Load() != 2 || stub.similarCalls.Load() != 2 {
		t.Fatalf("after 45s TTL expiry: rankings=%d recommend=%d similar=%d, want 2/2/2",
			stub.rankingsCalls.Load(), stub.recommendCalls.Load(), stub.similarCalls.Load())
	}
}

func TestCachedEnginePersonalizedAndNonDeterministicBypass(t *testing.T) {
	stub := &stubEngine{}
	cached := recommend.NewCached(stub, recommend.CacheConfig{})
	ctx := t.Context()

	const (
		userID = "11111111-1111-4111-8111-111111111111"
		anonID = "anon_visitor_token_1234567890"
	)

	// Rankings: ExcludeIDs, ExcludeSeen, ExcludeHidden bypass cache.
	for _, q := range []recommend.RankingsQuery{
		{UserID: userID, ExcludeSeen: true},
		{UserID: userID, ExcludeHidden: true},
		{ExcludeIDs: []string{"item-1"}},
		{AnonymousID: anonID, ExcludeSeen: true},
		{AnonymousID: anonID, ExcludeHidden: true},
		{ExcludeSeen: true},
		{ExcludeHidden: true},
	} {
		before := stub.rankingsCalls.Load()
		if _, err := cached.Rankings(ctx, "site-a", q); err != nil {
			t.Fatalf("Rankings(%+v): %v", q, err)
		}
		if _, err := cached.Rankings(ctx, "site-a", q); err != nil {
			t.Fatalf("Rankings2(%+v): %v", q, err)
		}
		if got := stub.rankingsCalls.Load() - before; got != 2 {
			t.Fatalf("Rankings(%+v) made %d calls, want 2 (must bypass cache)", q, got)
		}
	}

	// Rankings with UserID or AnonymousID and NO exclusions shares the global cache AND strips actor IDs (#53).
	before := stub.rankingsCalls.Load()
	if _, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{UserID: userID, System: "contentkit"}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{AnonymousID: anonID, System: "contentkit"}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{AnonymousID: "anon_other_visitor_99999999", System: "contentkit"}); err != nil {
		t.Fatal(err)
	}
	if got := stub.rankingsCalls.Load() - before; got != 1 {
		t.Fatalf("Rankings with non-excluded UserID/AnonymousID made %d calls, want 1", got)
	}
	stub.mu.Lock()
	if stub.lastRankingsQ.UserID != "" || stub.lastRankingsQ.AnonymousID != "" {
		t.Fatalf("Rankings store received UserID=%q AnonymousID=%q, want both empty", stub.lastRankingsQ.UserID, stub.lastRankingsQ.AnonymousID)
	}
	stub.mu.Unlock()

	// Recommend: BOTH UserID != "" AND AnonymousID != "" bypass cache (anonymous visitors have affinity!).
	for _, q := range []recommend.RecommendQuery{
		{UserID: userID},
		{AnonymousID: anonID},
		{ExcludeIDs: []string{"item-1"}},
		{ExcludeSeen: true},
		{ExcludeHidden: true},
	} {
		before := stub.recommendCalls.Load()
		if _, err := cached.Recommend(ctx, "site-a", q); err != nil {
			t.Fatalf("Recommend(%+v): %v", q, err)
		}
		if _, err := cached.Recommend(ctx, "site-a", q); err != nil {
			t.Fatalf("Recommend2(%+v): %v", q, err)
		}
		if got := stub.recommendCalls.Load() - before; got != 2 {
			t.Fatalf("Recommend(%+v) made %d calls, want 2 (must bypass cache)", q, got)
		}
	}

	// Search: non-empty Query with UserID/AnonymousID, Exclude*, and unseeded SortRandom all bypass cache!
	for _, q := range []recommend.SearchQuery{
		{Query: "dragon", UserID: userID},
		{Query: "dragon", AnonymousID: anonID},
		{Query: "", UserID: userID, ExcludeSeen: true},
		{Query: "", UserID: userID, ExcludeHidden: true},
		{Query: "", AnonymousID: anonID, ExcludeSeen: true},
		{Query: "", AnonymousID: anonID, ExcludeHidden: true},
		{Query: "dragon", ExcludeIDs: []string{"item-1"}},
		{Query: "", Sort: recommend.SortRandom},
	} {
		before := stub.searchCalls.Load()
		if _, err := cached.Search(ctx, "site-a", q); err != nil {
			t.Fatalf("Search(%+v): %v", q, err)
		}
		if _, err := cached.Search(ctx, "site-a", q); err != nil {
			t.Fatalf("Search2(%+v): %v", q, err)
		}
		if got := stub.searchCalls.Load() - before; got != 2 {
			t.Fatalf("Search(%+v) made %d calls, want 2 (must bypass cache)", q, got)
		}
	}

	// Empty-query browse with UserID or AnonymousID and no exclusions shares cache and strips actor IDs (#53).
	before = stub.searchCalls.Load()
	if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "", UserID: userID, Sort: recommend.SortNewest}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "", AnonymousID: anonID, Sort: recommend.SortNewest}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "", Sort: recommend.SortNewest}); err != nil {
		t.Fatal(err)
	}
	if got := stub.searchCalls.Load() - before; got != 1 {
		t.Fatalf("empty-query browse made %d calls, want 1", got)
	}
	stub.mu.Lock()
	if stub.lastSearchQ.UserID != "" || stub.lastSearchQ.AnonymousID != "" {
		t.Fatalf("empty-query browse store received UserID=%q AnonymousID=%q, want both empty", stub.lastSearchQ.UserID, stub.lastSearchQ.AnonymousID)
	}
	stub.mu.Unlock()

	// Seeded SortRandom IS deterministic and caches per seed without colliding across seeds.
	before = stub.searchCalls.Load()
	r1, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "", Sort: recommend.SortRandom, RandomSeed: "seed-a"})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "", Sort: recommend.SortRandom, RandomSeed: "seed-a"})
	if err != nil {
		t.Fatal(err)
	}
	r3, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "", Sort: recommend.SortRandom, RandomSeed: "seed-b"})
	if err != nil {
		t.Fatal(err)
	}
	if got := stub.searchCalls.Load() - before; got != 2 {
		t.Fatalf("seeded SortRandom made %d calls, want 2", got)
	}
	if r1.Items[0].ID != r2.Items[0].ID || r1.Items[0].ID == r3.Items[0].ID {
		t.Fatalf("seeded SortRandom collision: r1=%q r2=%q r3=%q", r1.Items[0].ID, r2.Items[0].ID, r3.Items[0].ID)
	}

	// Similar: ExcludeIDs, ExcludeSeen, ExcludeHidden bypass cache; non-excluded UserID/AnonymousID share cache (#53).
	for _, q := range []recommend.SimilarQuery{
		{ID: "seed-1", UserID: userID, ExcludeSeen: true},
		{ID: "seed-1", UserID: userID, ExcludeHidden: true},
		{ID: "seed-1", ExcludeIDs: []string{"item-1"}},
		{ID: "seed-1", AnonymousID: anonID, ExcludeSeen: true},
		{ID: "seed-1", AnonymousID: anonID, ExcludeHidden: true},
	} {
		before := stub.similarCalls.Load()
		if _, err := cached.Similar(ctx, "site-a", q); err != nil {
			t.Fatal(err)
		}
		if _, err := cached.Similar(ctx, "site-a", q); err != nil {
			t.Fatal(err)
		}
		if got := stub.similarCalls.Load() - before; got != 2 {
			t.Fatalf("Similar(%+v) made %d calls, want 2", q, got)
		}
	}
	before = stub.similarCalls.Load()
	if _, err := cached.Similar(ctx, "site-a", recommend.SimilarQuery{ID: "seed-1", UserID: userID}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Similar(ctx, "site-a", recommend.SimilarQuery{ID: "seed-1", AnonymousID: anonID}); err != nil {
		t.Fatal(err)
	}
	if _, err := cached.Similar(ctx, "site-a", recommend.SimilarQuery{ID: "seed-1"}); err != nil {
		t.Fatal(err)
	}
	if got := stub.similarCalls.Load() - before; got != 1 {
		t.Fatalf("Similar with non-excluded UserID/AnonymousID made %d calls, want 1", got)
	}
	stub.mu.Lock()
	if stub.lastSimilarQ.UserID != "" || stub.lastSimilarQ.AnonymousID != "" {
		t.Fatalf("Similar store received UserID=%q AnonymousID=%q, want both empty", stub.lastSimilarQ.UserID, stub.lastSimilarQ.AnonymousID)
	}
	stub.mu.Unlock()
}

func TestCachedEngineKeyDimensionsNeverCollide(t *testing.T) {
	stub := &stubEngine{}
	cached := recommend.NewCached(stub, recommend.CacheConfig{})
	ctx := t.Context()

	t1 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)

	rankingsCases := []struct {
		scope string
		q     recommend.RankingsQuery
	}{
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10}},
		{"site-b", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10}},
		{"site-a", recommend.RankingsQuery{System: "other", Type: "gallery", Limit: 10}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "video", Limit: 10}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 20}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Offset: 10}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Language: "en"}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Language: "ja"}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Country: "US"}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Country: "JP"}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, AllowedAccessTiers: []string{"free"}}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, AllowedAccessTiers: []string{"free", "pro"}}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Window: 24 * time.Hour}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, AllTime: true}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, From: &t1, To: &t2}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Filter: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}}}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, Filter: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "r18"}}}},
		{"site-a", recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10, FacetsRequested: []string{"tags"}}},
	}

	for i, tc := range rankingsCases {
		if _, err := cached.Rankings(ctx, tc.scope, tc.q); err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
	}
	if got := stub.rankingsCalls.Load(); got != int64(len(rankingsCases)) {
		t.Fatalf("distinct Rankings queries collided: storeCalls=%d, want %d", got, len(rankingsCases))
	}

	// Search: distinct queries, sorts, filters, and tiers never collide.
	searchCases := []struct {
		scope string
		q     recommend.SearchQuery
	}{
		{"site-a", recommend.SearchQuery{Query: "dragon", Sort: recommend.SortRelevance}},
		{"site-a", recommend.SearchQuery{Query: "dragon", Sort: recommend.SortNewest}},
		{"site-a", recommend.SearchQuery{Query: "mecha", Sort: recommend.SortRelevance}},
		{"site-b", recommend.SearchQuery{Query: "dragon", Sort: recommend.SortRelevance}},
		{"site-a", recommend.SearchQuery{Query: "dragon", AllowedAccessTiers: []string{"free"}}},
		{"site-a", recommend.SearchQuery{Query: "dragon", AllowedAccessTiers: []string{"vip"}}},
		{"site-a", recommend.SearchQuery{Query: "dragon", Offset: 24}},
	}
	for i, tc := range searchCases {
		if _, err := cached.Search(ctx, tc.scope, tc.q); err != nil {
			t.Fatalf("search case %d: %v", i, err)
		}
	}
	if got := stub.searchCalls.Load(); got != int64(len(searchCases)) {
		t.Fatalf("distinct Search queries collided: storeCalls=%d, want %d", got, len(searchCases))
	}
}

func TestCachedEngineDefensiveCloneProtectsCacheFromMutation(t *testing.T) {
	stub := &stubEngine{}
	cached := recommend.NewCached(stub, recommend.CacheConfig{})
	ctx := t.Context()

	r1, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{System: "contentkit"})
	if err != nil {
		t.Fatal(err)
	}
	// Mutate every mutable structure in r1.
	r1.Items[0].ID = "corrupted"
	r1.Items[0].Card["title"] = "corrupted"
	r1.Items[0].Card["nested"].(map[string]any)["k"] = "corrupted"
	r1.FacetCounts["tags"][0].Count = 999999
	r1.FacetCounts["injected"] = []recommend.FacetCount{{Value: "x", Count: 1}}

	// Concurrent readers all mutate their own copies under -race without corrupting each other or the cache.
	var wg sync.WaitGroup
	wg.Add(16)
	for i := range 16 {
		go func(idx int) {
			defer wg.Done()
			r, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{System: "contentkit"})
			if err != nil {
				t.Errorf("reader %d: %v", idx, err)
				return
			}
			if r.Items[0].ID == "corrupted" || r.Items[0].Card["title"] != "orig" {
				t.Errorf("reader %d saw mutated item: %+v", idx, r.Items[0])
			}
			if r.Items[0].Card["nested"].(map[string]any)["k"] != "v" {
				t.Errorf("reader %d saw mutated nested card: %+v", idx, r.Items[0].Card)
			}
			if r.FacetCounts["tags"][0].Count != 5 || len(r.FacetCounts["injected"]) != 0 {
				t.Errorf("reader %d saw mutated facets: %+v", idx, r.FacetCounts)
			}
			r.Items[0].ID = fmt.Sprintf("mut-%d", idx)
			r.Items[0].Card["title"] = fmt.Sprintf("mut-%d", idx)
			r.FacetCounts["tags"][0].Count = idx
		}(i)
	}
	wg.Wait()

	if stub.rankingsCalls.Load() != 1 {
		t.Fatalf("expected 1 store call, got %d", stub.rankingsCalls.Load())
	}
}

func TestCachedEngineNeverCachesErrors(t *testing.T) {
	errBoom := errors.New("db timeout")
	var fail atomic.Bool
	fail.Store(true)

	stub := &stubEngine{}
	stub.rankingsFn = func(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
		if fail.Load() {
			return recommend.RankingsResult{}, errBoom
		}
		return recommend.RankingsResult{
			RequestID: "ok-1",
			Items:     []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "g1"}},
			Total:     1,
			Model:     recommend.ModelBaselinePopularity,
		}, nil
	}

	cached := recommend.NewCached(stub, recommend.CacheConfig{})
	if _, err := cached.Rankings(t.Context(), "site-a", recommend.RankingsQuery{}); !errors.Is(err, errBoom) {
		t.Fatalf("first call err = %v, want errBoom", err)
	}
	if cached.Len() != 0 {
		t.Fatalf("cache Len after error = %d, want 0", cached.Len())
	}

	fail.Store(false)
	if _, err := cached.Rankings(t.Context(), "site-a", recommend.RankingsQuery{}); err != nil {
		t.Fatalf("second call err = %v", err)
	}
	if _, err := cached.Rankings(t.Context(), "site-a", recommend.RankingsQuery{}); err != nil {
		t.Fatalf("third call err = %v", err)
	}
	if got := stub.rankingsCalls.Load(); got != 2 {
		t.Fatalf("storeCalls = %d, want 2 (1 error + 1 cached success)", got)
	}
}

func TestCachedEngineBoundedMaxEntriesLRU(t *testing.T) {
	stub := &stubEngine{}
	const capLimit = 64
	cached := recommend.NewCached(stub, recommend.CacheConfig{MaxEntries: capLimit})
	ctx := t.Context()

	// Seed a hot query first, then flood with 500 unique queries while touching the hot query periodically.
	if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "hot-query"}); err != nil {
		t.Fatal(err)
	}
	for i := range 500 {
		if i%32 == 0 {
			if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "hot-query"}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: fmt.Sprintf("flood-%d", i)}); err != nil {
			t.Fatal(err)
		}
		if n := cached.Len(); n > capLimit {
			t.Fatalf("cache Len = %d exceeded MaxEntries=%d at iteration %d", n, capLimit, i)
		}
	}
	if cached.Len() != capLimit {
		t.Fatalf("cache Len = %d, want %d", cached.Len(), capLimit)
	}

	// hot-query must still be cached (LRU preserved it across the flood).
	before := stub.searchCalls.Load()
	if _, err := cached.Search(ctx, "site-a", recommend.SearchQuery{Query: "hot-query"}); err != nil {
		t.Fatal(err)
	}
	if stub.searchCalls.Load() != before {
		t.Fatalf("expected hot-query to remain resident via LRU, got miss")
	}
}

func TestCachedEngineDisabledAndNegativeTTL(t *testing.T) {
	stub := &stubEngine{}
	disabled := recommend.NewCached(stub, recommend.CacheConfig{Disabled: true})
	for range 3 {
		if _, err := disabled.Rankings(t.Context(), "site-a", recommend.RankingsQuery{}); err != nil {
			t.Fatal(err)
		}
	}
	if stub.rankingsCalls.Load() != 3 || disabled.Len() != 0 {
		t.Fatalf("Disabled cache: calls=%d len=%d, want 3/0", stub.rankingsCalls.Load(), disabled.Len())
	}

	// Negative TTL disables only that endpoint while others still cache.
	stub2 := &stubEngine{}
	partial := recommend.NewCached(stub2, recommend.CacheConfig{
		RankingsTTL: 30 * time.Second,
		SearchTTL:   -1,
	})
	for range 3 {
		if _, err := partial.Rankings(t.Context(), "site-a", recommend.RankingsQuery{}); err != nil {
			t.Fatal(err)
		}
		if _, err := partial.Search(t.Context(), "site-a", recommend.SearchQuery{Query: "dragon"}); err != nil {
			t.Fatal(err)
		}
	}
	if stub2.rankingsCalls.Load() != 1 || stub2.searchCalls.Load() != 3 {
		t.Fatalf("partial disable: rankings=%d search=%d, want 1/3", stub2.rankingsCalls.Load(), stub2.searchCalls.Load())
	}
}

func TestCachedEngineInvalidateScopeAndInflightRace(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var callNum atomic.Int64

	stub := &stubEngine{}
	stub.rankingsFn = func(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
		n := callNum.Add(1)
		if scope == "site-a" && n == 1 {
			close(started)
			<-release
		}
		return recommend.RankingsResult{
			RequestID: fmt.Sprintf("rk-%d", n),
			Items:     []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: fmt.Sprintf("%s-v%d", scope, n)}},
			Total:     1,
			Model:     recommend.ModelBaselinePopularity,
		}, nil
	}

	cached := recommend.NewCached(stub, recommend.CacheConfig{})
	ctx := t.Context()

	// Warm site-b so we verify InvalidateScope("site-a") leaves site-b intact.
	if _, err := cached.Rankings(ctx, "site-b", recommend.RankingsQuery{}); err != nil {
		t.Fatal(err)
	}
	callNum.Store(0) // reset so site-a call 1 triggers the gate

	// Start in-flight site-a read, invalidate site-a mid-flight, then release.
	done := make(chan recommend.RankingsResult, 1)
	go func() {
		res, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{})
		if err != nil {
			t.Errorf("in-flight Rankings: %v", err)
		}
		done <- res
	}()
	<-started
	cached.InvalidateScope("site-a")
	close(release)
	first := <-done
	if first.Items[0].ID != "site-a-v1" {
		t.Fatalf("first call = %+v, want site-a-v1", first.Items)
	}

	// Next site-a call MUST NOT serve stale site-a-v1 from cache!
	second, err := cached.Rankings(ctx, "site-a", recommend.RankingsQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if second.Items[0].ID != "site-a-v2" {
		t.Fatalf("second call after mid-flight invalidation = %+v, want fresh site-a-v2", second.Items)
	}

	// site-b remained cached throughout.
	beforeB := stub.rankingsCalls.Load()
	if _, err := cached.Rankings(ctx, "site-b", recommend.RankingsQuery{}); err != nil {
		t.Fatal(err)
	}
	if stub.rankingsCalls.Load() != beforeB {
		t.Fatalf("InvalidateScope(site-a) evicted site-b")
	}
}

func TestCachedEngineSingleflightCallerCancelDoesNotFailPeer(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	stub := &stubEngine{}
	stub.rankingsFn = func(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
		close(started)
		<-release
		if ctx.Err() != nil {
			return recommend.RankingsResult{}, ctx.Err()
		}
		return recommend.RankingsResult{
			RequestID: "rk-ok",
			Items:     []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "g1"}},
			Total:     1,
			Model:     recommend.ModelBaselinePopularity,
		}, nil
	}

	cached := recommend.NewCached(stub, recommend.CacheConfig{})

	ctxA, cancelA := context.WithCancel(t.Context())
	errChA := make(chan error, 1)
	go func() {
		_, err := cached.Rankings(ctxA, "site-a", recommend.RankingsQuery{})
		errChA <- err
	}()
	<-started

	resChB := make(chan recommend.RankingsResult, 1)
	errChB := make(chan error, 1)
	go func() {
		res, err := cached.Rankings(t.Context(), "site-a", recommend.RankingsQuery{})
		resChB <- res
		errChB <- err
	}()
	time.Sleep(15 * time.Millisecond)

	// Cancel leader A while B is waiting; A exits promptly and B still succeeds.
	cancelA()
	if err := <-errChA; !errors.Is(err, context.Canceled) {
		t.Fatalf("caller A err = %v, want context.Canceled", err)
	}
	close(release)
	if err := <-errChB; err != nil {
		t.Fatalf("caller B err = %v, want nil", err)
	}
	if res := <-resChB; len(res.Items) != 1 || res.Items[0].ID != "g1" {
		t.Fatalf("caller B res = %+v, want [g1]", res)
	}
	if stub.rankingsCalls.Load() != 1 {
		t.Fatalf("storeCalls = %d, want 1", stub.rankingsCalls.Load())
	}
}
