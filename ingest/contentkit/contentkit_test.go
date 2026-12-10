package contentkit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/recommend"
)

// Compile-time checks that *client.Client satisfies both CatalogSink and RankingsSource.
var (
	_ CatalogSink    = (*client.Client)(nil)
	_ RankingsSource = (*client.Client)(nil)
)

type stubEventSource struct {
	mu      sync.Mutex
	pages   []EventPage
	errs    []error
	calls   []eventListCall
	callIdx int
}

type eventListCall struct {
	after string
	limit int
	types []string
}

func (s *stubEventSource) ListEvents(_ context.Context, after string, limit int, types []string) (EventPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, eventListCall{
		after: after,
		limit: limit,
		types: append([]string(nil), types...),
	})
	idx := s.callIdx
	s.callIdx++
	if idx < len(s.errs) && s.errs[idx] != nil {
		return EventPage{}, s.errs[idx]
	}
	if idx < len(s.pages) {
		return s.pages[idx], nil
	}
	return EventPage{Events: []EventRecord{}, NextCursor: after}, nil
}

type stubCatalogSink struct {
	mu        sync.Mutex
	upserted  []catalog.Item
	deleted   []catalog.DeleteRef
	upsertErr error
	deleteErr error
}

func (s *stubCatalogSink) UpsertCatalogItems(_ context.Context, items ...catalog.Item) (client.BatchResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.upsertErr != nil {
		return client.BatchResult{Rejected: []client.BatchRejection{}}, s.upsertErr
	}
	s.upserted = append(s.upserted, items...)
	return client.BatchResult{Accepted: len(items), Rejected: []client.BatchRejection{}}, nil
}

func (s *stubCatalogSink) DeleteCatalogItems(_ context.Context, refs ...catalog.DeleteRef) (client.BatchResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleteErr != nil {
		return client.BatchResult{Rejected: []client.BatchRejection{}}, s.deleteErr
	}
	s.deleted = append(s.deleted, refs...)
	return client.BatchResult{Accepted: len(refs), Rejected: []client.BatchRejection{}}, nil
}

func TestCatalogSyncerCoalescing(t *testing.T) {
	now := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
	src := &stubEventSource{
		pages: []EventPage{
			{
				Events: []EventRecord{
					// gallery/gal_1: published -> updated -> deleted => final action DELETE (must not hydrate!)
					{ID: "e1", Type: EventContentPublished, Kind: "gallery", ContentID: "gal_1"},
					{ID: "e2", Type: EventContentUpdated, Kind: "gallery", ContentID: "gal_1"},
					{ID: "e3", Type: EventContentDeleted, Kind: "gallery", ContentID: "gal_1"},
					// gallery/gal_2: deleted -> restored => final action UPSERT (must not delete!)
					{ID: "e4", Type: EventContentDeleted, Kind: "gallery", ContentID: "gal_2"},
					{ID: "e5", Type: EventContentRestored, Kind: "gallery", ContentID: "gal_2"},
					// video/vid_1: created -> updated => final action UPSERT
					{ID: "e6", Type: EventContentCreated, Kind: "video", ContentID: "vid_1"},
					{ID: "e7", Type: EventContentUpdated, Kind: "video", ContentID: "vid_1"},
					// gallery/gal_3: unpublished => DELETE
					{ID: "e8", Type: EventContentUnpublished, Kind: "gallery", ContentID: "gal_3"},
					// gallery/gal_4: purged => DELETE
					{ID: "e9", Type: EventContentPurged, Kind: "gallery", ContentID: "gal_4"},
					// Unrecognized & incomplete events => ignored cleanly
					{ID: "e10", Type: "entity.merged", Kind: "artist", EntityID: "ent_1", MergedInto: "ent_2"},
					{ID: "e11", Type: EventContentUpdated, Kind: "", ContentID: "missing_kind"},
				},
				NextCursor: "cur_11",
				HasMore:    false,
			},
		},
	}

	var hydratedRefs []ContentRef
	hydrator := ItemHydratorFunc(func(_ context.Context, refs []ContentRef) ([]catalog.Item, error) {
		hydratedRefs = append(hydratedRefs, refs...)
		out := make([]catalog.Item, 0, len(refs))
		for _, r := range refs {
			pub := now
			out = append(out, catalog.Item{
				// Deliberately leave System empty to verify DefaultSystem ("contentkit") is filled.
				Type:        r.Kind,
				ID:          r.ContentID,
				Title:       "Title " + r.ContentID,
				Tags:        []string{"sci-fi"},
				PublishedAt: &pub,
				Active:      true,
			})
		}
		return out, nil
	})

	sink := &stubCatalogSink{}
	var savedCursors []string
	syncer, err := NewCatalogSyncer(CatalogSyncerConfig{
		Source:   src,
		Hydrator: hydrator,
		Sink:     sink,
		SaveCursor: func(_ context.Context, c string) error {
			savedCursors = append(savedCursors, c)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewCatalogSyncer: %v", err)
	}

	stats, err := syncer.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}

	if stats.EventsSeen != 11 || stats.Upserted != 2 || stats.Deleted != 3 || stats.Ignored != 2 || stats.Cursor != "cur_11" {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	wantHydrated := []ContentRef{
		{Kind: "gallery", ContentID: "gal_2"},
		{Kind: "video", ContentID: "vid_1"},
	}
	if !slices.Equal(hydratedRefs, wantHydrated) {
		t.Fatalf("hydrated refs = %+v, want %+v", hydratedRefs, wantHydrated)
	}

	if len(sink.upserted) != 2 {
		t.Fatalf("upserted len = %d, want 2", len(sink.upserted))
	}
	for _, item := range sink.upserted {
		if item.System != DefaultSystem {
			t.Fatalf("item %s system = %q, want %q", item.ID, item.System, DefaultSystem)
		}
	}

	wantDeleted := []catalog.DeleteRef{
		{System: DefaultSystem, Type: "gallery", ID: "gal_1"},
		{System: DefaultSystem, Type: "gallery", ID: "gal_3"},
		{System: DefaultSystem, Type: "gallery", ID: "gal_4"},
	}
	if !slices.Equal(sink.deleted, wantDeleted) {
		t.Fatalf("deleted refs = %+v, want %+v", sink.deleted, wantDeleted)
	}
	if !slices.Equal(savedCursors, []string{"cur_11"}) || syncer.Cursor() != "cur_11" {
		t.Fatalf("savedCursors = %v, Cursor() = %q", savedCursors, syncer.Cursor())
	}
}

func TestCatalogSyncerRetainsCursorOnSinkError(t *testing.T) {
	persisted := "cur_initial"
	saveCalls := 0
	src := &stubEventSource{
		pages: []EventPage{
			{
				Events: []EventRecord{
					{ID: "e1", Type: EventContentPublished, Kind: "gallery", ContentID: "gal_1"},
					{ID: "e2", Type: EventContentDeleted, Kind: "gallery", ContentID: "gal_2"},
				},
				NextCursor: "cur_next",
			},
			{
				Events: []EventRecord{
					{ID: "e1", Type: EventContentPublished, Kind: "gallery", ContentID: "gal_1"},
					{ID: "e2", Type: EventContentDeleted, Kind: "gallery", ContentID: "gal_2"},
				},
				NextCursor: "cur_next",
			},
		},
	}

	hydrator := ItemHydratorFunc(func(_ context.Context, refs []ContentRef) ([]catalog.Item, error) {
		return []catalog.Item{{Type: refs[0].Kind, ID: refs[0].ContentID, Title: "T", Active: true}}, nil
	})

	sink := &stubCatalogSink{upsertErr: errors.New("db unavailable")}
	syncer, err := NewCatalogSyncer(CatalogSyncerConfig{
		Source:   src,
		Hydrator: hydrator,
		Sink:     sink,
		LoadCursor: func(context.Context) (string, error) {
			return persisted, nil
		},
		SaveCursor: func(_ context.Context, c string) error {
			saveCalls++
			persisted = c
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewCatalogSyncer: %v", err)
	}

	if _, err := syncer.PollOnce(context.Background()); err == nil {
		t.Fatal("expected PollOnce error on upsert failure")
	}
	if persisted != "cur_initial" || saveCalls != 0 || syncer.Cursor() != "cur_initial" {
		t.Fatalf("cursor advanced despite upsert error: persisted=%q saveCalls=%d mem=%q", persisted, saveCalls, syncer.Cursor())
	}

	// Now succeed on upsert, fail on delete -> cursor must STILL not advance.
	sink.upsertErr = nil
	sink.deleteErr = errors.New("delete failed")
	if _, err := syncer.PollOnce(context.Background()); err == nil {
		t.Fatal("expected PollOnce error on delete failure")
	}
	if persisted != "cur_initial" || saveCalls != 0 || syncer.Cursor() != "cur_initial" {
		t.Fatalf("cursor advanced despite delete error: persisted=%q saveCalls=%d mem=%q", persisted, saveCalls, syncer.Cursor())
	}
}

func TestCatalogSyncerCursorExpiredResync(t *testing.T) {
	persisted := "cur_expired"
	resyncCount := 0
	src := &stubEventSource{
		errs: []error{
			&HTTPError{StatusCode: http.StatusGone, Code: "event_cursor_expired", Message: "cursor aged out"},
			nil,
		},
		pages: []EventPage{
			{},
			{
				Events:     []EventRecord{{ID: "e1", Type: EventContentPublished, Kind: "gallery", ContentID: "gal_fresh"}},
				NextCursor: "cur_fresh_1",
			},
		},
	}

	hydrator := ItemHydratorFunc(func(_ context.Context, refs []ContentRef) ([]catalog.Item, error) {
		return []catalog.Item{{Type: refs[0].Kind, ID: refs[0].ContentID, Title: "Fresh", Active: true}}, nil
	})
	sink := &stubCatalogSink{}

	syncer, err := NewCatalogSyncer(CatalogSyncerConfig{
		Source:   src,
		Hydrator: hydrator,
		Sink:     sink,
		LoadCursor: func(context.Context) (string, error) {
			return persisted, nil
		},
		SaveCursor: func(_ context.Context, c string) error {
			persisted = c
			return nil
		},
		OnCursorExpired: func(context.Context) error {
			resyncCount++
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewCatalogSyncer: %v", err)
	}

	stats, err := syncer.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce on expired cursor: %v", err)
	}
	if !stats.CursorReset || resyncCount != 1 || persisted != "" || syncer.Cursor() != "" {
		t.Fatalf("unexpected reset state: stats=%+v resync=%d persisted=%q mem=%q", stats, resyncCount, persisted, syncer.Cursor())
	}

	// Next poll starts cleanly from empty cursor "".
	stats2, err := syncer.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("second PollOnce: %v", err)
	}
	if stats2.Upserted != 1 || stats2.Cursor != "cur_fresh_1" || persisted != "cur_fresh_1" {
		t.Fatalf("unexpected second poll stats: %+v persisted=%q", stats2, persisted)
	}
	if src.calls[0].after != "cur_expired" || src.calls[1].after != "" {
		t.Fatalf("unexpected ListEvents cursors: %+v", src.calls)
	}
}

func TestCatalogSyncerRunDrainsHasMore(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	src := &stubEventSource{
		pages: []EventPage{
			{Events: []EventRecord{{ID: "e1", Type: EventContentPublished, Kind: "gallery", ContentID: "g1"}}, NextCursor: "c1", HasMore: true},
			{Events: []EventRecord{{ID: "e2", Type: EventContentPublished, Kind: "gallery", ContentID: "g2"}}, NextCursor: "c2", HasMore: false},
		},
	}
	hydrator := ItemHydratorFunc(func(_ context.Context, refs []ContentRef) ([]catalog.Item, error) {
		if calls.Add(1) >= 2 {
			cancel()
		}
		return []catalog.Item{{Type: refs[0].Kind, ID: refs[0].ContentID, Title: refs[0].ContentID, Active: true}}, nil
	})
	sink := &stubCatalogSink{}

	syncer, err := NewCatalogSyncer(CatalogSyncerConfig{
		Source:          src,
		Hydrator:        hydrator,
		Sink:            sink,
		PollInterval:    time.Hour, // must drain page 2 immediately without waiting for ticker
		MaxPagesPerTick: 5,
	})
	if err != nil {
		t.Fatalf("NewCatalogSyncer: %v", err)
	}

	err = syncer.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if len(sink.upserted) != 2 || syncer.Cursor() != "c2" {
		t.Fatalf("expected 2 upserted and cursor c2, got %d and %q", len(sink.upserted), syncer.Cursor())
	}
}

func TestHTTPEventSource(t *testing.T) {
	t.Run("query params, bearer token, and page decoding", func(t *testing.T) {
		var gotAuth, gotAfter, gotLimit, gotLegacyTypes, gotPath string
		var gotTypes []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotPath = r.URL.Path
			gotAfter = r.URL.Query().Get("after")
			gotLimit = r.URL.Query().Get("limit")
			gotLegacyTypes = r.URL.Query().Get("types")
			gotTypes = append([]string(nil), r.URL.Query()["type"]...)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(EventPage{
				Events: []EventRecord{
					{ID: "evt_1", Version: 1, Type: EventContentPublished, Kind: "gallery", ContentID: "gal_9", Scope: "site-a"},
				},
				NextCursor:       "cur_9",
				HasMore:          true,
				RetentionSeconds: 604800,
			})
		}))
		defer srv.Close()

		src, err := NewHTTPEventSource(HTTPEventSourceConfig{
			BaseURL:     srv.URL + "/",
			BearerToken: "ck_secret_tok",
		})
		if err != nil {
			t.Fatalf("NewHTTPEventSource: %v", err)
		}

		page, err := src.ListEvents(context.Background(), "cur_8", 50, []string{EventContentPublished, EventContentDeleted})
		if err != nil {
			t.Fatalf("ListEvents: %v", err)
		}
		if gotPath != "/v1/events" || gotAuth != "Bearer ck_secret_tok" || gotAfter != "cur_8" || gotLimit != "50" ||
			gotLegacyTypes != "" || !slices.Equal(gotTypes, []string{EventContentPublished, EventContentDeleted}) {
			t.Fatalf("unexpected request: path=%q auth=%q after=%q limit=%q legacyTypes=%q type=%v", gotPath, gotAuth, gotAfter, gotLimit, gotLegacyTypes, gotTypes)
		}
		if len(page.Events) != 1 || page.NextCursor != "cur_9" || !page.HasMore || page.RetentionSeconds != 604800 {
			t.Fatalf("unexpected page: %+v", page)
		}
	})

	t.Run("410 event_cursor_expired maps to ErrCursorExpired", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusGone)
			_, _ = w.Write([]byte(`{"error":{"code":"event_cursor_expired","message":"cursor older than retention"}}`))
		}))
		defer srv.Close()

		src, err := NewHTTPEventSource(HTTPEventSourceConfig{BaseURL: srv.URL})
		if err != nil {
			t.Fatalf("NewHTTPEventSource: %v", err)
		}
		_, err = src.ListEvents(context.Background(), "old_cursor", 10, nil)
		if !errors.Is(err, ErrCursorExpired) {
			t.Fatalf("err = %v, want errors.Is(_, ErrCursorExpired)", err)
		}
		var httpErr *HTTPError
		if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusGone || httpErr.Code != "event_cursor_expired" {
			t.Fatalf("unexpected HTTPError: %+v", httpErr)
		}
	})

	t.Run("redirects are never followed", func(t *testing.T) {
		var targetHit atomic.Bool
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHit.Store(true)
			w.WriteHeader(http.StatusOK)
		}))
		defer target.Close()

		redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/v1/events", http.StatusFound)
		}))
		defer redirector.Close()

		src, err := NewHTTPEventSource(HTTPEventSourceConfig{
			BaseURL:     redirector.URL,
			BearerToken: "secret_never_leak",
		})
		if err != nil {
			t.Fatalf("NewHTTPEventSource: %v", err)
		}
		_, err = src.ListEvents(context.Background(), "", 10, nil)
		if err == nil {
			t.Fatal("expected error on redirect")
		}
		if targetHit.Load() {
			t.Fatal("redirect target was contacted; Authorization header could leak")
		}
	})
}

type stubRankingsSource struct {
	mu      sync.Mutex
	calls   int
	fn      func(ctx context.Context, q recommend.RankingsQuery) (recommend.RankingsResult, error)
}

func (s *stubRankingsSource) Rankings(ctx context.Context, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
	s.mu.Lock()
	s.calls++
	fn := s.fn
	s.mu.Unlock()
	return fn(ctx, q)
}

func (s *stubRankingsSource) CallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestLazyRankingsCacheHitMissTTLExpiryAndCallbacks(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	version := 0
	src := &stubRankingsSource{
		fn: func(_ context.Context, _ recommend.RankingsQuery) (recommend.RankingsResult, error) {
			version++
			return recommend.RankingsResult{
				Model:       "baseline_v1",
				GeneratedAt: getNow(),
				Items: []recommend.RankedItem{
					{System: "contentkit", Type: "gallery", ID: "g1", Score: float64(version)},
					{System: "contentkit", Type: "gallery", ID: "g2", Score: 0.5},
				},
			}, nil
		},
	}

	var snapshots [][]string
	var refreshes int
	cache, err := NewLazyRankingsCache(LazyRankingsCacheConfig{
		Source: src,
		TTL:    5 * time.Minute,
		Now:    getNow,
		SnapshotWriter: func(_ context.Context, _ string, ids []string) error {
			snapshots = append(snapshots, append([]string(nil), ids...))
			return nil
		},
		OnRefresh: func(_ context.Context, _ string, _ recommend.RankingsResult) error {
			refreshes++
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewLazyRankingsCache: %v", err)
	}

	q := recommend.RankingsQuery{System: "contentkit", Type: "gallery", Window: 7 * 24 * time.Hour, Limit: 20}

	// 1. Cold miss -> fetches from Source and invokes SnapshotWriter + OnRefresh.
	res1, err := cache.Get(context.Background(), "trending:7d", q)
	if err != nil {
		t.Fatalf("Get miss: %v", err)
	}
	if src.CallCount() != 1 || refreshes != 1 || len(snapshots) != 1 || !slices.Equal(snapshots[0], []string{"g1", "g2"}) {
		t.Fatalf("unexpected refresh state: calls=%d refreshes=%d snapshots=%v", src.CallCount(), refreshes, snapshots)
	}
	// Mutating returned slice must not corrupt cache.
	res1.Items[0].ID = "mutated"

	// 2. Warm hit within TTL -> zero additional Source calls, unmutated cache.
	advance(4 * time.Minute)
	res2, err := cache.Get(context.Background(), "trending:7d", q)
	if err != nil {
		t.Fatalf("Get hit: %v", err)
	}
	if src.CallCount() != 1 || res2.Items[0].ID != "g1" || res2.Items[0].Score != 1 {
		t.Fatalf("unexpected hit result: calls=%d res=%+v", src.CallCount(), res2)
	}

	// 3. After TTL expiry -> re-fetches from Source.
	advance(2 * time.Minute)
	res3, err := cache.Get(context.Background(), "trending:7d", q)
	if err != nil {
		t.Fatalf("Get after TTL: %v", err)
	}
	if src.CallCount() != 2 || refreshes != 2 || res3.Items[0].Score != 2 {
		t.Fatalf("expected refresh after TTL: calls=%d refreshes=%d res=%+v", src.CallCount(), refreshes, res3)
	}

	// 4. Explicit Invalidate forces next Get to refresh.
	cache.Invalidate("trending:7d")
	res4, err := cache.Get(context.Background(), "trending:7d", q)
	if err != nil {
		t.Fatalf("Get after Invalidate: %v", err)
	}
	if src.CallCount() != 3 || res4.Items[0].Score != 3 {
		t.Fatalf("expected refresh after Invalidate: calls=%d res=%+v", src.CallCount(), res4)
	}

	// 5. InvalidateAll evicts all keys.
	cache.InvalidateAll()
	if _, err := cache.Get(context.Background(), "trending:7d", q); err != nil {
		t.Fatalf("Get after InvalidateAll: %v", err)
	}
	if src.CallCount() != 4 {
		t.Fatalf("expected 4 calls after InvalidateAll, got %d", src.CallCount())
	}
}

func TestLazyRankingsCacheSingleflightDeduplication(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	src := &stubRankingsSource{
		fn: func(_ context.Context, _ recommend.RankingsQuery) (recommend.RankingsResult, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			<-release
			return recommend.RankingsResult{
				Model: "baseline_v1",
				Items: []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "hot_1", Score: 99}},
			}, nil
		},
	}

	cache, err := NewLazyRankingsCache(LazyRankingsCacheConfig{
		Source: src,
		TTL:    5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewLazyRankingsCache: %v", err)
	}

	const workers = 20
	q := recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 10}
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	ids := make(chan string, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := cache.Get(context.Background(), "trending:hot", q)
			if err != nil {
				errs <- err
				return
			}
			ids <- res.Items[0].ID
		}()
	}

	<-started
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	close(ids)

	for err := range errs {
		t.Fatalf("concurrent Get error: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected exactly 1 singleflight Source call, got %d", calls.Load())
	}
	count := 0
	for id := range ids {
		if id != "hot_1" {
			t.Fatalf("unexpected item id %q", id)
		}
		count++
	}
	if count != workers {
		t.Fatalf("received %d results, want %d", count, workers)
	}
}

func TestLazyRankingsCacheStaleFallback(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	failErr := errors.New("ui server timeout")
	shouldFail := false
	src := &stubRankingsSource{
		fn: func(_ context.Context, _ recommend.RankingsQuery) (recommend.RankingsResult, error) {
			if shouldFail {
				return recommend.RankingsResult{}, failErr
			}
			return recommend.RankingsResult{
				Model: "baseline_v1",
				Items: []recommend.RankedItem{{System: "contentkit", Type: "gallery", ID: "g_stale", Score: 10}},
			}, nil
		},
	}

	var reported []error
	cache, err := NewLazyRankingsCache(LazyRankingsCacheConfig{
		Source:   src,
		TTL:      5 * time.Minute,
		MaxStale: 10 * time.Minute,
		Now:      getNow,
		OnError: func(_ context.Context, _ string, err error) {
			reported = append(reported, err)
		},
	})
	if err != nil {
		t.Fatalf("NewLazyRankingsCache: %v", err)
	}

	q := recommend.RankingsQuery{System: "contentkit", Type: "gallery"}
	if _, err := cache.Get(context.Background(), "home", q); err != nil {
		t.Fatalf("initial Get: %v", err)
	}

	// Expire TTL (5m) while still inside MaxStale (10m) and fail Source.
	advance(6 * time.Minute)
	shouldFail = true
	res, err := cache.Get(context.Background(), "home", q)
	if err != nil {
		t.Fatalf("expected stale fallback without error, got %v", err)
	}
	if len(res.Items) != 1 || res.Items[0].ID != "g_stale" {
		t.Fatalf("unexpected stale result: %+v", res)
	}
	if len(reported) != 1 || !errors.Is(reported[0], failErr) {
		t.Fatalf("expected OnError to receive failErr, got %v", reported)
	}

	// Expire beyond TTL + MaxStale (15m total) -> must surface the Source error.
	advance(10 * time.Minute)
	if _, err := cache.Get(context.Background(), "home", q); !errors.Is(err, failErr) {
		t.Fatalf("expected failErr after MaxStale expired, got %v", err)
	}
}

type stubUnpublishSink struct {
	stubCatalogSink
	unpublished []catalog.DeleteRef
}

func (s *stubUnpublishSink) UnpublishCatalogItems(_ context.Context, refs ...catalog.DeleteRef) (client.BatchResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unpublished = append(s.unpublished, refs...)
	return client.BatchResult{Accepted: len(refs), Rejected: []client.BatchRejection{}}, nil
}

func TestCatalogSyncerVersionEventsAndUnpublishDistinction(t *testing.T) {
	src := &stubEventSource{
		pages: []EventPage{
			{
				Events: []EventRecord{
					// Version events re-hydrate parent ContentID.
					{ID: "e1", Type: EventVersionPublished, Kind: "gallery", ContentID: "g_live", VersionID: "v1"},
					{ID: "e2", Type: EventVersionDeleted, Kind: "gallery", ContentID: "g_gone", VersionID: "v2"},
					{ID: "e3", Type: EventVersionAudienceReleased, Kind: "gallery", ContentID: "g_inactive", VersionID: "v3"},
					{ID: "e4", Type: EventVersionPublicationCompleted, Kind: "gallery", ContentID: "g_live", VersionID: "v4"},
					// content.unpublished -> UnpublishCatalogItems; content.deleted/purged -> DeleteCatalogItems.
					{ID: "e5", Type: EventContentUnpublished, Kind: "gallery", ContentID: "g_unpub"},
					{ID: "e6", Type: EventContentDeleted, Kind: "gallery", ContentID: "g_del"},
					{ID: "e7", Type: EventContentPurged, Kind: "gallery", ContentID: "g_purge"},
				},
				NextCursor: "cur_v1",
			},
		},
	}

	hydrator := ItemHydratorFunc(func(_ context.Context, refs []ContentRef) ([]catalog.Item, error) {
		// Return active item for g_live, inactive item for g_inactive, omit g_gone (no live version).
		return []catalog.Item{
			{Type: "gallery", ID: "g_live", Title: "Live Gallery", Active: true},
			{Type: "gallery", ID: "g_inactive", Title: "Now Inactive", Active: false},
		}, nil
	})
	sink := &stubUnpublishSink{}
	syncer, err := NewCatalogSyncer(CatalogSyncerConfig{
		Source:   src,
		Hydrator: hydrator,
		Sink:     sink,
	})
	if err != nil {
		t.Fatalf("NewCatalogSyncer: %v", err)
	}

	stats, err := syncer.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if stats.Upserted != 1 || stats.Unpublished != 3 || stats.Deleted != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if len(sink.upserted) != 1 || sink.upserted[0].ID != "g_live" {
		t.Fatalf("upserted = %+v", sink.upserted)
	}
	wantUnpub := []catalog.DeleteRef{
		{System: DefaultSystem, Type: "gallery", ID: "g_unpub"},
		{System: DefaultSystem, Type: "gallery", ID: "g_inactive"},
		{System: DefaultSystem, Type: "gallery", ID: "g_gone"},
	}
	if !slices.Equal(sink.unpublished, wantUnpub) {
		t.Fatalf("unpublished = %+v, want %+v", sink.unpublished, wantUnpub)
	}
	wantDel := []catalog.DeleteRef{
		{System: DefaultSystem, Type: "gallery", ID: "g_del"},
		{System: DefaultSystem, Type: "gallery", ID: "g_purge"},
	}
	if !slices.Equal(sink.deleted, wantDel) {
		t.Fatalf("deleted = %+v, want %+v", sink.deleted, wantDel)
	}
}

func TestProjectCardHTTPContentSourceAndBackfiller(t *testing.T) {
	pages := 48
	likes := 99
	pub := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)

	card := ContentCard{
		ID:       "gal_proj",
		Kind:     "gallery",
		Code:     "g123",
		Path:     "/en/g/g123/starlight",
		Title:    "Starlight",
		Aliases:  []string{"スターライト"},
		Excerpt:  "Sci-fi artbook",
		Language: "en",
		Cover:    []map[string]any{{"url": "https://cdn.example/c.webp", "w": 400}},
		Version: ContentCardVersion{
			Languages: []string{"en", "ja"},
			Traits:    []string{"full_color"},
			Pages:     &pages,
		},
		Entities: map[string][]EntityChip{
			"tags":    {{ID: "t1", Slug: "sci-fi", Name: "Sci-Fi"}},
			"artists": {{ID: "a1", Slug: "studio-nova", Name: "Studio Nova"}},
		},
		Counts:     ContentCardCounts{Likes: &likes},
		Access:     ContentCardAccess{Level: "tier", Tiers: []string{"supporter"}},
		Attributes: map[string]any{"rating": "all_ages", "volume": 2},
		PublishedAt: &pub,
	}
	projected := ProjectCard(card)
	if projected.System != DefaultSystem || projected.Type != "gallery" || projected.ID != "gal_proj" || !projected.Active {
		t.Fatalf("unexpected projected core fields: %+v", projected)
	}
	if !slices.Equal(projected.Aliases, []string{"スターライト"}) ||
		!slices.Equal(projected.Tags, []string{"sci-fi"}) ||
		!slices.Equal(projected.Creators, []string{"studio-nova"}) ||
		!slices.Equal(projected.Facets["rating"], []string{"all_ages"}) ||
		!slices.Equal(projected.Facets["trait"], []string{"full_color"}) ||
		projected.NumericFacets["pages"] != 48 ||
		projected.NumericFacets["likes"] != 99 ||
		projected.NumericFacets["volume"] != 2 ||
		projected.Card["code"] != "g123" {
		t.Fatalf("unexpected projected facets/card: %+v", projected)
	}

	// Test HTTPContentSource (ListContents + FetchCatalogItems) and CatalogBackfiller.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/contents" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if ids := r.URL.Query().Get("ids"); ids != "" {
			_ = json.NewEncoder(w).Encode(ContentPage{Contents: []ContentCard{card}})
			return
		}
		switch r.URL.Query().Get("cursor") {
		case "":
			_ = json.NewEncoder(w).Encode(ContentPage{
				Contents:   []ContentCard{card},
				NextCursor: "page_2",
			})
		case "page_2":
			_ = json.NewEncoder(w).Encode(ContentPage{
				Contents: []ContentCard{{ID: "gal_deleted", Kind: "gallery", Title: "Deleted", Deleted: true}},
			})
		}
	}))
	defer srv.Close()

	contentSrc, err := NewHTTPContentSource(HTTPContentSourceConfig{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("NewHTTPContentSource: %v", err)
	}
	hydrated, err := contentSrc.FetchCatalogItems(context.Background(), []ContentRef{{Kind: "gallery", ContentID: "gal_proj"}})
	if err != nil || len(hydrated) != 1 || hydrated[0].ID != "gal_proj" {
		t.Fatalf("FetchCatalogItems = %+v err=%v", hydrated, err)
	}

	sink := &stubUnpublishSink{}
	backfiller, err := NewCatalogBackfiller(CatalogBackfillerConfig{
		Lister: contentSrc,
		Sink:   sink,
		Kinds:  []string{"gallery"},
	})
	if err != nil {
		t.Fatalf("NewCatalogBackfiller: %v", err)
	}

	// Wire backfiller.OnCursorExpired directly into CatalogSyncerConfig.OnCursorExpired.
	expSrc := &stubEventSource{
		errs: []error{&HTTPError{StatusCode: http.StatusGone, Code: "event_cursor_expired"}},
	}
	syncer, err := NewCatalogSyncer(CatalogSyncerConfig{
		Source:          expSrc,
		Hydrator:        contentSrc,
		Sink:            sink,
		OnCursorExpired: backfiller.OnCursorExpired,
	})
	if err != nil {
		t.Fatalf("NewCatalogSyncer: %v", err)
	}
	stats, err := syncer.PollOnce(context.Background())
	if err != nil || !stats.CursorReset {
		t.Fatalf("PollOnce expired cursor with CatalogBackfiller: stats=%+v err=%v", stats, err)
	}
	if len(sink.upserted) != 1 || sink.upserted[0].ID != "gal_proj" || len(sink.unpublished) != 1 || sink.unpublished[0].ID != "gal_deleted" {
		t.Fatalf("unexpected backfill sink state: upserted=%+v unpublished=%+v", sink.upserted, sink.unpublished)
	}
}

func TestRankingsQueryFingerprintCoversFilterAndAllFacets(t *testing.T) {
	base := recommend.RankingsQuery{System: "contentkit", Type: "gallery", Limit: 20}
	fpBase := rankingsQueryFingerprint(base)

	variants := []recommend.RankingsQuery{
		{System: "contentkit", Type: "gallery", Limit: 20, Creators: []string{"nova"}},
		{System: "contentkit", Type: "gallery", Limit: 20, AllowedAccessTiers: []string{"vip"}},
		{System: "contentkit", Type: "gallery", Limit: 20, Country: "JP"},
		{System: "contentkit", Type: "gallery", Limit: 20, ExcludeIDs: []string{"g1"}},
		{System: "contentkit", Type: "gallery", Limit: 20, Filter: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}}},
	}
	for i, v := range variants {
		if fp := rankingsQueryFingerprint(v); fp == fpBase {
			t.Fatalf("variant %d produced same fingerprint as base", i)
		}
	}

	// Canonical equivalence: different slice order in Filter/Creators produces identical fingerprint.
	qA := recommend.RankingsQuery{
		Creators: []string{"B", "a"},
		Filter:   &catalog.Filter{TagIn: []string{"Sci-Fi", "action"}},
	}
	qB := recommend.RankingsQuery{
		Creators: []string{"a", "b"},
		Filter:   &catalog.Filter{TagIn: []string{"action", "sci-fi"}},
	}
	if rankingsQueryFingerprint(qA) != rankingsQueryFingerprint(qB) {
		t.Fatalf("expected identical fingerprint for canonically equivalent queries")
	}
}
