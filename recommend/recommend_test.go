package recommend_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/recommend"
)

const (
	testScope   = "site-main"
	testAliceID = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	testBobID   = "7a8b9c0d-1e2f-4a3b-8c5d-6e7f8a9b0c1d"
)

type memCatalog struct {
	items map[string]catalog.Item
}

func newMemCatalog() *memCatalog {
	return &memCatalog{items: map[string]catalog.Item{}}
}

func (m *memCatalog) key(scope, system, kind, id string) string {
	return scope + "|" + system + "|" + kind + "|" + id
}

func (m *memCatalog) Upsert(_ context.Context, scope string, items ...catalog.Item) error {
	for _, it := range items {
		v, err := catalog.ValidateItem(it)
		if err != nil {
			return err
		}
		v.Scope = scope
		m.items[m.key(scope, v.System, v.Type, v.ID)] = v
	}
	return nil
}

func (m *memCatalog) Delete(_ context.Context, scope string, refs ...catalog.DeleteRef) error {
	for _, r := range refs {
		delete(m.items, m.key(scope, r.System, r.Type, r.ID))
	}
	return nil
}

func (m *memCatalog) Get(_ context.Context, scope, system, itemType, id string) (catalog.Item, error) {
	it, ok := m.items[m.key(scope, system, itemType, id)]
	if !ok {
		return catalog.Item{}, catalog.ErrNotFound
	}
	return it, nil
}

func (m *memCatalog) List(_ context.Context, scope string, filter catalog.ListFilter) (catalog.ItemPage, error) {
	f, err := catalog.ValidateListFilter(filter)
	if err != nil {
		return catalog.ItemPage{Items: []catalog.Item{}}, err
	}
	out := []catalog.Item{}
	for _, it := range m.items {
		if it.Scope != scope {
			continue
		}
		if f.System != "" && it.System != f.System {
			continue
		}
		if f.Type != "" && it.Type != f.Type {
			continue
		}
		if f.Language != "" && it.Language != f.Language {
			continue
		}
		if f.ActiveOnly && !it.Active {
			continue
		}
		if len(f.Tags) > 0 {
			ok := true
			for _, t := range f.Tags {
				if !slices.Contains(it.Tags, t) {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
		}
		if len(f.Creators) > 0 {
			ok := false
			for _, c := range f.Creators {
				if slices.Contains(it.Creators, c) {
					ok = true
					break
				}
			}
			if !ok {
				continue
			}
		}
		if len(f.AllowedAccessTiers) > 0 && len(it.AccessTiers) > 0 {
			ok := false
			for _, tier := range it.AccessTiers {
				if slices.Contains(f.AllowedAccessTiers, tier) {
					ok = true
					break
				}
			}
			if !ok {
				continue
			}
		}
		if f.Country != "" && slices.Contains(it.BlockedCountries, f.Country) {
			continue
		}
		out = append(out, it)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	hasMore := false
	if len(out) > f.Limit {
		out = out[:f.Limit]
		hasMore = true
	}
	return catalog.ItemPage{Items: out, HasMore: hasMore}, nil
}

type memBehavior struct {
	events []behavior.Event
}

func (m *memBehavior) add(ev behavior.EventInput) {
	v, err := behavior.Validate(ev)
	if err != nil {
		panic(err)
	}
	v.ID = uuid.NewString()
	m.events = append(m.events, v)
}

func (m *memBehavior) filter(scope string, opts behavior.ListOptions, match func(behavior.Event) bool) []behavior.Event {
	out := []behavior.Event{}
	for i := len(m.events) - 1; i >= 0; i-- {
		ev := m.events[i]
		if ev.Scope != scope || !match(ev) {
			continue
		}
		if opts.SubjectSystem != "" && (ev.Subject == nil || ev.Subject.System != opts.SubjectSystem) {
			continue
		}
		if opts.SubjectType != "" && (ev.Subject == nil || ev.Subject.Type != opts.SubjectType) {
			continue
		}
		if !opts.Since.IsZero() && ev.OccurredAt.Before(opts.Since) {
			continue
		}
		if !opts.Before.IsZero() && !ev.OccurredAt.Before(opts.Before) {
			continue
		}
		out = append(out, ev)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return out
}

func (m *memBehavior) ListByUser(_ context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error) {
	return m.filter(scope, opts, func(ev behavior.Event) bool { return ev.UserID == userID }), nil
}

func (m *memBehavior) ListByVisitor(_ context.Context, scope, visitorToken string, opts behavior.ListOptions) ([]behavior.Event, error) {
	h := behavior.HashVisitor(scope, visitorToken)
	return m.filter(scope, opts, func(ev behavior.Event) bool { return bytes.Equal(ev.VisitorHash, h) }), nil
}

func (m *memBehavior) ListSubjectEvents(_ context.Context, scope string, opts behavior.ListOptions) ([]behavior.Event, error) {
	return m.filter(scope, opts, func(ev behavior.Event) bool { return ev.Subject != nil }), nil
}

func TestBaselineRankingsPopularityAndFallback(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	beh := &memBehavior{}

	tOld := now.Add(-10 * 24 * time.Hour)
	tMid := now.Add(-3 * 24 * time.Hour)
	tNew := now.Add(-1 * 24 * time.Hour)

	_ = cat.Upsert(t.Context(), testScope,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_views", Title: "Views Only", Tags: []string{"art"}, PublishedAt: &tOld, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_fav", Title: "Favorited Hit", Tags: []string{"art"}, PublishedAt: &tMid, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_recent", Title: "Brand New", Tags: []string{"art"}, PublishedAt: &tNew, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_inactive", Title: "Hidden Draft", Tags: []string{"art"}, PublishedAt: &tNew, Active: false},
	)

	// Record one favorite on g_fav (weight 3.0) and one view on g_views (weight 1.0),
	// plus an old event outside the 7d window.
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentFavorited, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_fav"}, OccurredAt: now.Add(-2 * time.Hour),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentViewed, UserID: testBobID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_views"}, OccurredAt: now.Add(-2 * time.Hour),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindCheckoutCompleted, UserID: testBobID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_views"}, OccurredAt: now.Add(-20 * 24 * time.Hour),
	})
	// Inactive item events must never surface in rankings.
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindCheckoutCompleted, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_inactive"}, OccurredAt: now.Add(-1 * time.Hour),
	})

	eng := recommend.NewBaseline(cat, beh, recommend.WithNow(func() time.Time { return now }))
	res, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{
		System: "contentkit",
		Type:   "gallery",
		Window: 7 * 24 * time.Hour,
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Rankings: %v", err)
	}
	if res.Model != recommend.ModelBaselinePopularity || res.RequestID == "" {
		t.Fatalf("Model = %q, RequestID = %q", res.Model, res.RequestID)
	}
	if len(res.Items) != 3 {
		t.Fatalf("got %d items, want 3 active items: %+v", len(res.Items), res.Items)
	}
	if res.Items[0].ID != "g_fav" || res.Items[0].Reason != "popular_7d" {
		t.Fatalf("top ranked = %+v, want g_fav popular_7d", res.Items[0])
	}
	if res.Items[1].ID != "g_views" {
		t.Fatalf("second ranked = %+v, want g_views", res.Items[1])
	}
	if res.Items[2].ID != "g_recent" || res.Items[2].Reason != "recent" {
		t.Fatalf("third ranked = %+v, want g_recent fallback", res.Items[2])
	}
}

func TestBaselineRecommendAffinityExcludeAndColdStart(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	beh := &memBehavior{}

	_ = cat.Upsert(t.Context(), testScope,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_seen", Title: "Mecha One", Tags: []string{"mecha", "sci-fi"}, Creators: []string{"studio-x"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_creator_match", Title: "Mecha Sequel", Tags: []string{"mecha"}, Creators: []string{"studio-x"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_tag_match", Title: "Space Fleet", Tags: []string{"sci-fi"}, Creators: []string{"other"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_popular_romance", Title: "Popular Romance", Tags: []string{"romance"}, Creators: []string{"studio-r"}, Active: true},
	)

	// Alice favorited g_seen (mecha + sci-fi + studio-x).
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentFavorited, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_seen"}, OccurredAt: now.Add(-1 * time.Hour),
	})
	// Bob made g_popular_romance popular globally.
	for i := 0; i < 4; i++ {
		beh.add(behavior.EventInput{
			Scope: testScope, Event: behavior.KindContentFavorited, UserID: testBobID,
			Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_popular_romance"}, OccurredAt: now.Add(-1 * time.Hour),
		})
	}

	eng := recommend.NewBaseline(cat, beh, recommend.WithNow(func() time.Time { return now }))

	// Personalized for Alice with ExcludeSeen + ExcludeIDs.
	res, err := eng.Recommend(t.Context(), testScope, recommend.RecommendQuery{
		UserID:      testAliceID,
		System:      "contentkit",
		Type:        "gallery",
		ExcludeSeen: true,
		ExcludeIDs:  []string{"g_tag_match"},
		Limit:       10,
	})
	if err != nil {
		t.Fatalf("Recommend Alice: %v", err)
	}
	if len(res.Items) != 2 {
		t.Fatalf("got %d items, want 2 (seen & excluded removed): %+v", len(res.Items), res.Items)
	}
	if res.Items[0].ID != "g_creator_match" || res.Items[0].Reason != "creator_affinity" {
		t.Fatalf("top rec = %+v, want g_creator_match creator_affinity", res.Items[0])
	}
	if res.Items[1].ID != "g_popular_romance" {
		t.Fatalf("second rec = %+v, want g_popular_romance", res.Items[1])
	}

	// Cold-start anonymous visitor falls back to popularity.
	cold, err := eng.Recommend(t.Context(), testScope, recommend.RecommendQuery{
		AnonymousID: "cold_start_visitor_token_123456",
		System:      "contentkit",
		Type:        "gallery",
		Limit:       10,
	})
	if err != nil {
		t.Fatalf("Recommend cold-start: %v", err)
	}
	if len(cold.Items) == 0 || cold.Items[0].ID != "g_popular_romance" || cold.Items[0].Reason != "popular_7d" {
		t.Fatalf("cold-start top = %+v, want g_popular_romance popular_7d", cold.Items)
	}
}

func TestBaselineSearchPersonalizedBoost(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	beh := &memBehavior{}

	_ = cat.Upsert(t.Context(), testScope,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_dragon_fantasy", Title: "Dragon Tales", Tags: []string{"fantasy"}, Creators: []string{"akira"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_dragon_mecha", Title: "Dragon Tales", Tags: []string{"mecha"}, Creators: []string{"sora"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_seed", Title: "Mecha Zero", Tags: []string{"mecha"}, Creators: []string{"sora"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_unrelated", Title: "Cooking Basics", Tags: []string{"food"}, Active: true},
	)

	// Alice loves mecha/sora.
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentFavorited, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_seed"}, OccurredAt: now.Add(-30 * time.Minute),
	})

	eng := recommend.NewBaseline(cat, beh, recommend.WithNow(func() time.Time { return now }))

	// Without personalization, identical titles tie-break alphabetically (g_dragon_fantasy < g_dragon_mecha).
	anon, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{Query: "dragon", Limit: 10})
	if err != nil {
		t.Fatalf("Search anon: %v", err)
	}
	if len(anon.Items) != 2 || anon.Items[0].ID != "g_dragon_fantasy" {
		t.Fatalf("anon search = %+v, want [g_dragon_fantasy, g_dragon_mecha]", anon.Items)
	}

	// With Alice's personal affinity, g_dragon_mecha is boosted to #1 while g_unrelated stays excluded.
	pers, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{
		Query:  "dragon",
		UserID: testAliceID,
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Search personalized: %v", err)
	}
	if len(pers.Items) != 2 || pers.Items[0].ID != "g_dragon_mecha" || pers.Items[0].Reason != "keyword_match" || pers.RequestID == "" {
		t.Fatalf("personalized search = %+v, want g_dragon_mecha first with non-empty RequestID", pers)
	}
	if pers.Items[0].Score <= pers.Items[1].Score {
		t.Fatalf("expected boosted score > unboosted score: %+v", pers.Items)
	}
}

func TestValidationErrors(t *testing.T) {
	eng := recommend.NewBaseline(newMemCatalog(), nil)
	if _, err := eng.Rankings(t.Context(), "", recommend.RankingsQuery{}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for empty scope, got %v", err)
	}
	// Empty search query is now valid (browse mode, defaulting sort to newest).
	if res, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{Query: "   "}); err != nil || len(res.Items) != 0 || res.Total != 0 || res.HasMore {
		t.Fatalf("expected empty browse result for blank query, got res=%+v err=%v", res, err)
	}
	// Oversized query or invalid sort still rejected with ErrInvalid.
	if _, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{Query: strings.Repeat("a", recommend.MaxSearchQueryBytes+1)}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for oversized query, got %v", err)
	}
	if _, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{Sort: "numeric:bad key:desc"}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for invalid numeric sort, got %v", err)
	}
	if _, err := eng.Recommend(t.Context(), testScope, recommend.RecommendQuery{UserID: "not-a-uuid"}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad user ID, got %v", err)
	}
	// Window > 90d is capped rather than errored.
	q, err := recommend.ValidateRankingsQuery(recommend.RankingsQuery{Window: 365 * 24 * time.Hour})
	if err != nil || q.Window != recommend.MaxRankingsWindow {
		t.Fatalf("ValidateRankingsQuery cap: window=%v err=%v", q.Window, err)
	}
	if _, err := recommend.ValidateSearchQuery(recommend.SearchQuery{Query: "ok", Country: "USA"}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for invalid country, got %v", err)
	}
}

func TestBaselineAlgoliaFacets(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	_ = cat.Upsert(t.Context(), testScope,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_free", Title: "Starlight Free",
			Tags: []string{"sci-fi"}, Creators: []string{"rin"}, Language: "en", Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_supporter", Title: "Starlight Supporter",
			Tags: []string{"sci-fi"}, Creators: []string{"rin"}, Language: "en",
			AccessTiers: []string{"supporter", "vip"}, BlockedCountries: []string{"JP"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_vip", Title: "Starlight VIP",
			Tags: []string{"sci-fi"}, Creators: []string{"nova"}, Language: "en",
			AccessTiers: []string{"vip"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_ja", Title: "Starlight JA",
			Tags: []string{"sci-fi"}, Creators: []string{"rin"}, Language: "ja", Active: true,
		},
	)

	eng := recommend.NewBaseline(cat, nil, recommend.WithNow(func() time.Time { return now }))

	// Rankings with language + allowed_access_tiers + country + creators + exclude_ids.
	r1, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{
		Language:           "en",
		AllowedAccessTiers: []string{"supporter"},
		Country:            "US",
		Creators:           []string{"rin"},
		ExcludeIDs:         []string{"g_free"},
	})
	if err != nil {
		t.Fatalf("Rankings: %v", err)
	}
	if len(r1.Items) != 1 || r1.Items[0].ID != "g_supporter" {
		t.Fatalf("Rankings filtered = %+v, want [g_supporter]", r1.Items)
	}

	// Same query from JP geo-blocks g_supporter, leaving only g_free (when not excluded).
	r2, err := eng.Recommend(t.Context(), testScope, recommend.RecommendQuery{
		Language:           "en",
		AllowedAccessTiers: []string{"supporter"},
		Country:            "jp",
		Creators:           []string{"rin"},
	})
	if err != nil {
		t.Fatalf("Recommend: %v", err)
	}
	if len(r2.Items) != 1 || r2.Items[0].ID != "g_free" {
		t.Fatalf("Recommend JP filtered = %+v, want [g_free]", r2.Items)
	}

	// Search honors allowed_access_tiers, country, creators, exclude_ids.
	s1, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{
		Query:              "starlight",
		Language:           "en",
		AllowedAccessTiers: []string{"vip"},
		Country:            "JP",
		ExcludeIDs:         []string{"g_free"},
	})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(s1.Items) != 1 || s1.Items[0].ID != "g_vip" {
		t.Fatalf("Search filtered = %+v, want [g_vip]", s1.Items)
	}
}

type lexicalStubCatalog struct {
	*memCatalog
	hits   []catalog.LexicalSearchHit
	called bool
	lastQ  catalog.LexicalSearchQuery
}

func (l *lexicalStubCatalog) SearchLexical(_ context.Context, _ string, q catalog.LexicalSearchQuery) ([]catalog.LexicalSearchHit, error) {
	l.called = true
	l.lastQ = q
	return l.hits, nil
}

func TestBaselineFilterCardAndLexicalSearcherDelegation(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	minPages := 50.0
	item1 := catalog.Item{
		System:        "contentkit",
		Type:          "gallery",
		ID:            "g_long",
		Title:         "Long Anthology",
		Aliases:       []string{"長いアンソロジー"},
		Tags:          []string{"sci-fi"},
		Creators:      []string{"nova"},
		Language:      "en",
		Facets:        map[string][]string{"rating": {"all_ages"}},
		NumericFacets: map[string]float64{"pages": 80},
		Card:          map[string]any{"title": "Long Anthology", "pages": 80},
		Active:        true,
	}
	item2 := catalog.Item{
		System:        "contentkit",
		Type:          "gallery",
		ID:            "g_short",
		Title:         "Short Anthology",
		Tags:          []string{"sci-fi"},
		Creators:      []string{"rin"},
		Language:      "en",
		Facets:        map[string][]string{"rating": {"mature"}},
		NumericFacets: map[string]float64{"pages": 12},
		Card:          map[string]any{"title": "Short Anthology", "pages": 12},
		Active:        true,
	}
	_ = cat.Upsert(t.Context(), testScope, item1, item2)

	eng := recommend.NewBaseline(cat, nil, recommend.WithNow(func() time.Time { return now }))

	// Invalid Filter rejected cleanly as recommend.ErrInvalid.
	if _, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{
		Filter: &catalog.Filter{},
	}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected recommend.ErrInvalid for empty filter, got %v", err)
	}

	flt := &catalog.Filter{
		And: []*catalog.Filter{
			{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
			{NumRange: &catalog.NumRange{Key: "pages", Min: &minPages}},
		},
	}

	rRes, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{Filter: flt})
	if err != nil || len(rRes.Items) != 1 || rRes.Items[0].ID != "g_long" || rRes.Items[0].Card["title"] != "Long Anthology" {
		t.Fatalf("Rankings with filter+card: %+v err=%v", rRes, err)
	}
	// Mutating returned Card must not corrupt catalog store.
	rRes.Items[0].Card["title"] = "mutated"
	rRes2, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{Filter: flt})
	if err != nil || rRes2.Items[0].Card["title"] != "Long Anthology" {
		t.Fatalf("Card was not cloned: %+v", rRes2)
	}

	recRes, err := eng.Recommend(t.Context(), testScope, recommend.RecommendQuery{Filter: flt})
	if err != nil || len(recRes.Items) != 1 || recRes.Items[0].ID != "g_long" || recRes.Items[0].Card["pages"] != 80 {
		t.Fatalf("Recommend with filter+card: %+v err=%v", recRes, err)
	}

	// Alias match in fallback in-memory Search.
	sRes, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{Query: "長いアンソロジー", Filter: flt})
	if err != nil || len(sRes.Items) != 1 || sRes.Items[0].ID != "g_long" {
		t.Fatalf("Search alias fallback: %+v err=%v", sRes, err)
	}

	// Store implementing catalog.LexicalSearcher is invoked directly and fused with affinity.
	lexCat := &lexicalStubCatalog{
		memCatalog: cat,
		hits: []catalog.LexicalSearchHit{
			{Item: item2, Score: 0.70, Reason: "lexical_match"},
			{Item: item1, Score: 0.70, Reason: "lexical_match"},
		},
	}
	beh := &memBehavior{}
	beh.add(behavior.EventInput{
		Scope:      testScope,
		Event:      behavior.KindContentFavorited,
		UserID:     testAliceID,
		Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_long"},
		OccurredAt: now.Add(-time.Hour),
	})
	lexEng := recommend.NewBaseline(lexCat, beh, recommend.WithNow(func() time.Time { return now }))
	lexRes, err := lexEng.Search(t.Context(), testScope, recommend.SearchQuery{
		Query:  "anthology",
		UserID: testAliceID,
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("LexicalSearcher Search: %v", err)
	}
	if !lexCat.called || lexCat.lastQ.Query != "anthology" {
		t.Fatalf("expected SearchLexical to be called")
	}
	// Tied lexical score (0.70) must be broken by Alice's affinity for nova/g_long.
	if len(lexRes.Items) != 2 || lexRes.Items[0].ID != "g_long" || lexRes.Items[0].Card["title"] != "Long Anthology" {
		t.Fatalf("expected affinity-boosted lexical order [g_long g_short], got %+v", lexRes.Items)
	}
}

func TestBaselineExcludeSeenAndExcludeHiddenAcrossEndpoints(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	beh := &memBehavior{}

	itemSeen := catalog.Item{System: "contentkit", Type: "gallery", ID: "g_seen", Title: "Starlight Seen", Tags: []string{"sci-fi"}, Active: true}
	itemHidden := catalog.Item{System: "contentkit", Type: "gallery", ID: "g_hidden", Title: "Starlight Hidden", Tags: []string{"sci-fi"}, Active: true}
	itemUnhidden := catalog.Item{System: "contentkit", Type: "gallery", ID: "g_unhidden", Title: "Starlight Unhidden", Tags: []string{"sci-fi"}, Active: true}
	itemFresh := catalog.Item{System: "contentkit", Type: "gallery", ID: "g_fresh", Title: "Starlight Fresh", Tags: []string{"sci-fi"}, Active: true}
	_ = cat.Upsert(t.Context(), testScope, itemSeen, itemHidden, itemUnhidden, itemFresh)

	// Alice views g_seen.
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentViewed, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_seen"}, OccurredAt: now.Add(-3 * time.Hour),
	})
	// Alice hides g_hidden (using shorthand "hide" with value=1).
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.Kind("hide"), UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_hidden"},
		Value:   behavior.Float64(1), OccurredAt: now.Add(-2 * time.Hour),
	})
	// Alice hides g_unhidden, then unhides it later (value=0) -> must reappear and NOT count as seen!
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentHidden, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_unhidden"},
		Value:   behavior.Float64(1), OccurredAt: now.Add(-48 * time.Hour),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentHidden, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_unhidden"},
		Value:   behavior.Float64(0), OccurredAt: now.Add(-1 * time.Hour),
	})

	eng := recommend.NewBaseline(cat, beh, recommend.WithNow(func() time.Time { return now }))

	idsOf := func(items []recommend.RankedItem) []string {
		out := make([]string, len(items))
		for i, it := range items {
			out[i] = it.ID
		}
		slices.Sort(out)
		return out
	}

	// 1. Rankings: ExcludeSeen + ExcludeHidden drops g_seen & g_hidden, keeps g_unhidden & g_fresh.
	rankRes, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{
		UserID: testAliceID, ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil {
		t.Fatalf("Rankings: %v", err)
	}
	if got := idsOf(rankRes.Items); !slices.Equal(got, []string{"g_fresh", "g_unhidden"}) {
		t.Fatalf("Rankings ExcludeSeen+ExcludeHidden = %v, want [g_fresh g_unhidden]", got)
	}

	// 2. Recommend: ExcludeHidden only drops g_hidden, keeps g_seen, g_unhidden, g_fresh.
	recRes, err := eng.Recommend(t.Context(), testScope, recommend.RecommendQuery{
		UserID: testAliceID, ExcludeHidden: true,
	})
	if err != nil {
		t.Fatalf("Recommend: %v", err)
	}
	if got := idsOf(recRes.Items); !slices.Equal(got, []string{"g_fresh", "g_seen", "g_unhidden"}) {
		t.Fatalf("Recommend ExcludeHidden = %v, want [g_fresh g_seen g_unhidden]", got)
	}

	// 3. Search (in-memory path): ExcludeSeen + ExcludeHidden drops g_seen & g_hidden.
	sRes, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{
		Query: "Starlight", UserID: testAliceID, ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if got := idsOf(sRes.Items); !slices.Equal(got, []string{"g_fresh", "g_unhidden"}) {
		t.Fatalf("Search ExcludeSeen+ExcludeHidden = %v, want [g_fresh g_unhidden]", got)
	}

	// 4. Search (LexicalSearcher path): ExcludeSeen + ExcludeHidden drops g_seen & g_hidden.
	lexCat := &lexicalStubCatalog{
		memCatalog: cat,
		hits: []catalog.LexicalSearchHit{
			{Item: itemSeen, Score: 0.9, Reason: "lexical_match"},
			{Item: itemHidden, Score: 0.85, Reason: "lexical_match"},
			{Item: itemUnhidden, Score: 0.8, Reason: "lexical_match"},
			{Item: itemFresh, Score: 0.75, Reason: "lexical_match"},
		},
	}
	lexEng := recommend.NewBaseline(lexCat, beh, recommend.WithNow(func() time.Time { return now }))
	lexRes, err := lexEng.Search(t.Context(), testScope, recommend.SearchQuery{
		Query: "Starlight", UserID: testAliceID, ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil {
		t.Fatalf("Lexical Search: %v", err)
	}
	if got := idsOf(lexRes.Items); !slices.Equal(got, []string{"g_fresh", "g_unhidden"}) {
		t.Fatalf("Lexical Search ExcludeSeen+ExcludeHidden = %v, want [g_fresh g_unhidden]", got)
	}

	// 5. Graceful degradation when behavior store is nil.
	nilBehEng := recommend.NewBaseline(cat, nil, recommend.WithNow(func() time.Time { return now }))
	rNil, err := nilBehEng.Rankings(t.Context(), testScope, recommend.RankingsQuery{
		UserID: testAliceID, ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil || len(rNil.Items) != 4 {
		t.Fatalf("nil behavior Rankings = (%d, %v), want (4, nil)", len(rNil.Items), err)
	}

	// 6. ValidateRankingsQuery rejects malformed UserID / AnonymousID.
	if _, err := recommend.ValidateRankingsQuery(recommend.RankingsQuery{UserID: "bad-uuid"}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad RankingsQuery.UserID, got %v", err)
	}
	if _, err := recommend.ValidateRankingsQuery(recommend.RankingsQuery{AnonymousID: "short"}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for short RankingsQuery.AnonymousID, got %v", err)
	}
}

func TestBaselineWithEventSchemaWeightsSignFromValueAndExclude(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	beh := &memBehavior{}

	_ = cat.Upsert(t.Context(), testScope,
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_loved", Title: "Loved", Tags: []string{"scifi"}, Creators: []string{"alice_c"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_disliked", Title: "Disliked", Tags: []string{"horror"}, Creators: []string{"bob_c"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_cand_scifi", Title: "Cand SciFi", Tags: []string{"scifi"}, Creators: []string{"alice_c"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_cand_horror", Title: "Cand Horror", Tags: []string{"horror"}, Creators: []string{"bob_c"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_muted", Title: "Muted", Tags: []string{"scifi"}, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_unmuted", Title: "Unmuted", Tags: []string{"scifi"}, Active: true},
	)

	sc, err := behavior.NewSchema(behavior.SchemaSpec{
		Rules: []behavior.EventRule{
			{Event: "custom_vote", Signal: behavior.SignalPositive, Weight: 4.0, SignFromValue: true, PropertyMap: &behavior.PropertyMap{Value: "score"}},
			{Event: "custom_mute", Signal: behavior.SignalNegative, Exclude: true, PropertyMap: &behavior.PropertyMap{Value: "muted"}},
		},
	})
	if err != nil {
		t.Fatalf("NewSchema: %v", err)
	}

	// Positive custom_vote (+1) on scifi, negative custom_vote (-1) on horror.
	beh.add(behavior.EventInput{
		Scope: testScope, Event: "custom_vote", UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_loved"},
		Properties: map[string]any{"score": 1}, OccurredAt: now.Add(-10 * time.Minute),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: "custom_vote", UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_disliked"},
		Properties: map[string]any{"score": -1}, OccurredAt: now.Add(-9 * time.Minute),
	})
	// Mute g_muted (muted=1), mute then unmute g_unmuted (muted=1 -> muted=0).
	beh.add(behavior.EventInput{
		Scope: testScope, Event: "custom_mute", UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_muted"},
		Properties: map[string]any{"muted": 1}, OccurredAt: now.Add(-8 * time.Minute),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: "custom_mute", UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_unmuted"},
		Properties: map[string]any{"muted": 1}, OccurredAt: now.Add(-7 * time.Minute),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: "custom_mute", UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_unmuted"},
		Properties: map[string]any{"muted": 0}, OccurredAt: now.Add(-6 * time.Minute),
	})

	eng := recommend.NewBaseline(cat, beh, recommend.WithNow(func() time.Time { return now }), recommend.WithEventSchema(sc))
	res, err := eng.Recommend(t.Context(), testScope, recommend.RecommendQuery{
		UserID:        testAliceID,
		ExcludeSeen:   true,
		ExcludeHidden: true,
		Limit:         10,
	})
	if err != nil {
		t.Fatalf("Recommend: %v", err)
	}
	gotIDs := make([]string, len(res.Items))
	for i, it := range res.Items {
		gotIDs[i] = it.ID
	}
	if slices.Contains(gotIDs, "g_muted") {
		t.Fatalf("custom_mute(Exclude=true) should exclude g_muted, got %v", gotIDs)
	}
	if !slices.Contains(gotIDs, "g_unmuted") {
		t.Fatalf("custom_mute(muted=0) should unhide g_unmuted, got %v", gotIDs)
	}
	if len(res.Items) < 2 || res.Items[0].ID != "g_cand_scifi" {
		t.Fatalf("expected g_cand_scifi first, got %+v", res.Items)
	}
	// Disliked horror candidate must rank strictly below scifi candidate (negative affinity).
	var scifiScore, horrorScore float64
	for _, it := range res.Items {
		if it.ID == "g_cand_scifi" {
			scifiScore = it.Score
		}
		if it.ID == "g_cand_horror" {
			horrorScore = it.Score
		}
	}
	if !(horrorScore < 0 && scifiScore > horrorScore) {
		t.Fatalf("expected negative horrorScore < 0 < scifiScore, got scifi=%v horror=%v", scifiScore, horrorScore)
	}
}

func TestBaselinePaginationSortBrowseAllTimeAndSimilar(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cat := newMemCatalog()
	beh := &memBehavior{}

	t1 := now.Add(-300 * 24 * time.Hour)
	t2 := now.Add(-200 * 24 * time.Hour)
	t3 := now.Add(-10 * 24 * time.Hour)
	t4 := now.Add(-1 * 24 * time.Hour)

	_ = cat.Upsert(t.Context(), testScope,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_alpha", Title: "Alpha Mech",
			Tags: []string{"mecha", "sci-fi"}, Creators: []string{"rin"}, Language: "en",
			Facets:        map[string][]string{"rating": {"all_ages"}, "series": {"s1"}},
			NumericFacets: map[string]float64{"pages": 50},
			PublishedAt:   &t1, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_beta", Title: "Beta Mech",
			Tags: []string{"mecha", "action"}, Creators: []string{"rin"}, Language: "en",
			Facets:        map[string][]string{"rating": {"all_ages"}, "series": {"s1"}},
			NumericFacets: map[string]float64{"pages": 120},
			PublishedAt:   &t2, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_gamma", Title: "Gamma Stars",
			Tags: []string{"sci-fi"}, Creators: []string{"kai"}, Language: "ja",
			Facets:        map[string][]string{"rating": {"all_ages"}},
			NumericFacets: map[string]float64{"pages": 20},
			PublishedAt:   &t3, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_delta", Title: "Delta Romance",
			Tags: []string{"romance"}, Creators: []string{"mika"}, Language: "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t4, Active: true, // missing numeric_facets.pages -> NULLS LAST!
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_inactive_seed", Title: "Archived Mech",
			Tags: []string{"mecha", "sci-fi"}, Creators: []string{"rin"}, Language: "en",
			Facets:      map[string][]string{"rating": {"all_ages"}, "series": {"s1"}},
			PublishedAt: &t1, Active: false,
		},
	)

	// Historical event 200 days ago on g_alpha, recent event 2 days ago on g_gamma.
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentFavorited, UserID: testAliceID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_alpha"}, OccurredAt: now.Add(-200 * 24 * time.Hour),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentFavorited, UserID: testBobID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_alpha"}, OccurredAt: now.Add(-199 * 24 * time.Hour),
	})
	beh.add(behavior.EventInput{
		Scope: testScope, Event: behavior.KindContentViewed, UserID: testBobID,
		Subject: &behavior.Subject{System: "contentkit", Type: "gallery", ID: "g_gamma"}, OccurredAt: now.Add(-2 * 24 * time.Hour),
	})

	eng := recommend.NewBaseline(cat, beh, recommend.WithNow(func() time.Time { return now }))

	// 1. Empty-query browse with numeric:pages:desc (NULLS LAST), pagination, and FacetCounts.
	p1, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{
		System:          "contentkit",
		Sort:            "numeric:pages:desc",
		Limit:           2,
		Offset:          0,
		FacetsRequested: []string{"tags", "language", "rating", "missing_key"},
	})
	if err != nil {
		t.Fatalf("browse numeric desc page 1: %v", err)
	}
	if p1.Total != 4 || !p1.HasMore || len(p1.Items) != 2 || p1.Items[0].ID != "g_beta" || p1.Items[1].ID != "g_alpha" {
		t.Fatalf("page 1 unexpected: %+v", p1)
	}
	if p1.FacetCounts["missing_key"] == nil || len(p1.FacetCounts["missing_key"]) != 0 {
		t.Fatalf("missing_key facet should be initialized empty slice: %#v", p1.FacetCounts["missing_key"])
	}
	if len(p1.FacetCounts["tags"]) == 0 || p1.FacetCounts["tags"][0].Value != "mecha" || p1.FacetCounts["tags"][0].Count != 2 {
		t.Fatalf("unexpected tags facet counts: %+v", p1.FacetCounts["tags"])
	}

	p2, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{
		System: "contentkit",
		Sort:   "numeric:pages:desc",
		Limit:  2,
		Offset: 2,
	})
	if err != nil {
		t.Fatalf("browse numeric desc page 2: %v", err)
	}
	if p2.Total != 4 || p2.HasMore || len(p2.Items) != 2 || p2.Items[0].ID != "g_gamma" || p2.Items[1].ID != "g_delta" {
		t.Fatalf("page 2 unexpected (g_delta missing pages must be NULLS LAST): %+v", p2)
	}

	// Numeric asc also keeps g_delta NULLS LAST.
	asc, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{
		System: "contentkit",
		Sort:   "numeric:pages:asc",
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("browse numeric asc: %v", err)
	}
	if len(asc.Items) != 4 || asc.Items[0].ID != "g_gamma" || asc.Items[3].ID != "g_delta" {
		t.Fatalf("numeric asc order unexpected: %+v", asc.Items)
	}

	// Deterministic seeded random returns identical order across calls.
	r1, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{System: "contentkit", Sort: "random", RandomSeed: "seed-42", Limit: 4})
	if err != nil {
		t.Fatalf("random 1: %v", err)
	}
	r2, err := eng.Search(t.Context(), testScope, recommend.SearchQuery{System: "contentkit", Sort: "random", RandomSeed: "seed-42", Limit: 4})
	if err != nil {
		t.Fatalf("random 2: %v", err)
	}
	for i := range r1.Items {
		if r1.Items[i].ID != r2.Items[i].ID {
			t.Fatalf("seeded random not deterministic: %+v vs %+v", r1.Items, r2.Items)
		}
	}

	// 2. All-time and calendar-range rankings (>90d historical data).
	allTime, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{
		System:          "contentkit",
		AllTime:         true,
		Limit:           2,
		FacetsRequested: []string{"language"},
	})
	if err != nil {
		t.Fatalf("Rankings all_time: %v", err)
	}
	if allTime.Total != 4 || !allTime.HasMore || allTime.Items[0].ID != "g_alpha" || allTime.Items[0].Reason != "popular_all_time" {
		t.Fatalf("all_time unexpected: %+v", allTime)
	}

	from := now.Add(-210 * 24 * time.Hour)
	to := now.Add(-190 * 24 * time.Hour)
	ranged, err := eng.Rankings(t.Context(), testScope, recommend.RankingsQuery{
		System: "contentkit",
		From:   &from,
		To:     &to,
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Rankings range: %v", err)
	}
	if ranged.Items[0].ID != "g_alpha" || ranged.Items[0].Reason != "popular_range" {
		t.Fatalf("range unexpected: %+v", ranged)
	}
	// Mutual exclusion validation.
	if _, err := recommend.ValidateRankingsQuery(recommend.RankingsQuery{AllTime: true, Window: 24 * time.Hour}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for AllTime + Window, got %v", err)
	}
	if _, err := recommend.ValidateRankingsQuery(recommend.RankingsQuery{To: &to}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for To without From, got %v", err)
	}
	if _, err := recommend.ValidateRankingsQuery(recommend.RankingsQuery{From: &to, To: &from}); !errors.Is(err, recommend.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for From >= To, got %v", err)
	}

	// 3. Similar works on inactive seed, excludes seed itself, ranks overlapping creator+tag+facet first, and returns ErrNotFound for missing seed.
	sim, err := eng.Similar(t.Context(), testScope, recommend.SimilarQuery{
		System:          "contentkit",
		Type:            "gallery",
		ID:              "g_inactive_seed",
		FacetsRequested: []string{"tags"},
		Limit:           10,
	})
	if err != nil {
		t.Fatalf("Similar on inactive seed: %v", err)
	}
	if sim.Total < 2 || sim.Items[0].ID != "g_alpha" {
		t.Fatalf("expected g_alpha #1 similar to g_inactive_seed, got %+v", sim)
	}
	for _, it := range sim.Items {
		if it.ID == "g_inactive_seed" {
			t.Fatal("seed item must be excluded from Similar results")
		}
	}
	if _, err := eng.Similar(t.Context(), testScope, recommend.SimilarQuery{
		System: "contentkit", Type: "gallery", ID: "does-not-exist",
	}); !errors.Is(err, recommend.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing seed, got %v", err)
	}
}
