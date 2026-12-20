package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/catalog"
)

func testStore(t *testing.T) (*Store, *pgxpool.Pool, string) {
	t.Helper()
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL catalog tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "crm_cat_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})
	if err := Migrate(t.Context(), pool, schema); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := Validate(t.Context(), pool, schema); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	st, err := New(pool, Config{Schema: schema})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return st, pool, schema
}

func TestStoreCRUDAndFilters(t *testing.T) {
	st, _, _ := testStore(t)
	ctx := t.Context()

	t1 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)

	if err := st.Upsert(ctx, "site-a",
		catalog.Item{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "gal_1",
			Title:       "Cyber City",
			Description: "Neon future anthology",
			Tags:        []string{"Sci-Fi", "Cyberpunk"},
			Creators:    []string{"Studio Nova"},
			Language:    "en",
			PublishedAt: &t1,
			Active:      true,
			Metadata:    map[string]any{"pages": 32},
		},
		catalog.Item{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "gal_2",
			Title:       "Star Voyage",
			Description: "Space opera",
			Tags:        []string{"Sci-Fi", "Space"},
			Creators:    []string{"Rin"},
			Language:    "ja",
			PublishedAt: &t2,
			Active:      true,
		},
		catalog.Item{
			System:   "contentkit",
			Type:     "gallery",
			ID:       "gal_3",
			Title:    "Archived Draft",
			Tags:     []string{"Sci-Fi"},
			Creators: []string{"Rin"},
			Language: "en",
			Active:   false,
		},
	); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	got, err := st.Get(ctx, "site-a", "contentkit", "gallery", "gal_1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Title != "Cyber City" || !slices.Equal(got.Tags, []string{"sci-fi", "cyberpunk"}) || !got.Active {
		t.Fatalf("unexpected item: %+v", got)
	}

	// Scope isolation.
	if _, err := st.Get(ctx, "site-b", "contentkit", "gallery", "gal_1"); !errors.Is(err, catalog.ErrNotFound) {
		t.Fatalf("expected ErrNotFound across scope, got %v", err)
	}

	// Filter active only + tag.
	page, err := st.List(ctx, "site-a", catalog.ListFilter{
		System:     "contentkit",
		Type:       "gallery",
		Tags:       []string{"sci-fi"},
		ActiveOnly: true,
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Items) != 2 || page.Items[0].ID != "gal_2" || page.Items[1].ID != "gal_1" || page.HasMore || page.NextCursor != "" {
		t.Fatalf("unexpected active list order: %+v", page)
	}

	// Cursor pagination walks non-null published_at then NULLS LAST deterministically.
	var walked []string
	var cur string
	for {
		p, err := st.List(ctx, "site-a", catalog.ListFilter{
			System: "contentkit",
			Type:   "gallery",
			Limit:  1,
			Cursor: cur,
		})
		if err != nil {
			t.Fatalf("List paged: %v", err)
		}
		for _, it := range p.Items {
			walked = append(walked, it.ID)
		}
		if p.HasMore != (p.NextCursor != "") {
			t.Fatalf("HasMore (%v) != (NextCursor != \"\") (%q)", p.HasMore, p.NextCursor)
		}
		if !p.HasMore {
			break
		}
		cur = p.NextCursor
		// Cursor bound to filter cannot cross filters or scopes.
		if _, err := st.List(ctx, "site-a", catalog.ListFilter{ActiveOnly: true, Limit: 1, Cursor: cur}); !errors.Is(err, catalog.ErrInvalid) {
			t.Fatalf("expected ErrInvalid for filter-mismatched cursor, got %v", err)
		}
		if _, err := st.List(ctx, "site-b", catalog.ListFilter{System: "contentkit", Type: "gallery", Limit: 1, Cursor: cur}); !errors.Is(err, catalog.ErrInvalid) {
			t.Fatalf("expected ErrInvalid for scope-mismatched cursor, got %v", err)
		}
	}
	if !slices.Equal(walked, []string{"gal_2", "gal_1", "gal_3"}) {
		t.Fatalf("walked cursor pages = %v, want [gal_2 gal_1 gal_3]", walked)
	}

	// Filter by creator + language.
	byCreator, err := st.List(ctx, "site-a", catalog.ListFilter{
		Creators:   []string{"Studio Nova"},
		Language:   "en",
		ActiveOnly: true,
	})
	if err != nil || len(byCreator.Items) != 1 || byCreator.Items[0].ID != "gal_1" {
		t.Fatalf("List by creator: %+v, err=%v", byCreator, err)
	}

	// Upsert updates existing row in place.
	if err := st.Upsert(ctx, "site-a", catalog.Item{
		System: "contentkit",
		Type:   "gallery",
		ID:     "gal_1",
		Title:  "Cyber City Remastered",
		Tags:   []string{"sci-fi"},
		Active: true,
	}); err != nil {
		t.Fatalf("Upsert update: %v", err)
	}
	updated, err := st.Get(ctx, "site-a", "contentkit", "gallery", "gal_1")
	if err != nil || updated.Title != "Cyber City Remastered" {
		t.Fatalf("Get updated: %+v, err=%v", updated, err)
	}

	// Delete removes item.
	if err := st.Delete(ctx, "site-a", catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: "gal_1"}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := st.Get(ctx, "site-a", "contentkit", "gallery", "gal_1"); !errors.Is(err, catalog.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestStoreSearchFacets(t *testing.T) {
	st, _, _ := testStore(t)
	ctx := t.Context()

	t1 := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	if err := st.Upsert(ctx, "site-f",
		catalog.Item{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "free_global",
			Title:       "Free Global",
			Language:    "en",
			Creators:    []string{"rin"},
			PublishedAt: &t1,
			Active:      true,
		},
		catalog.Item{
			System:           "contentkit",
			Type:             "gallery",
			ID:               "supporter_no_jp",
			Title:            "Supporter Blocked JP",
			Language:         "en",
			Creators:         []string{"rin"},
			AccessTiers:      []string{"supporter", "vip"},
			BlockedCountries: []string{"JP", "DE"},
			PublishedAt:      &t1,
			Active:           true,
		},
		catalog.Item{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "vip_only",
			Title:       "VIP Only",
			Language:    "en",
			Creators:    []string{"nova"},
			AccessTiers: []string{"vip"},
			PublishedAt: &t1,
			Active:      true,
		},
	); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	got, err := st.Get(ctx, "site-f", "contentkit", "gallery", "supporter_no_jp")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !slices.Equal(got.AccessTiers, []string{"supporter", "vip"}) || !slices.Equal(got.BlockedCountries, []string{"JP", "DE"}) {
		t.Fatalf("persisted facets mismatch: %+v", got)
	}

	// Empty AllowedAccessTiers returns all (admin/internal mode).
	all, err := st.List(ctx, "site-f", catalog.ListFilter{ActiveOnly: true})
	if err != nil || len(all.Items) != 3 {
		t.Fatalf("unfiltered list = %d, err=%v", len(all.Items), err)
	}

	// AllowedAccessTiers=["supporter"] includes free_global (empty tiers) + supporter_no_jp, excludes vip_only.
	sup, err := st.List(ctx, "site-f", catalog.ListFilter{
		AllowedAccessTiers: []string{"supporter"},
		ActiveOnly:         true,
	})
	if err != nil {
		t.Fatalf("List supporter: %v", err)
	}
	if len(sup.Items) != 2 {
		t.Fatalf("supporter list len = %d, want 2: %+v", len(sup.Items), sup.Items)
	}

	// Country="jp" excludes supporter_no_jp (case-insensitive input normalized to JP).
	jp, err := st.List(ctx, "site-f", catalog.ListFilter{
		AllowedAccessTiers: []string{"supporter"},
		Country:            "jp",
		ActiveOnly:         true,
	})
	if err != nil || len(jp.Items) != 1 || jp.Items[0].ID != "free_global" {
		t.Fatalf("supporter+JP list = %+v, err=%v", jp.Items, err)
	}
}

func f64ptr(v float64) *float64 { return &v }

func TestStoreFacetsAliasesCardSetActiveAndFilterParity(t *testing.T) {
	st, _, _ := testStore(t)
	ctx := t.Context()

	t1 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 8, 2, 10, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 8, 3, 10, 0, 0, 0, time.UTC)

	seed := []catalog.Item{
		{
			System:        "contentkit",
			Type:          "gallery",
			ID:            "g_1",
			Title:         "Cyber Café",
			Aliases:       []string{"サイバーカフェ", "Neon Coffee"},
			Description:   "Anthology of neon nights",
			Tags:          []string{"sci-fi", "cyberpunk"},
			Creators:      []string{"studio-nova"},
			Language:      "en",
			Facets:        map[string][]string{"rating": {"all_ages"}, "series": {"neon"}},
			NumericFacets: map[string]float64{"pages": 32, "likes": 120},
			Card:          map[string]any{"code": "abc123", "pages": float64(32), "cover": "https://cdn.example/1.webp"},
			PublishedAt:   &t1,
			Active:        true,
		},
		{
			System:        "contentkit",
			Type:          "gallery",
			ID:            "g_2",
			Title:         "Moonlight Sonata",
			Aliases:       []string{"月光"},
			Description:   "Classical drama",
			Tags:          []string{"drama"},
			Creators:      []string{"rin"},
			Language:      "ja",
			Facets:        map[string][]string{"rating": {"mature"}, "series": {"classic"}},
			NumericFacets: map[string]float64{"pages": 120, "likes": 500},
			Card:          map[string]any{"code": "def456", "pages": float64(120)},
			PublishedAt:   &t2,
			Active:        true,
		},
		{
			System:      "contentkit",
			Type:        "video",
			ID:          "v_1",
			Title:       "No Numerics Clip",
			Description: "Short promo without page count",
			Tags:        []string{"sci-fi"},
			Creators:    []string{"rin"},
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t3,
			Active:      true,
		},
	}
	if err := st.Upsert(ctx, "site-p", seed...); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// Verify round-trip of Aliases, Facets, NumericFacets, Card.
	got, err := st.Get(ctx, "site-p", "contentkit", "gallery", "g_1")
	if err != nil {
		t.Fatalf("Get g_1: %v", err)
	}
	if !slices.Equal(got.Aliases, []string{"サイバーカフェ", "Neon Coffee"}) ||
		!slices.Equal(got.Facets["rating"], []string{"all_ages"}) ||
		got.NumericFacets["pages"] != 32 ||
		got.Card["code"] != "abc123" {
		t.Fatalf("round-trip mismatch: %+v", got)
	}

	// Verify SQL compiler vs in-memory (*catalog.Filter).Matches exact parity.
	depth4User := &catalog.Filter{
		Or: []*catalog.Filter{
			{And: []*catalog.Filter{
				{Not: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "mature"}}},
			}},
		},
	}
	composedForced, err := catalog.ComposeForcedFilters(
		&catalog.Filter{KindIn: []string{"gallery", "video"}},
		depth4User,
	)
	if err != nil {
		t.Fatalf("ComposeForcedFilters: %v", err)
	}

	filters := []*catalog.Filter{
		{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
		{FacetIn: &catalog.FacetIn{Key: "series", Values: []string{"neon", "classic"}}},
		{NumRange: &catalog.NumRange{Key: "pages", Min: f64ptr(32), Max: f64ptr(120)}},
		{NumRange: &catalog.NumRange{Key: "pages", Min: f64ptr(32), MinExclusive: true}},
		{Not: &catalog.Filter{NumRange: &catalog.NumRange{Key: "pages", Min: f64ptr(1)}}}, // must match v_1 (missing key)
		{And: []*catalog.Filter{
			{KindIn: []string{"gallery"}},
			{Or: []*catalog.Filter{
				{TagIn: []string{"cyberpunk"}},
				{CreatorIn: []string{"rin"}},
			}},
		}},
		composedForced,
	}

	for idx, flt := range filters {
		page, err := st.List(ctx, "site-p", catalog.ListFilter{
			Filter:     flt,
			ActiveOnly: true,
		})
		if err != nil {
			t.Fatalf("filter[%d] List: %v", idx, err)
		}
		var sqlIDs []string
		for _, it := range page.Items {
			sqlIDs = append(sqlIDs, it.ID)
		}
		slices.Sort(sqlIDs)

		var memIDs []string
		for _, it := range seed {
			if flt.Matches(it) {
				memIDs = append(memIDs, it.ID)
			}
		}
		slices.Sort(memIDs)

		if !slices.Equal(sqlIDs, memIDs) {
			t.Fatalf("filter[%d] SQL vs Matches mismatch: sql=%v mem=%v", idx, sqlIDs, memIDs)
		}
	}

	// SetActive(false) unpublishes without deleting the row; SetActive(true) restores it.
	ref := catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: "g_1"}
	if err := st.SetActive(ctx, "site-p", false, ref); err != nil {
		t.Fatalf("SetActive(false): %v", err)
	}
	inactiveRow, err := st.Get(ctx, "site-p", "contentkit", "gallery", "g_1")
	if err != nil || inactiveRow.Active {
		t.Fatalf("expected row to remain with Active=false: %+v err=%v", inactiveRow, err)
	}
	activeList, err := st.List(ctx, "site-p", catalog.ListFilter{ActiveOnly: true})
	if err != nil || len(activeList.Items) != 2 {
		t.Fatalf("expected 2 active items after unpublish, got %d err=%v", len(activeList.Items), err)
	}
	if err := st.SetActive(ctx, "site-p", true, ref); err != nil {
		t.Fatalf("SetActive(true): %v", err)
	}
	activeList, err = st.List(ctx, "site-p", catalog.ListFilter{ActiveOnly: true})
	if err != nil || len(activeList.Items) != 3 {
		t.Fatalf("expected 3 active items after republish, got %d err=%v", len(activeList.Items), err)
	}
}

func TestStoreSearchLexicalMultiLanguageAndTiers(t *testing.T) {
	st, pool, _ := testStore(t)
	ctx := t.Context()

	t1 := time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC)
	items := []catalog.Item{
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "exact_title",
			Title:       "Café Noir",
			Description: "Detective mystery",
			Tags:        []string{"noir"},
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			Card:        map[string]any{"title": "Café Noir"},
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "exact_alias",
			Title:       "Midnight Coffee",
			Aliases:     []string{"Cafe Noir", "alpha", "beta"},
			Description: "Late night stories",
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "prefix_title",
			Title:       "Cafe Noir Chronicles",
			Description: "Extended edition",
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "sub_title",
			Title:       "Return to Cafe Noir City",
			Description: "Sequel volume",
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "body_match",
			Title:       "Rainy Alley",
			Description: "Set inside the legendary cafe noir district",
			Language:    "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "stopword_title",
			Title:       "The",
			Aliases:     []string{"La Mer"},
			Description: "Short stopword title preserved intact",
			Language:    "fr",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "jp_ga",
			Title:       "ガラスの仮面",
			Aliases:     []string{"進撃の巨人", "ドラえもん"},
			Description: "Japanese title with dakuten",
			Language:    "ja",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "jp_ka",
			Title:       "カラスの詩",
			Description: "Japanese title without dakuten",
			Language:    "ja",
			PublishedAt: &t1,
			Active:      true,
		},
		{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "inactive_match",
			Title:       "Cafe Noir",
			Language:    "en",
			PublishedAt: &t1,
			Active:      false,
		},
	}
	if err := st.Upsert(ctx, "site-s", items...); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// 1. Diacritic folding + strict non-overlapping tier ordering.
	hits, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{
		Query: "cafe\u200B noir", // includes zero-width space to verify stripping
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("SearchLexical cafe noir: %v", err)
	}
	gotIDs := make([]string, len(hits))
	for i, h := range hits {
		gotIDs[i] = h.Item.ID
	}
	wantOrder := []string{"exact_title", "exact_alias", "prefix_title", "sub_title", "body_match"}
	if !slices.Equal(gotIDs, wantOrder) {
		t.Fatalf("tier order = %v, want %v (hits=%+v)", gotIDs, wantOrder, hits)
	}
	if hits[0].Score < 0.99 || hits[1].Score != 0.92 || hits[2].Score < 0.84 || hits[2].Score > 0.89 ||
		hits[3].Score < 0.76 || hits[3].Score > 0.81 || hits[4].Score < 0.55 || hits[4].Score > 0.74 {
		t.Fatalf("tier scores out of bounds: %+v", hits)
	}
	if hits[0].Item.Card["title"] != "Café Noir" {
		t.Fatalf("expected Card returned on SearchLexical hit: %+v", hits[0].Item.Card)
	}

	// 2. Short non-English / stopword title preserved (no global English stopword stripping).
	stopHits, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{Query: "The", Limit: 10})
	if err != nil || len(stopHits) == 0 || stopHits[0].Item.ID != "stopword_title" {
		t.Fatalf("stopword title search = %+v, err=%v", stopHits, err)
	}

	// 3. Japanese CJK + dakuten preservation: ガラス must match jp_ga and NOT jp_ka (カラス).
	gaHits, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{Query: "ガラス", Limit: 10})
	if err != nil || len(gaHits) != 1 || gaHits[0].Item.ID != "jp_ga" {
		t.Fatalf("dakuten query ガラス = %+v, err=%v", gaHits, err)
	}
	kanjiHits, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{Query: "進撃", Limit: 10})
	if err != nil || len(kanjiHits) != 1 || kanjiHits[0].Item.ID != "jp_ga" {
		t.Fatalf("kanji alias query 進撃 = %+v, err=%v", kanjiHits, err)
	}

	// 4. Newline-delimited names_text: adjacent aliases ["alpha", "beta"] must NOT match "alpha\nbeta" or "abeta".
	crossHits, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{Query: "abeta", Limit: 10})
	if err != nil {
		t.Fatalf("cross-alias query: %v", err)
	}
	for _, h := range crossHits {
		if h.Item.ID == "exact_alias" && h.Reason == "substring_match" {
			t.Fatalf("adjacent aliases leaked across delimiter: %+v", h)
		}
	}

	// 5. Filter + ExcludeIDs enforced on SearchLexical.
	filteredHits, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{
		Query:      "cafe noir",
		ExcludeIDs: []string{"exact_title"},
		Filter:     &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("filtered SearchLexical: %v", err)
	}
	for _, h := range filteredHits {
		if h.Item.ID == "exact_title" {
			t.Fatalf("excluded ID returned in SearchLexical")
		}
	}

	// 6. Pre-DB bounds rejected as catalog.ErrInvalid.
	if _, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{Query: strings.Repeat("a", catalog.MaxSearchQueryBytes+1)}); !errors.Is(err, catalog.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for oversized query, got %v", err)
	}
	if _, err := st.SearchLexical(ctx, "site-s", catalog.LexicalSearchQuery{Query: strings.Repeat("w ", catalog.MaxSearchTokens+1)}); !errors.Is(err, catalog.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for too many tokens, got %v", err)
	}

	// 7. pg_trgm typo-safe fuzzy search (enabled dynamically if available in test DB).
	t.Run("pg_trgm typo fuzzy match", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_trgm`); err != nil {
			t.Skipf("pg_trgm extension unavailable in test Postgres: %v", err)
		}
		// Fresh schema migrated with pg_trgm active creates catalog_items_body_trgm_idx.
		trgmStore, _, _ := testStore(t)
		if err := trgmStore.Upsert(ctx, "site-trgm", catalog.Item{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "cyber_1",
			Title:       "Cyberpunk Odyssey",
			Description: "Futuristic adventure",
			Language:    "en",
			Active:      true,
		}); err != nil {
			t.Fatalf("Upsert trgm: %v", err)
		}
		typoHits, err := trgmStore.SearchLexical(ctx, "site-trgm", catalog.LexicalSearchQuery{
			Query: "cyberpnk",
			Limit: 10,
		})
		if err != nil {
			t.Fatalf("SearchLexical typo: %v", err)
		}
		if len(typoHits) != 1 || typoHits[0].Item.ID != "cyber_1" || typoHits[0].Reason != "fuzzy_match" {
			t.Fatalf("expected fuzzy_match for cyberpnk -> cyber_1, got %+v", typoHits)
		}
		if typoHits[0].Score < 0.20 || typoHits[0].Score > 0.495 {
			t.Fatalf("fuzzy score out of tier bounds [0.20, 0.495]: %v", typoHits[0].Score)
		}
	})
}

func TestStoreDiscoveryBrowseListByIDsFacetInLargeAndCounts(t *testing.T) {
	ctx := context.Background()
	st, _, _ := testStore(t)

	t1 := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 2, 10, 0, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)
	t4 := time.Date(2026, 4, 10, 0, 0, 0, 0, time.UTC)

	items := []catalog.Item{
		{
			System: "contentkit", Type: "gallery", ID: "ULID_MixedCase_1", Title: "Charlie Mecha",
			Tags: []string{"mecha", "sci-fi"}, Creators: []string{"rin"}, Language: "en",
			Facets:        map[string][]string{"rating": {"all_ages"}, "tag_big": {"v01", "v45"}},
			NumericFacets: map[string]float64{"pages": 50},
			PublishedAt:   &t1, Active: true,
		},
		{
			System: "contentkit", Type: "gallery", ID: "ULID_MixedCase_2", Title: "Alpha Stars",
			Tags: []string{"sci-fi"}, Creators: []string{"kai"}, Language: "ja",
			Facets:        map[string][]string{"rating": {"all_ages"}, "tag_big": {"v49"}},
			NumericFacets: map[string]float64{"pages": 200},
			PublishedAt:   &t2, Active: true,
		},
		{
			System: "contentkit", Type: "video", ID: "ULID_MixedCase_3", Title: "Bravo Odyssey",
			Tags: []string{"mecha", "action"}, Creators: []string{"rin"}, Language: "en",
			Facets:        map[string][]string{"rating": {"r18"}, "tag_big": {"v99"}},
			NumericFacets: map[string]float64{"pages": 10},
			PublishedAt:   &t3, Active: true,
		},
		{
			System: "contentkit", Type: "gallery", ID: "ULID_MixedCase_4", Title: "Delta NoPages",
			Tags: []string{"romance"}, Creators: []string{"mika"}, Language: "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t4, Active: true, // missing numeric_facets.pages
		},
		{
			System: "contentkit", Type: "gallery", ID: "ULID_Inactive_5", Title: "Inactive Item",
			Tags: []string{"mecha"}, Creators: []string{"rin"}, Language: "en",
			Facets:      map[string][]string{"rating": {"all_ages"}},
			PublishedAt: &t4, Active: false,
		},
		{
			System: "other_sys", Type: "post", ID: "post_1", Title: "Other System Post",
			Tags: []string{"news"}, Language: "en",
			PublishedAt: &t4, Active: true,
		},
	}
	if err := st.Upsert(ctx, "disc-site", items...); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// 1. ListKinds (system-scoped and scope-wide).
	ckKinds, err := st.ListKinds(ctx, "disc-site", "contentkit")
	if err != nil {
		t.Fatalf("ListKinds(contentkit): %v", err)
	}
	if len(ckKinds) != 2 || ckKinds[0] != "gallery" || ckKinds[1] != "video" {
		t.Fatalf("ListKinds(contentkit) = %v, want [gallery video]", ckKinds)
	}
	allKinds, err := st.ListKinds(ctx, "disc-site", "")
	if err != nil {
		t.Fatalf("ListKinds(all): %v", err)
	}
	if len(allKinds) != 3 || allKinds[0] != "gallery" || allKinds[1] != "post" || allKinds[2] != "video" {
		t.Fatalf("ListKinds(all) = %v, want [gallery post video]", allKinds)
	}

	// 2. ListByIDs preserves case sensitivity and compiles full ListFilter in SQL.
	byIDs, err := st.ListByIDs(ctx, "disc-site",
		[]string{"ULID_MixedCase_1", "ulid_mixedcase_2", "ULID_MixedCase_3", "ULID_Inactive_5"},
		catalog.ListFilter{
			System:     "contentkit",
			ActiveOnly: true,
			Filter:     &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
		},
	)
	if err != nil {
		t.Fatalf("ListByIDs: %v", err)
	}
	if len(byIDs) != 1 || byIDs[0].ID != "ULID_MixedCase_1" {
		t.Fatalf("ListByIDs = %+v, want only ULID_MixedCase_1 (exact case, active, all_ages)", byIDs)
	}

	// 3. Filter.IDIn case sensitivity + FacetIn with >32 values (?| SQL path) parity with Filter.Matches.
	vals50 := make([]string, 50)
	for i := range vals50 {
		vals50[i] = fmt.Sprintf("v%02d", i)
	}
	largeFacetFilter := &catalog.Filter{FacetIn: &catalog.FacetIn{Key: "tag_big", Values: vals50}}
	brLarge, err := st.Browse(ctx, "disc-site", catalog.BrowseQuery{
		System: "contentkit",
		Filter: largeFacetFilter,
		Sort:   "title",
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Browse large FacetIn (>32): %v", err)
	}
	if brLarge.Total != 2 || len(brLarge.Items) != 2 || brLarge.Items[0].ID != "ULID_MixedCase_2" || brLarge.Items[1].ID != "ULID_MixedCase_1" {
		t.Fatalf("Browse large FacetIn = %+v, want [ULID_MixedCase_2, ULID_MixedCase_1]", brLarge)
	}
	// NOT(large FacetIn) must match items missing tag_big (strict 2-valued parity with Matches).
	notLarge := &catalog.Filter{Not: largeFacetFilter}
	brNotLarge, err := st.Browse(ctx, "disc-site", catalog.BrowseQuery{
		System: "contentkit",
		Filter: notLarge,
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Browse NOT(large FacetIn): %v", err)
	}
	if brNotLarge.Total != 2 {
		t.Fatalf("NOT(large FacetIn) total = %d, want 2 (ULID_MixedCase_3 & ULID_MixedCase_4)", brNotLarge.Total)
	}
	for _, it := range items {
		if it.System != "contentkit" || !it.Active {
			continue
		}
		gotIn := false
		for _, bi := range brLarge.Items {
			if bi.ID == it.ID {
				gotIn = true
			}
		}
		if gotIn != largeFacetFilter.Matches(it) {
			t.Fatalf("SQL/Matches mismatch on %s: sql=%v mem=%v", it.ID, gotIn, largeFacetFilter.Matches(it))
		}
	}

	// IDIn filter SQL parity (mixed case).
	brIDIn, err := st.Browse(ctx, "disc-site", catalog.BrowseQuery{
		System: "contentkit",
		Filter: &catalog.Filter{IDIn: []string{"ULID_MixedCase_2", "ulid_mixedcase_1"}},
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Browse IDIn: %v", err)
	}
	if brIDIn.Total != 1 || len(brIDIn.Items) != 1 || brIDIn.Items[0].ID != "ULID_MixedCase_2" {
		t.Fatalf("Browse IDIn = %+v, want only ULID_MixedCase_2", brIDIn)
	}

	// 4. Browse Sort modes: newest, oldest, title, random (seeded), numeric:pages:desc & asc (NULLS LAST).
	checkOrder := func(sortMode, seed string, want []string) {
		t.Helper()
		br, err := st.Browse(ctx, "disc-site", catalog.BrowseQuery{
			System:     "contentkit",
			Sort:       sortMode,
			RandomSeed: seed,
			Limit:      10,
		})
		if err != nil {
			t.Fatalf("Browse(sort=%s): %v", sortMode, err)
		}
		if br.Total != len(want) || len(br.Items) != len(want) {
			t.Fatalf("Browse(sort=%s) len=%d total=%d, want %d", sortMode, len(br.Items), br.Total, len(want))
		}
		for i, w := range want {
			if br.Items[i].ID != w {
				t.Fatalf("Browse(sort=%s)[%d] = %s, want %s (full=%v)", sortMode, i, br.Items[i].ID, w, br.Items)
			}
		}
	}
	checkOrder("newest", "", []string{"ULID_MixedCase_4", "ULID_MixedCase_3", "ULID_MixedCase_2", "ULID_MixedCase_1"})
	checkOrder("oldest", "", []string{"ULID_MixedCase_1", "ULID_MixedCase_2", "ULID_MixedCase_3", "ULID_MixedCase_4"})
	checkOrder("title", "", []string{"ULID_MixedCase_2", "ULID_MixedCase_3", "ULID_MixedCase_1", "ULID_MixedCase_4"})
	checkOrder("numeric:pages:desc", "", []string{"ULID_MixedCase_2", "ULID_MixedCase_1", "ULID_MixedCase_3", "ULID_MixedCase_4"})
	checkOrder("numeric:pages:asc", "", []string{"ULID_MixedCase_3", "ULID_MixedCase_1", "ULID_MixedCase_2", "ULID_MixedCase_4"})

	// Deterministic seeded random.
	rand1, err := st.Browse(ctx, "disc-site", catalog.BrowseQuery{System: "contentkit", Sort: "random", RandomSeed: "det-seed-1", Limit: 10})
	if err != nil {
		t.Fatalf("Browse random 1: %v", err)
	}
	rand2, err := st.Browse(ctx, "disc-site", catalog.BrowseQuery{System: "contentkit", Sort: "random", RandomSeed: "det-seed-1", Limit: 10})
	if err != nil {
		t.Fatalf("Browse random 2: %v", err)
	}
	for i := range rand1.Items {
		if rand1.Items[i].ID != rand2.Items[i].ID {
			t.Fatalf("seeded random not deterministic: %v vs %v", rand1.Items, rand2.Items)
		}
	}

	// 5. Offset >= Total still returns exact Total (separate COUNT(*)) AND initialized FacetCounts!
	beyond, err := st.Browse(ctx, "disc-site", catalog.BrowseQuery{
		System:          "contentkit",
		Sort:            "newest",
		Limit:           2,
		Offset:          10,
		FacetsRequested: []string{"tags", "creators", "language", "kind", "rating", "empty_facet"},
	})
	if err != nil {
		t.Fatalf("Browse offset beyond total: %v", err)
	}
	if beyond.Total != 4 || len(beyond.Items) != 0 {
		t.Fatalf("offset>=total: total=%d len=%d, want total=4 len=0", beyond.Total, len(beyond.Items))
	}
	if beyond.FacetCounts["empty_facet"] == nil || len(beyond.FacetCounts["empty_facet"]) != 0 {
		t.Fatalf("empty_facet must be initialized non-nil empty slice: %#v", beyond.FacetCounts["empty_facet"])
	}
	if len(beyond.FacetCounts["kind"]) != 2 || beyond.FacetCounts["kind"][0] != (catalog.FacetCount{Value: "gallery", Count: 3}) {
		t.Fatalf("unexpected kind facet counts: %+v", beyond.FacetCounts["kind"])
	}
	if len(beyond.FacetCounts["rating"]) != 2 || beyond.FacetCounts["rating"][0] != (catalog.FacetCount{Value: "all_ages", Count: 3}) {
		t.Fatalf("unexpected rating facet counts: %+v", beyond.FacetCounts["rating"])
	}
	if len(beyond.FacetCounts["language"]) != 2 || beyond.FacetCounts["language"][0] != (catalog.FacetCount{Value: "en", Count: 3}) {
		t.Fatalf("unexpected language facet counts: %+v", beyond.FacetCounts["language"])
	}

	// 6. Empty-query SearchLexical succeeds in browse mode.
	emptyHits, err := st.SearchLexical(ctx, "disc-site", catalog.LexicalSearchQuery{
		System: "contentkit",
		Query:  "",
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("SearchLexical empty query: %v", err)
	}
	if len(emptyHits) != 2 || emptyHits[0].Item.ID != "ULID_MixedCase_4" {
		t.Fatalf("empty-query SearchLexical = %+v, want newest first", emptyHits)
	}
}

func TestSearchNormalizeMatchesSQL(t *testing.T) {
	ctx := t.Context()
	st, pool, schema := testStore(t)
	_ = st

	cases := []string{
		"",
		"   \t\n\r  ",
		"\u200B\u200C\u200D\uFEFF",
		"Café Noir",
		"cafe\u200B noir",
		"Crème Brûlée Pokémon",
		"  HELLO\t\nWORLD  ",
		"ＡＢＣ １２３",
		"ガラスの仮面",
		"カラスの詩",
		"がんばる",
		"かんばる",
		"進撃の巨人",
		"별빛 모험",
		"İstanbul",
		"naïve façade résumé",
		"hello\u00A0world\u3000test",
		"Star+Wars (Episode-1) OR \"New\"",
	}
	for _, raw := range cases {
		var sqlNorm string
		if err := pool.QueryRow(ctx, `SELECT `+pgx.Identifier{schema}.Sanitize()+`.ui_search_normalize($1)`, raw).Scan(&sqlNorm); err != nil {
			t.Fatalf("ui_search_normalize(%q): %v", raw, err)
		}
		goNorm := normalizeSearchQuery(raw)
		if goNorm != sqlNorm {
			t.Errorf("normalizeSearchQuery(%q) = %q, want SQL %q", raw, goNorm, sqlNorm)
		}
	}
}

func TestBrowseFacetsFoldedTotalNoCountAndBrowseItems(t *testing.T) {
	ctx := t.Context()
	st, _, _ := testStore(t)

	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	items := []catalog.Item{
		{System: "contentkit", Type: "gallery", ID: "b1", Title: "Alpha", Tags: []string{"sci-fi"}, Language: "en", PublishedAt: ptrTime(base.Add(1 * time.Hour)), Active: true},
		{System: "contentkit", Type: "gallery", ID: "b2", Title: "Beta", Tags: []string{"sci-fi", "noir"}, Language: "en", PublishedAt: ptrTime(base.Add(2 * time.Hour)), Active: true},
		{System: "contentkit", Type: "video", ID: "b3", Title: "Gamma", Tags: []string{"noir"}, Language: "ja", PublishedAt: ptrTime(base.Add(3 * time.Hour)), Active: true},
		{System: "contentkit", Type: "gallery", ID: "b4", Title: "Delta", Tags: []string{"romance"}, Language: "en", PublishedAt: ptrTime(base.Add(4 * time.Hour)), Active: true},
		{System: "contentkit", Type: "gallery", ID: "b5-inactive", Title: "Hidden", Tags: []string{"sci-fi"}, Language: "en", PublishedAt: ptrTime(base.Add(5 * time.Hour)), Active: false},
	}
	if err := st.Upsert(ctx, "browse-site", items...); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// 1. Browse with facets computes exact Total + FacetCounts in one materialized CTE scan.
	br, err := st.Browse(ctx, "browse-site", catalog.BrowseQuery{
		System:          "contentkit",
		Sort:            "newest",
		Limit:           2,
		Offset:          0,
		FacetsRequested: []string{"tags", "kind", "language"},
	})
	if err != nil {
		t.Fatalf("Browse with facets: %v", err)
	}
	if br.Total != 4 || !br.HasMore || len(br.Items) != 2 || br.Items[0].ID != "b4" || br.Items[1].ID != "b3" {
		t.Fatalf("Browse with facets unexpected: total=%d hasMore=%v items=%+v", br.Total, br.HasMore, br.Items)
	}
	cfTotal, cfFacets, err := st.CountAndFacets(ctx, "browse-site", catalog.BrowseQuery{
		System:          "contentkit",
		FacetsRequested: []string{"tags", "kind", "language"},
	})
	if err != nil {
		t.Fatalf("CountAndFacets: %v", err)
	}
	if cfTotal != br.Total || len(cfFacets["kind"]) != len(br.FacetCounts["kind"]) || len(cfFacets["tags"]) != len(br.FacetCounts["tags"]) {
		t.Fatalf("CountAndFacets mismatch vs Browse: cf=(%d,%+v) br=(%d,%+v)", cfTotal, cfFacets, br.Total, br.FacetCounts)
	}

	// 2. Empty result set with facets returns Total=0 and initialized empty facet slices.
	emptyBr, err := st.Browse(ctx, "browse-site", catalog.BrowseQuery{
		System:          "contentkit",
		Tags:            []string{"nonexistent"},
		Limit:           10,
		FacetsRequested: []string{"tags", "kind"},
	})
	if err != nil {
		t.Fatalf("Browse empty with facets: %v", err)
	}
	if emptyBr.Total != 0 || emptyBr.HasMore || len(emptyBr.Items) != 0 || emptyBr.FacetCounts["tags"] == nil || len(emptyBr.FacetCounts["tags"]) != 0 {
		t.Fatalf("empty Browse with facets unexpected: %+v", emptyBr)
	}

	// 3. NoCount skips COUNT(*) and computes HasMore via LIMIT+1.
	nc1, err := st.Browse(ctx, "browse-site", catalog.BrowseQuery{
		System:  "contentkit",
		Sort:    "newest",
		Limit:   2,
		Offset:  0,
		NoCount: true,
	})
	if err != nil {
		t.Fatalf("Browse NoCount page 1: %v", err)
	}
	if nc1.Total != 0 || !nc1.HasMore || len(nc1.Items) != 2 || nc1.Items[0].ID != "b4" || nc1.Items[1].ID != "b3" {
		t.Fatalf("NoCount page 1 unexpected: %+v", nc1)
	}
	nc2, err := st.Browse(ctx, "browse-site", catalog.BrowseQuery{
		System:  "contentkit",
		Sort:    "newest",
		Limit:   2,
		Offset:  2,
		NoCount: true,
	})
	if err != nil {
		t.Fatalf("Browse NoCount page 2: %v", err)
	}
	if nc2.Total != 0 || nc2.HasMore || len(nc2.Items) != 2 || nc2.Items[0].ID != "b2" || nc2.Items[1].ID != "b1" {
		t.Fatalf("NoCount page 2 unexpected: %+v", nc2)
	}

	// 4. BrowseItems returns exact ordered page without COUNT(*).
	bi, err := st.BrowseItems(ctx, "browse-site", catalog.BrowseQuery{
		System: "contentkit",
		Sort:   "title",
		Limit:  3,
	})
	if err != nil {
		t.Fatalf("BrowseItems: %v", err)
	}
	if len(bi) != 3 || bi[0].ID != "b1" || bi[1].ID != "b2" || bi[2].ID != "b4" {
		t.Fatalf("BrowseItems unexpected: %+v", bi)
	}
}

func TestSearchLexicalShortCircuitsAndPreservesFallbackRanking(t *testing.T) {
	ctx := t.Context()
	_, pool, _ := testStore(t)
	if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_trgm`); err != nil {
		t.Skipf("pg_trgm unavailable: %v", err)
	}
	trgmStore, _, _ := testStore(t)
	t1 := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

	if err := trgmStore.Upsert(ctx, "sc-site",
		catalog.Item{System: "contentkit", Type: "gallery", ID: "exact", Title: "Starlight", PublishedAt: &t1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "prefix1", Title: "Starlight Chronicles", PublishedAt: &t1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "prefix2", Title: "Starlight Express", PublishedAt: &t1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "sub", Title: "UltraStarlight", PublishedAt: &t1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "fuzzy", Title: "Starlght Drift", PublishedAt: &t1, Active: true},
	); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// 1. Limit=2 satisfied by exact + prefix: top-tier short-circuits substring and fuzzy cleanly.
	top2, err := trgmStore.SearchLexical(ctx, "sc-site", catalog.LexicalSearchQuery{Query: "starlight", Limit: 2})
	if err != nil {
		t.Fatalf("SearchLexical limit=2: %v", err)
	}
	if len(top2) != 2 || top2[0].Item.ID != "exact" || top2[0].Reason != "exact_title" || top2[1].Reason != "prefix_match" {
		t.Fatalf("limit=2 unexpected: %+v", top2)
	}

	// 2. Limit=10 has <10 exact/prefix hits: substring ("UltraStarlight") and fuzzy ("Starlght Drift") both surface in strict tier order.
	all, err := trgmStore.SearchLexical(ctx, "sc-site", catalog.LexicalSearchQuery{Query: "starlight", Limit: 10})
	if err != nil {
		t.Fatalf("SearchLexical limit=10: %v", err)
	}
	if len(all) != 5 {
		t.Fatalf("limit=10 got %d hits, want 5: %+v", len(all), all)
	}
	if all[0].Item.ID != "exact" || all[3].Item.ID != "sub" || all[3].Reason != "substring_match" || all[4].Item.ID != "fuzzy" || all[4].Reason != "fuzzy_match" {
		t.Fatalf("limit=10 tier order unexpected: %+v", all)
	}
}

func TestStoreUpsertAndSetActiveNoOpGuard(t *testing.T) {
	ctx := t.Context()
	_, pool, schema := testStore(t)

	clock := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	st, err := New(pool, Config{
		Schema: schema,
		Now:    func() time.Time { return clock },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	pub := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	itemWithPub := catalog.Item{
		System:           "contentkit",
		Type:             "gallery",
		ID:               "noop_pub",
		Title:            "Static Title",
		Description:      "Static description",
		Aliases:          []string{"Alt Name"},
		Tags:             []string{"sci-fi", "space"},
		Creators:         []string{"rin"},
		Language:         "en",
		AccessTiers:      []string{"plus"},
		BlockedCountries: []string{"DE"},
		Facets:           map[string][]string{"rating": {"all_ages"}, "series": {"s1"}},
		NumericFacets:    map[string]float64{"pages": 42},
		Card:             map[string]any{"thumb": "https://example.com/1.webp"},
		PublishedAt:      &pub,
		Active:           true,
		Metadata:         map[string]any{"v": float64(1)},
	}
	itemNilPub := catalog.Item{
		System: "contentkit",
		Type:   "gallery",
		ID:     "noop_nil_pub",
		Title:  "Draft Title",
		Active: true,
	}

	if err := st.Upsert(ctx, "noop-site", itemWithPub, itemNilPub); err != nil {
		t.Fatalf("initial Upsert: %v", err)
	}

	readTupleMeta := func(id string) (ctid string, xmin string, updatedAt time.Time) {
		t.Helper()
		q := `SELECT ctid::text, xmin::text, updated_at FROM ` + pgx.Identifier{schema}.Sanitize() + `.catalog_items WHERE scope=$1 AND system='contentkit' AND kind='gallery' AND id=$2`
		if err := pool.QueryRow(ctx, q, "noop-site", id).Scan(&ctid, &xmin, &updatedAt); err != nil {
			t.Fatalf("readTupleMeta(%s): %v", id, err)
		}
		return ctid, xmin, updatedAt.UTC()
	}

	ctid1, xmin1, upd1 := readTupleMeta("noop_pub")
	ctidNil1, xminNil1, updNil1 := readTupleMeta("noop_nil_pub")
	if !upd1.Equal(clock) || !updNil1.Equal(clock) {
		t.Fatalf("initial updated_at mismatch: pub=%v nil=%v want=%v", upd1, updNil1, clock)
	}

	// Re-upserting identical rows at a later clock MUST be a complete no-op
	// (no heap rewrite: ctid, xmin, and updated_at stay unchanged; note Postgres
	// records a lock-only XID in xmax before evaluating ON CONFLICT WHERE).
	clock = clock.Add(5 * time.Minute)
	if err := st.Upsert(ctx, "noop-site", itemWithPub, itemNilPub); err != nil {
		t.Fatalf("identical Upsert: %v", err)
	}
	ctid2, xmin2, upd2 := readTupleMeta("noop_pub")
	ctidNil2, xminNil2, updNil2 := readTupleMeta("noop_nil_pub")
	if ctid2 != ctid1 || xmin2 != xmin1 || !upd2.Equal(upd1) {
		t.Fatalf("identical Upsert rewrote noop_pub: before=(%s,%s,%v) after=(%s,%s,%v)", ctid1, xmin1, upd1, ctid2, xmin2, upd2)
	}
	if ctidNil2 != ctidNil1 || xminNil2 != xminNil1 || !updNil2.Equal(updNil1) {
		t.Fatalf("identical Upsert rewrote noop_nil_pub: before=(%s,%s,%v) after=(%s,%s,%v)", ctidNil1, xminNil1, updNil1, ctidNil2, xminNil2, updNil2)
	}

	// Changing any mutable field (including NULL -> non-NULL PublishedAt) MUST update.
	clock = clock.Add(5 * time.Minute)
	itemWithPub.Title = "Updated Title"
	itemNilPub.PublishedAt = &pub
	if err := st.Upsert(ctx, "noop-site", itemWithPub, itemNilPub); err != nil {
		t.Fatalf("changed Upsert: %v", err)
	}
	ctid3, xmin3, upd3 := readTupleMeta("noop_pub")
	ctidNil3, xminNil3, updNil3 := readTupleMeta("noop_nil_pub")
	if ctid3 == ctid1 || xmin3 == xmin1 || !upd3.Equal(clock) {
		t.Fatalf("changed Upsert did not rewrite noop_pub: before=(%s,%s,%v) after=(%s,%s,%v) want=%v", ctid1, xmin1, upd1, ctid3, xmin3, upd3, clock)
	}
	if ctidNil3 == ctidNil1 || xminNil3 == xminNil1 || !updNil3.Equal(clock) {
		t.Fatalf("changed Upsert did not rewrite noop_nil_pub: before=(%s,%s,%v) after=(%s,%s,%v) want=%v", ctidNil1, xminNil1, updNil1, ctidNil3, xminNil3, updNil3, clock)
	}
	gotPub, err := st.Get(ctx, "noop-site", "contentkit", "gallery", "noop_pub")
	if err != nil || gotPub.Title != "Updated Title" {
		t.Fatalf("Get after update: item=%+v err=%v", gotPub, err)
	}

	// SetActive no-op guard: setting active=true on already-active item must not rewrite row.
	ctidBeforeSet, _, updBeforeSet := readTupleMeta("noop_pub")
	clock = clock.Add(5 * time.Minute)
	ref := catalog.DeleteRef{System: "contentkit", Type: "gallery", ID: "noop_pub"}
	if err := st.SetActive(ctx, "noop-site", true, ref); err != nil {
		t.Fatalf("SetActive(true) no-op: %v", err)
	}
	ctidAfterNoOp, _, updAfterNoOp := readTupleMeta("noop_pub")
	if ctidAfterNoOp != ctidBeforeSet || !updAfterNoOp.Equal(updBeforeSet) {
		t.Fatalf("SetActive(true) rewrote already-active row: before=(%s,%v) after=(%s,%v)", ctidBeforeSet, updBeforeSet, ctidAfterNoOp, updAfterNoOp)
	}

	// SetActive(false) changes state and bumps updated_at.
	clock = clock.Add(5 * time.Minute)
	if err := st.SetActive(ctx, "noop-site", false, ref); err != nil {
		t.Fatalf("SetActive(false): %v", err)
	}
	_, _, updAfterDisable := readTupleMeta("noop_pub")
	if !updAfterDisable.Equal(clock) {
		t.Fatalf("SetActive(false) did not bump updated_at: got=%v want=%v", updAfterDisable, clock)
	}
}

func TestStoreMigration0006IndexesAndSearchCapabilityGuard(t *testing.T) {
	ctx := t.Context()
	st, pool, schema := testStore(t)

	indexExists := func(name string) bool {
		t.Helper()
		var exists bool
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM pg_indexes
				WHERE schemaname = $1 AND tablename = 'catalog_items' AND indexname = $2
			)
		`, schema, name).Scan(&exists); err != nil {
			t.Fatalf("check index %s: %v", name, err)
		}
		return exists
	}

	for _, wantIdx := range []string{
		"catalog_items_scope_id_idx",
		"catalog_items_scope_published_asc_active_idx",
		"catalog_items_scope_norm_title_active_idx",
	} {
		if !indexExists(wantIdx) {
			t.Fatalf("expected migration 0006 index %s to exist in schema %s", wantIdx, schema)
		}
	}
	for _, droppedIdx := range []string{
		"catalog_items_search_tsv_gin_idx",
		"catalog_items_blocked_countries_gin_idx",
		"catalog_items_access_tiers_gin_idx",
	} {
		if indexExists(droppedIdx) {
			t.Fatalf("expected migration 0006 to drop dead GIN index %s in schema %s", droppedIdx, schema)
		}
	}

	// Verify ListByIDs with ActiveOnly: false, single-KindIn Browse, sort=oldest/title,
	// and single-facet projection all work end-to-end.
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err := st.Upsert(ctx, "idx-site",
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_old", Title: "Zebra", Language: "en", PublishedAt: &t1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_new", Title: "Alpha", Language: "ja", PublishedAt: &t2, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_inactive", Title: "Hidden", Language: "en", PublishedAt: &t1, Active: false},
		catalog.Item{System: "contentkit", Type: "video", ID: "v_1", Title: "Video", Language: "en", PublishedAt: &t2, Active: true},
	); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	allByIDs, err := st.ListByIDs(ctx, "idx-site", []string{"g_old", "g_inactive"}, catalog.ListFilter{ActiveOnly: false})
	if err != nil {
		t.Fatalf("ListByIDs(ActiveOnly=false): %v", err)
	}
	if len(allByIDs) != 2 {
		t.Fatalf("ListByIDs(ActiveOnly=false) got %d items, want 2", len(allByIDs))
	}

	oldest, err := st.Browse(ctx, "idx-site", catalog.BrowseQuery{
		Filter:          &catalog.Filter{KindIn: []string{"gallery"}},
		Sort:            "oldest",
		Limit:           10,
		FacetsRequested: []string{"language"},
	})
	if err != nil {
		t.Fatalf("Browse oldest + single KindIn + language facet: %v", err)
	}
	if oldest.Total != 2 || len(oldest.Items) != 2 || oldest.Items[0].ID != "g_old" || oldest.Items[1].ID != "g_new" {
		t.Fatalf("Browse oldest unexpected: %+v", oldest)
	}
	if len(oldest.FacetCounts["language"]) != 2 {
		t.Fatalf("Browse single-column facet counts unexpected: %+v", oldest.FacetCounts)
	}

	byTitle, err := st.Browse(ctx, "idx-site", catalog.BrowseQuery{
		Filter: &catalog.Filter{KindIn: []string{"gallery"}},
		Sort:   "title",
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Browse title: %v", err)
	}
	if len(byTitle.Items) != 2 || byTitle.Items[0].ID != "g_new" || byTitle.Items[1].ID != "g_old" {
		t.Fatalf("Browse title unexpected: %+v", byTitle)
	}

	// Verify loadSearchCapabilities gates Route 6 (pg_trgm <<%) on index existence,
	// not just pg_extension presence.
	t.Run("missing pg_trgm index disables Route 6", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_trgm`); err != nil {
			t.Skipf("pg_trgm unavailable: %v", err)
		}
		trgmStore, trgmPool, trgmSchema := testStore(t)
		if err := trgmStore.Upsert(ctx, "guard-site", catalog.Item{
			System: "contentkit", Type: "gallery", ID: "cyber_1", Title: "Cyberpunk Odyssey", Active: true,
		}); err != nil {
			t.Fatalf("Upsert: %v", err)
		}

		// With index present, capabilities report pgtrgmBodyIdx=true.
		capsWith, err := trgmStore.loadSearchCapabilities(ctx)
		if err != nil {
			t.Fatalf("loadSearchCapabilities with index: %v", err)
		}
		if capsWith.pgtrgmSchema == "" || !capsWith.pgtrgmBodyIdx {
			t.Fatalf("expected pgtrgmSchema and pgtrgmBodyIdx=true, got %+v", capsWith)
		}

		// Drop the index and inspect with a fresh Store instance (uncached caps).
		if _, err := trgmPool.Exec(ctx, `DROP INDEX `+pgx.Identifier{trgmSchema}.Sanitize()+`.catalog_items_body_trgm_idx`); err != nil {
			t.Fatalf("DROP INDEX catalog_items_body_trgm_idx: %v", err)
		}
		freshStore, err := New(trgmPool, Config{Schema: trgmSchema})
		if err != nil {
			t.Fatalf("New freshStore: %v", err)
		}
		capsWithout, err := freshStore.loadSearchCapabilities(ctx)
		if err != nil {
			t.Fatalf("loadSearchCapabilities without index: %v", err)
		}
		if capsWithout.pgtrgmSchema == "" || capsWithout.pgtrgmBodyIdx {
			t.Fatalf("expected pgtrgmSchema!='' and pgtrgmBodyIdx=false when index dropped, got %+v", capsWithout)
		}
		// Typo query must NOT fall back to unindexed <<% scan.
		typoHits, err := freshStore.SearchLexical(ctx, "guard-site", catalog.LexicalSearchQuery{Query: "cyberpnk", Limit: 10})
		if err != nil {
			t.Fatalf("SearchLexical without trgm index: %v", err)
		}
		if len(typoHits) != 0 {
			t.Fatalf("expected 0 fuzzy hits when catalog_items_body_trgm_idx is missing, got %+v", typoHits)
		}
	})
}

func ptrTime(t time.Time) *time.Time { return &t }

type testQueryCounterTracer struct {
	count atomic.Int64
}

func (q *testQueryCounterTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	q.count.Add(1)
	return ctx
}

func (q *testQueryCounterTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
}

func (q *testQueryCounterTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (q *testQueryCounterTracer) TraceBatchQuery(_ context.Context, _ *pgx.Conn, _ pgx.TraceBatchQueryData) {
	q.count.Add(1)
}

func (q *testQueryCounterTracer) TraceBatchEnd(_ context.Context, _ *pgx.Conn, _ pgx.TraceBatchEndData) {
}

func (q *testQueryCounterTracer) Count() int64 {
	return q.count.Load()
}

func openTracedPrimaryAndReadPools(t *testing.T, url string) (*pgxpool.Pool, *pgxpool.Pool, *testQueryCounterTracer, *testQueryCounterTracer) {
	t.Helper()
	primaryTracer := &testQueryCounterTracer{}
	primaryCfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse primary pool config: %v", err)
	}
	primaryCfg.ConnConfig.Tracer = primaryTracer
	primaryPool, err := pgxpool.NewWithConfig(t.Context(), primaryCfg)
	if err != nil {
		t.Fatalf("open primary pool: %v", err)
	}
	t.Cleanup(primaryPool.Close)

	readTracer := &testQueryCounterTracer{}
	readCfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse read pool config: %v", err)
	}
	if readCfg.ConnConfig.RuntimeParams == nil {
		readCfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	readCfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	readCfg.ConnConfig.Tracer = readTracer
	readPool, err := pgxpool.NewWithConfig(t.Context(), readCfg)
	if err != nil {
		t.Fatalf("open read pool: %v", err)
	}
	t.Cleanup(readPool.Close)

	return primaryPool, readPool, primaryTracer, readTracer
}

func TestIsPGroongaError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "production PGrnLookupWithSize string error",
			err:  errors.New("ERROR: pgroonga: PGrnLookupWithSize: object isn't found: <Sources92859>"),
			want: true,
		},
		{
			name: "wrapped pgconn PgError with PGrnLookupWithSize",
			err: fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
				Severity: "ERROR",
				Code:     "XX000",
				Message:  "pgroonga: PGrnLookupWithSize: object isn't found: <Sources92859>",
			}),
			want: true,
		},
		{
			name: "pgconn PgError with PGrn only in message",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "XX000",
				Message:  "PGrnOpenDatabase failed",
			},
			want: true,
		},
		{
			name: "pgconn PgError with pgroonga in detail",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "XX000",
				Message:  "internal error",
				Detail:   "PGroonga WAL missing",
			},
			want: true,
		},
		{
			name: "generic pgroonga error",
			err:  errors.New("pgroonga: failed to open index"),
			want: true,
		},
		{
			name: "statement timeout pgconn error",
			err: &pgconn.PgError{
				Severity: "ERROR",
				Code:     "57014",
				Message:  "canceling statement due to statement timeout",
			},
			want: false,
		},
		{
			name: "context deadline exceeded",
			err:  context.DeadlineExceeded,
			want: false,
		},
		{
			name: "pgx no rows",
			err:  pgx.ErrNoRows,
			want: false,
		},
		{
			name: "unrelated postgres error",
			err:  errors.New(`relation "crm.catalog_items" does not exist`),
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isPGroongaError(tc.err); got != tc.want {
				t.Fatalf("isPGroongaError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestPGroongaReplicaNeedsPrimaryFromWAL(t *testing.T) {
	tests := []struct {
		name       string
		inRecovery bool
		walRM      string
		enableWAL  string
		want       bool
	}{
		{"standby both off", true, "off", "off", true},
		{"standby both empty", true, "", "", true},
		{"standby walRM on", true, "on", "off", false},
		{"standby enableWAL on", true, "off", "on", false},
		{"standby walRM uppercase ON", true, " ON ", "off", false},
		{"primary both off", false, "off", "off", false},
		{"primary both empty", false, "", "", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := pgroongaReplicaNeedsPrimaryFromWAL(tc.inRecovery, tc.walRM, tc.enableWAL); got != tc.want {
				t.Fatalf("pgroongaReplicaNeedsPrimaryFromWAL(%v, %q, %q) = %v, want %v",
					tc.inRecovery, tc.walRM, tc.enableWAL, got, tc.want)
			}
		})
	}
}

func TestStorePGroongaReadReplicaFallback(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL catalog tests")
	}
	ctx := t.Context()
	primaryPool, readPool, primaryTracer, readTracer := openTracedPrimaryAndReadPools(t, url)

	schema := "crm_cat_rr_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		dropCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := primaryPool.Exec(dropCtx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	if err := Migrate(ctx, primaryPool, schema); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	seedStore, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
	if err != nil {
		t.Fatalf("New seedStore: %v", err)
	}
	pub := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	if err := seedStore.Upsert(ctx, "rr-site",
		catalog.Item{
			System:      "contentkit",
			Type:        "gallery",
			ID:          "gal_star",
			Title:       "Starlight Chronicle",
			Description: "Galactic voyage",
			Tags:        []string{"scifi"},
			Language:    "en",
			PublishedAt: &pub,
			Active:      true,
		},
	); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	assertOnReadPool := func(t *testing.T, name string, fn func() error) {
		t.Helper()
		pBefore := primaryTracer.Count()
		rBefore := readTracer.Count()
		if err := fn(); err != nil {
			t.Fatalf("%s failed: %v", name, err)
		}
		if pDelta := primaryTracer.Count() - pBefore; pDelta != 0 {
			t.Fatalf("%s: expected 0 primary queries, got %d", name, pDelta)
		}
		if rDelta := readTracer.Count() - rBefore; rDelta <= 0 {
			t.Fatalf("%s: expected readPool queries > 0, got %d", name, rDelta)
		}
	}

	t.Run("forced primary routes SearchLexical to primary while keeping non-PGroonga reads on readPool", func(t *testing.T) {
		st, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		// Warm capability cache before latching primary.
		if _, err := st.loadSearchCapabilities(ctx); err != nil {
			t.Fatalf("loadSearchCapabilities: %v", err)
		}
		st.pgroongaForcePrimary.Store(true)

		pBefore := primaryTracer.Count()
		rBefore := readTracer.Count()
		hits, err := st.SearchLexical(ctx, "rr-site", catalog.LexicalSearchQuery{Query: "Starlight", Limit: 10})
		if err != nil {
			t.Fatalf("SearchLexical: %v", err)
		}
		if len(hits) != 1 || hits[0].Item.ID != "gal_star" {
			t.Fatalf("unexpected SearchLexical hits: %+v", hits)
		}
		if primaryTracer.Count()-pBefore <= 0 || readTracer.Count()-rBefore != 0 {
			t.Fatalf("expected SearchLexical on primary only: primaryDelta=%d readDelta=%d",
				primaryTracer.Count()-pBefore, readTracer.Count()-rBefore)
		}

		// Non-PGroonga reads and empty-query SearchLexical MUST stay on readPool.
		assertOnReadPool(t, "SearchLexical(empty)", func() error {
			emptyHits, err := st.SearchLexical(ctx, "rr-site", catalog.LexicalSearchQuery{Query: "", Limit: 10})
			if err != nil {
				return err
			}
			if len(emptyHits) != 1 {
				t.Fatalf("expected 1 empty-query hit, got %d", len(emptyHits))
			}
			return nil
		})
		assertOnReadPool(t, "Browse", func() error {
			res, err := st.Browse(ctx, "rr-site", catalog.BrowseQuery{Limit: 10, FacetsRequested: []string{"language"}})
			if err != nil {
				return err
			}
			if res.Total != 1 || len(res.Items) != 1 {
				t.Fatalf("unexpected Browse result: %+v", res)
			}
			return nil
		})
		assertOnReadPool(t, "ListByIDs", func() error {
			items, err := st.ListByIDs(ctx, "rr-site", []string{"gal_star"}, catalog.ListFilter{ActiveOnly: true})
			if err != nil {
				return err
			}
			if len(items) != 1 {
				t.Fatalf("expected 1 item, got %d", len(items))
			}
			return nil
		})
		assertOnReadPool(t, "Get", func() error {
			_, err := st.Get(ctx, "rr-site", "contentkit", "gallery", "gal_star")
			return err
		})
		assertOnReadPool(t, "List", func() error {
			_, err := st.List(ctx, "rr-site", catalog.ListFilter{ActiveOnly: true, Limit: 10})
			return err
		})
		assertOnReadPool(t, "ListKinds", func() error {
			_, err := st.ListKinds(ctx, "rr-site", "contentkit")
			return err
		})
	})

	t.Run("runtime PGroonga error on readPool latches primary and retries once", func(t *testing.T) {
		st, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := st.loadSearchCapabilities(ctx); err != nil {
			t.Fatalf("loadSearchCapabilities: %v", err)
		}

		var readAttempts, primaryAttempts atomic.Int64
		st.searchLexicalOnPoolFn = func(ctx context.Context, pool *pgxpool.Pool, scope string, q catalog.LexicalSearchQuery, normQ string, caps searchCapabilities) ([]catalog.LexicalSearchHit, error) {
			if pool == readPool {
				readAttempts.Add(1)
				return nil, fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
					Severity: "ERROR",
					Code:     "XX000",
					Message:  "pgroonga: PGrnLookupWithSize: object isn't found: <Sources92859>",
				})
			}
			primaryAttempts.Add(1)
			return st.searchLexicalOnPool(ctx, pool, scope, q, normQ, caps)
		}

		// First call hits readPool, fails with PGroonga error, flips latch, retries once on primaryPool.
		pBefore := primaryTracer.Count()
		hits, err := st.SearchLexical(ctx, "rr-site", catalog.LexicalSearchQuery{Query: "Starlight", Limit: 10})
		if err != nil {
			t.Fatalf("SearchLexical fallback failed: %v", err)
		}
		if len(hits) != 1 || hits[0].Item.ID != "gal_star" {
			t.Fatalf("unexpected fallback hits: %+v", hits)
		}
		if !st.pgroongaForcePrimary.Load() {
			t.Fatalf("expected pgroongaForcePrimary latch to be true after PGroonga replica error")
		}
		if readAttempts.Load() != 1 || primaryAttempts.Load() != 1 {
			t.Fatalf("expected 1 read attempt and 1 primary retry, got read=%d primary=%d",
				readAttempts.Load(), primaryAttempts.Load())
		}
		if primaryTracer.Count()-pBefore <= 0 {
			t.Fatalf("expected primary pool to execute retry query")
		}

		// Subsequent call goes straight to primaryPool without touching readPool.
		rBefore := readTracer.Count()
		hits2, err := st.SearchLexical(ctx, "rr-site", catalog.LexicalSearchQuery{Query: "Starlight", Limit: 10})
		if err != nil {
			t.Fatalf("second SearchLexical failed: %v", err)
		}
		if len(hits2) != 1 || hits2[0].Item.ID != "gal_star" {
			t.Fatalf("unexpected second hits: %+v", hits2)
		}
		if readAttempts.Load() != 1 || primaryAttempts.Load() != 2 || readTracer.Count()-rBefore != 0 {
			t.Fatalf("expected latched call to bypass readPool: readAttempts=%d primaryAttempts=%d readDelta=%d",
				readAttempts.Load(), primaryAttempts.Load(), readTracer.Count()-rBefore)
		}

		// Browse and ListByIDs still use readPool after latch.
		assertOnReadPool(t, "Browse after latch", func() error {
			_, err := st.Browse(ctx, "rr-site", catalog.BrowseQuery{Limit: 10})
			return err
		})
		assertOnReadPool(t, "ListByIDs after latch", func() error {
			_, err := st.ListByIDs(ctx, "rr-site", []string{"gal_star"}, catalog.ListFilter{ActiveOnly: true})
			return err
		})
	})

	t.Run("non-fallback SQL error on readPool does not latch or retry on primary", func(t *testing.T) {
		st, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := st.loadSearchCapabilities(ctx); err != nil {
			t.Fatalf("loadSearchCapabilities: %v", err)
		}

		var readAttempts, primaryAttempts atomic.Int64
		sqlErr := fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
			Severity: "ERROR",
			Code:     "42P01",
			Message:  `relation "missing_table" does not exist`,
		})
		st.searchLexicalOnPoolFn = func(ctx context.Context, pool *pgxpool.Pool, scope string, q catalog.LexicalSearchQuery, normQ string, caps searchCapabilities) ([]catalog.LexicalSearchHit, error) {
			if pool == readPool {
				readAttempts.Add(1)
				return nil, sqlErr
			}
			primaryAttempts.Add(1)
			return st.searchLexicalOnPool(ctx, pool, scope, q, normQ, caps)
		}

		_, err = st.SearchLexical(ctx, "rr-site", catalog.LexicalSearchQuery{Query: "Starlight", Limit: 10})
		if err == nil {
			t.Fatalf("expected non-fallback SQL error to propagate")
		}
		if st.pgroongaForcePrimary.Load() {
			t.Fatalf("non-PGroonga error must not flip pgroongaForcePrimary")
		}
		if st.replicaInCooldown() {
			t.Fatalf("non-fallback SQL error must not trip replica cooldown")
		}
		if readAttempts.Load() != 1 || primaryAttempts.Load() != 0 {
			t.Fatalf("expected 1 read attempt and 0 primary attempts, got read=%d primary=%d",
				readAttempts.Load(), primaryAttempts.Load())
		}
	})

	t.Run("transient replica error on readPool retries on primary and trips cooldown without latching PGroonga", func(t *testing.T) {
		st, err := New(primaryPool, Config{Schema: schema, ReadPool: readPool})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, err := st.loadSearchCapabilities(ctx); err != nil {
			t.Fatalf("loadSearchCapabilities: %v", err)
		}

		var readAttempts, primaryAttempts atomic.Int64
		timeoutErr := fmt.Errorf("catalog: lexical search: %w", &pgconn.PgError{
			Severity: "ERROR",
			Code:     "57014",
			Message:  "canceling statement due to statement timeout",
		})
		st.searchLexicalOnPoolFn = func(ctx context.Context, pool *pgxpool.Pool, scope string, q catalog.LexicalSearchQuery, normQ string, caps searchCapabilities) ([]catalog.LexicalSearchHit, error) {
			if pool == readPool {
				readAttempts.Add(1)
				return nil, timeoutErr
			}
			primaryAttempts.Add(1)
			return st.searchLexicalOnPool(ctx, pool, scope, q, normQ, caps)
		}

		hits, err := st.SearchLexical(ctx, "rr-site", catalog.LexicalSearchQuery{Query: "Starlight", Limit: 10})
		if err != nil {
			t.Fatalf("expected transient replica timeout to retry on primary, got err: %v", err)
		}
		if len(hits) != 1 || hits[0].Item.ID != "gal_star" {
			t.Fatalf("unexpected retry hits: %+v", hits)
		}
		if st.pgroongaForcePrimary.Load() {
			t.Fatalf("transient replica error must not permanently flip pgroongaForcePrimary")
		}
		if !st.replicaInCooldown() {
			t.Fatalf("transient replica error must trip replica cooldown")
		}
		if readAttempts.Load() != 1 || primaryAttempts.Load() != 1 {
			t.Fatalf("expected 1 read attempt and 1 primary retry, got read=%d primary=%d",
				readAttempts.Load(), primaryAttempts.Load())
		}
	})
}

func TestPerRouteCandidateLimit(t *testing.T) {
	tests := []struct {
		limit int
		want  int
	}{
		{0, 100},
		{8, 100},
		{50, 100},
		{100, 200},
		{150, 300},
		{200, 400},
		{500, 400},
	}
	for _, tc := range tests {
		if got := perRouteCandidateLimit(tc.limit); got != tc.want {
			t.Fatalf("perRouteCandidateLimit(%d) = %d, want %d", tc.limit, got, tc.want)
		}
	}
}

func TestStoreMigration0007ExtendedStatistics(t *testing.T) {
	ctx := t.Context()
	st, pool, schema := testStore(t)

	if st.rawSchema != schema {
		t.Fatalf("store rawSchema = %q, want %q", st.rawSchema, schema)
	}

	var kinds []string
	err := pool.QueryRow(ctx, `
		SELECT se.stxkind::text[]
		FROM pg_statistic_ext se
		JOIN pg_namespace n ON n.oid = se.stxnamespace
		WHERE n.nspname = $1
		  AND se.stxname = 'catalog_items_scope_system_kind_active_stats'
	`, st.rawSchema).Scan(&kinds)
	if err != nil {
		t.Fatalf("expected catalog_items_scope_system_kind_active_stats in pg_statistic_ext for schema %q: %v", st.rawSchema, err)
	}
	for _, wantKind := range []string{"d", "f", "m"} {
		if !slices.Contains(kinds, wantKind) {
			t.Fatalf("extended stats stxkind = %v, missing %q", kinds, wantKind)
		}
	}
}

func TestStoreGatherCandidatesUnionAll(t *testing.T) {
	ctx := t.Context()
	st, _, _ := testStore(t)

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	p1 := now.Add(-1 * time.Hour)
	p2 := now.Add(-2 * time.Hour)
	p3 := now.Add(-3 * time.Hour)
	p4 := now.Add(-4 * time.Hour)

	if err := st.Upsert(ctx, "gather-site",
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_creator", Title: "By Nova", Creators: []string{"nova"}, Facets: map[string][]string{"rating": {"all_ages"}}, PublishedAt: &p3, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_tag", Title: "SciFi Tale", Tags: []string{"sci-fi"}, Facets: map[string][]string{"rating": {"all_ages"}}, PublishedAt: &p2, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_co", Title: "CoEngaged", Facets: map[string][]string{"rating": {"all_ages"}, "parody": {"touhou"}}, PublishedAt: &p4, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_newest", Title: "Newest", Facets: map[string][]string{"rating": {"all_ages"}}, PublishedAt: &p1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_mature", Title: "Filtered Out", Creators: []string{"nova"}, Tags: []string{"sci-fi"}, Facets: map[string][]string{"rating": {"mature"}}, PublishedAt: &p1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_excluded", Title: "Excluded", Creators: []string{"nova"}, Facets: map[string][]string{"rating": {"all_ages"}}, PublishedAt: &p1, Active: true},
	); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	items, err := st.GatherCandidates(ctx, "gather-site", catalog.CandidateQuery{
		System:     "contentkit",
		ExcludeIDs: []string{"g_excluded"},
		Filter:     &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
		Branches: []catalog.CandidateBranch{
			{IDs: []string{"g_co", "g_creator", "g_mature"}},
			{Creators: []string{"nova"}, Limit: 10},
			{ExtraFilter: &catalog.Filter{TagIn: []string{"sci-fi"}}, Limit: 10},
			{Limit: 1}, // newest branch -> g_newest
		},
	})
	if err != nil {
		t.Fatalf("GatherCandidates: %v", err)
	}

	gotIDs := make([]string, len(items))
	for i, it := range items {
		gotIDs[i] = it.ID
	}
	slices.Sort(gotIDs)
	want := []string{"g_co", "g_creator", "g_newest", "g_tag"}
	if !slices.Equal(gotIDs, want) {
		t.Fatalf("GatherCandidates IDs = %v, want %v", gotIDs, want)
	}
}

func TestStoreSearchLexicalPageSQLSortFacetsAndOffset(t *testing.T) {
	ctx := t.Context()
	st, _, _ := testStore(t)

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	t1 := now.Add(-4 * time.Hour)
	t2 := now.Add(-3 * time.Hour)
	t3 := now.Add(-2 * time.Hour)
	t4 := now.Add(-1 * time.Hour)

	if err := st.Upsert(ctx, "page-site",
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_1", Title: "Dragon Alpha", Language: "en", NumericFacets: map[string]float64{"pages": 10}, PublishedAt: &t1, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_2", Title: "Dragon Delta", Language: "ja", NumericFacets: map[string]float64{"pages": 40}, PublishedAt: &t2, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_3", Title: "Dragon Beta", Language: "en", NumericFacets: map[string]float64{"pages": 25}, PublishedAt: &t3, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_4", Title: "Dragon Gamma", Language: "ja", NumericFacets: map[string]float64{"pages": 60}, PublishedAt: &t4, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "g_other", Title: "Cooking Guide", Language: "en", NumericFacets: map[string]float64{"pages": 100}, PublishedAt: &t4, Active: true},
	); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	// SQL-pushed newest sort with offset + facets + exact Total.
	res, err := st.SearchLexicalPage(ctx, "page-site", catalog.LexicalSearchQuery{
		System:          "contentkit",
		Type:            "gallery",
		Query:           "Dragon",
		Sort:            "newest",
		Limit:           2,
		Offset:          1,
		FacetsRequested: []string{"language"},
	})
	if err != nil {
		t.Fatalf("SearchLexicalPage newest: %v", err)
	}
	if res.Total != 4 {
		t.Fatalf("Total = %d, want 4", res.Total)
	}
	if len(res.Hits) != 2 || res.Hits[0].Item.ID != "g_3" || res.Hits[1].Item.ID != "g_2" {
		t.Fatalf("newest page offset=1 hits = %+v, want [g_3 g_2]", res.Hits)
	}
	if len(res.FacetCounts["language"]) != 2 {
		t.Fatalf("expected 2 language facet counts, got %+v", res.FacetCounts["language"])
	}

	// SQL-pushed numeric sort + ExcludeIDs.
	numRes, err := st.SearchLexicalPage(ctx, "page-site", catalog.LexicalSearchQuery{
		System:     "contentkit",
		Type:       "gallery",
		Query:      "Dragon",
		Sort:       "numeric:pages:desc",
		ExcludeIDs: []string{"g_4"},
		Limit:      2,
	})
	if err != nil {
		t.Fatalf("SearchLexicalPage numeric: %v", err)
	}
	if numRes.Total != 3 || len(numRes.Hits) != 2 || numRes.Hits[0].Item.ID != "g_2" || numRes.Hits[1].Item.ID != "g_3" {
		t.Fatalf("numeric sort unexpected: %+v", numRes)
	}

	// Seeded random is deterministic across repeated calls.
	r1, err := st.SearchLexicalPage(ctx, "page-site", catalog.LexicalSearchQuery{
		System:     "contentkit",
		Query:      "Dragon",
		Sort:       "random",
		RandomSeed: "seed-123",
		Limit:      4,
	})
	if err != nil {
		t.Fatalf("SearchLexicalPage random 1: %v", err)
	}
	r2, err := st.SearchLexicalPage(ctx, "page-site", catalog.LexicalSearchQuery{
		System:     "contentkit",
		Query:      "Dragon",
		Sort:       "random",
		RandomSeed: "seed-123",
		Limit:      4,
	})
	if err != nil {
		t.Fatalf("SearchLexicalPage random 2: %v", err)
	}
	if r1.Total != 4 || len(r1.Hits) != 4 || len(r2.Hits) != 4 {
		t.Fatalf("random counts mismatch: %d vs %d", len(r1.Hits), len(r2.Hits))
	}
	for i := range r1.Hits {
		if r1.Hits[i].Item.ID != r2.Hits[i].Item.ID {
			t.Fatalf("seeded random not deterministic at %d: %s vs %s", i, r1.Hits[i].Item.ID, r2.Hits[i].Item.ID)
		}
	}
}

func TestStoreListCatalogIDsKeysetAndFilters(t *testing.T) {
	ctx := t.Context()
	st, _, _ := testStore(t)

	if err := st.Upsert(ctx, "ids-site",
		catalog.Item{System: "contentkit", Type: "gallery", ID: "id_03", Title: "Three", Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "id_01", Title: "One", Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: "id_02", Title: "Two", Active: false},
		catalog.Item{System: "contentkit", Type: "video", ID: "id_04", Title: "Four", Active: true},
		catalog.Item{System: "other", Type: "gallery", ID: "id_05", Title: "Five", Active: true},
	); err != nil {
		t.Fatalf("Upsert ids-site: %v", err)
	}
	if err := st.Upsert(ctx, "other-site",
		catalog.Item{System: "contentkit", Type: "gallery", ID: "id_00", Title: "Other Scope", Active: true},
	); err != nil {
		t.Fatalf("Upsert other-site: %v", err)
	}

	// Page through active gallery items in contentkit with Limit=1.
	p1, err := st.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{
		Scope:    "ids-site",
		System:   "contentkit",
		ItemType: "gallery",
		Limit:    1,
	})
	if err != nil {
		t.Fatalf("ListCatalogIDs page 1: %v", err)
	}
	if !slices.Equal(p1.IDs, []string{"id_01"}) || !p1.HasMore || p1.NextAfterID != "id_01" {
		t.Fatalf("page 1 = %+v", p1)
	}
	p2, err := st.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{
		Scope:    "ids-site",
		System:   "contentkit",
		ItemType: "gallery",
		AfterID:  p1.NextAfterID,
		Limit:    1,
	})
	if err != nil {
		t.Fatalf("ListCatalogIDs page 2: %v", err)
	}
	if !slices.Equal(p2.IDs, []string{"id_03"}) || p2.HasMore || p2.NextAfterID != "" {
		t.Fatalf("page 2 = %+v", p2)
	}

	// IncludeUnpublished returns inactive id_02 as well.
	allGal, err := st.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{
		Scope:              "ids-site",
		System:             "contentkit",
		ItemType:           "gallery",
		IncludeUnpublished: true,
	})
	if err != nil {
		t.Fatalf("ListCatalogIDs include unpublished: %v", err)
	}
	if !slices.Equal(allGal.IDs, []string{"id_01", "id_02", "id_03"}) || allGal.HasMore {
		t.Fatalf("include unpublished = %+v", allGal)
	}

	// Cross-system/type query deduplicates cleanly via DISTINCT and excludes other-site.
	scopeAll, err := st.ListCatalogIDs(ctx, catalog.ListCatalogIDsQuery{Scope: "ids-site"})
	if err != nil {
		t.Fatalf("ListCatalogIDs scope all: %v", err)
	}
	if !slices.Equal(scopeAll.IDs, []string{"id_01", "id_03", "id_04", "id_05"}) {
		t.Fatalf("scope all = %+v", scopeAll)
	}
}
