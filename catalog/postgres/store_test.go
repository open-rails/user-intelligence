package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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
			System:      "contentkit",
			Type:        "gallery",
			ID:          "gal_3",
			Title:       "Archived Draft",
			Tags:        []string{"Sci-Fi"},
			Creators:    []string{"Rin"},
			Language:    "en",
			Active:      false,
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
			System:           "contentkit",
			Type:             "gallery",
			ID:               "free_global",
			Title:            "Free Global",
			Language:         "en",
			Creators:         []string{"rin"},
			PublishedAt:      &t1,
			Active:           true,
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
			System:           "contentkit",
			Type:             "gallery",
			ID:               "vip_only",
			Title:            "VIP Only",
			Language:         "en",
			Creators:         []string{"nova"},
			AccessTiers:      []string{"vip"},
			PublishedAt:      &t1,
			Active:           true,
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
