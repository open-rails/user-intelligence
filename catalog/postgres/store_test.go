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
			Kind:        "gallery",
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
			Kind:        "gallery",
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
			Kind:        "gallery",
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
	items, err := st.List(ctx, "site-a", catalog.ListFilter{
		System:     "contentkit",
		Kind:       "gallery",
		Tags:       []string{"sci-fi"},
		ActiveOnly: true,
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(items) != 2 || items[0].ID != "gal_2" || items[1].ID != "gal_1" {
		t.Fatalf("unexpected active list order: %+v", items)
	}

	// Filter by creator + language.
	byCreator, err := st.List(ctx, "site-a", catalog.ListFilter{
		Creators:   []string{"Studio Nova"},
		Language:   "en",
		ActiveOnly: true,
	})
	if err != nil || len(byCreator) != 1 || byCreator[0].ID != "gal_1" {
		t.Fatalf("List by creator: %+v, err=%v", byCreator, err)
	}

	// Upsert updates existing row in place.
	if err := st.Upsert(ctx, "site-a", catalog.Item{
		System: "contentkit",
		Kind:   "gallery",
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
	if err := st.Delete(ctx, "site-a", catalog.DeleteRef{System: "contentkit", Kind: "gallery", ID: "gal_1"}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := st.Get(ctx, "site-a", "contentkit", "gallery", "gal_1"); !errors.Is(err, catalog.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}
