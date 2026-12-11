package clickhouse

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/recommend"
)

type recordingCHSimilarCatalogStore struct {
	items       []catalog.Item
	listFilters []catalog.ListFilter
	deadlines   []time.Time
}

func (s *recordingCHSimilarCatalogStore) Upsert(context.Context, string, ...catalog.Item) error {
	return nil
}
func (s *recordingCHSimilarCatalogStore) Delete(context.Context, string, ...catalog.DeleteRef) error {
	return nil
}
func (s *recordingCHSimilarCatalogStore) Get(_ context.Context, _, system, itemType, id string) (catalog.Item, error) {
	for _, it := range s.items {
		if it.System == system && it.Type == itemType && it.ID == id {
			return it, nil
		}
	}
	return catalog.Item{}, catalog.ErrNotFound
}
func (s *recordingCHSimilarCatalogStore) List(ctx context.Context, _ string, filter catalog.ListFilter) (catalog.ItemPage, error) {
	if _, err := catalog.ValidateListFilter(filter); err != nil {
		return catalog.ItemPage{}, err
	}
	s.listFilters = append(s.listFilters, filter)
	if dl, ok := ctx.Deadline(); ok {
		s.deadlines = append(s.deadlines, dl)
	}
	return catalog.ItemPage{Items: s.items}, nil
}
func (s *recordingCHSimilarCatalogStore) ListByIDs(context.Context, string, []string, catalog.ListFilter) ([]catalog.Item, error) {
	return s.items, nil
}
func (s *recordingCHSimilarCatalogStore) ListKinds(context.Context, string, string) ([]string, error) {
	return []string{"gallery"}, nil
}

func chFilterContainsFacetInKey(f *catalog.Filter, key string) bool {
	if f == nil {
		return false
	}
	if f.FacetIn != nil && f.FacetIn.Key == key {
		return true
	}
	if f.Not != nil && chFilterContainsFacetInKey(f.Not, key) {
		return true
	}
	for _, c := range f.And {
		if chFilterContainsFacetInKey(c, key) {
			return true
		}
	}
	for _, c := range f.Or {
		if chFilterContainsFacetInKey(c, key) {
			return true
		}
	}
	return false
}

func TestClickHouseGatherSimilarCandidatesExcludesConstantFacetsAndHonorsDepth(t *testing.T) {
	t.Run("system-only facet produces zero facet-overlap List calls", func(t *testing.T) {
		store := &recordingCHSimilarCatalogStore{}
		rec := &Recommender{catalog: store}
		seed := catalog.Item{
			System: "doujins",
			Type:   "gallery",
			ID:     "seed_1",
			Title:  "Seed",
			Facets: map[string][]string{"system": {"doujins"}},
			Active: true,
		}
		if _, err := rec.gatherSimilarCandidates(context.Background(), "site-a", seed, recommend.SimilarQuery{ID: "seed_1"}, nil); err != nil {
			t.Fatalf("gatherSimilarCandidates: %v", err)
		}
		if len(store.listFilters) != 0 {
			t.Fatalf("expected 0 List calls when only constant facet 'system' is present, got %d", len(store.listFilters))
		}
	})

	t.Run("excludes system and FacetEq forced keys, enforces timeout, and composes depth-5 filters", func(t *testing.T) {
		store := &recordingCHSimilarCatalogStore{}
		rec := &Recommender{catalog: store}
		depth4User := &catalog.Filter{
			Or: []*catalog.Filter{
				{And: []*catalog.Filter{
					{Not: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "mature"}}},
				}},
			},
		}
		forced := &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "site", Value: "doujins"}}
		composed, err := catalog.ComposeForcedFilters(forced, depth4User)
		if err != nil {
			t.Fatalf("ComposeForcedFilters: %v", err)
		}
		seed := catalog.Item{
			System: "doujins",
			Type:   "gallery",
			ID:     "seed_2",
			Title:  "Seed 2",
			Tags:   []string{"sci-fi"},
			Facets: map[string][]string{
				"system": {"doujins"},
				"site":   {"doujins"},
				"parody": {"touhou"},
			},
			Active: true,
		}
		start := time.Now()
		if _, err := rec.gatherSimilarCandidates(context.Background(), "site-a", seed, recommend.SimilarQuery{
			ID:     "seed_2",
			Filter: composed,
		}, nil); err != nil {
			t.Fatalf("gatherSimilarCandidates: %v", err)
		}
		if len(store.listFilters) != 2 {
			t.Fatalf("expected 2 List calls (tags + selective facets), got %d", len(store.listFilters))
		}
		facetFilter := store.listFilters[1].Filter
		if chFilterContainsFacetInKey(facetFilter, "system") || chFilterContainsFacetInKey(facetFilter, "site") {
			t.Fatalf("expected system and site excluded from facet overlap filter: %+v", facetFilter)
		}
		if !chFilterContainsFacetInKey(facetFilter, "parody") {
			t.Fatalf("expected selective facet 'parody' retained in facet overlap filter: %+v", facetFilter)
		}
		if len(store.deadlines) != 2 {
			t.Fatalf("expected bounded deadlines on List calls, got %d", len(store.deadlines))
		}
		if rem := store.deadlines[0].Sub(start); rem <= 0 || rem > similarCandidateFetchTimeout+500*time.Millisecond {
			t.Fatalf("unexpected candidate fetch timeout %v", rem)
		}
	})
}

func TestClickHouseClampBrowseExcludeIDs(t *testing.T) {
	explicit := []string{"exp_1", "exp_2"}
	warm := []string{"warm_1", "exp_2", "warm_2"}
	huge := make([]string, catalog.MaxBrowseExcludeIDs+500)
	for i := range huge {
		huge[i] = fmt.Sprintf("seen_%06d", i)
	}

	got := clampBrowseExcludeIDs(explicit, warm, huge)
	if len(got) != catalog.MaxBrowseExcludeIDs {
		t.Fatalf("len(got) = %d, want %d", len(got), catalog.MaxBrowseExcludeIDs)
	}
	wantPrefix := []string{"exp_1", "exp_2", "warm_1", "warm_2", "seen_000000"}
	if !slices.Equal(got[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("prefix = %v, want %v", got[:len(wantPrefix)], wantPrefix)
	}
}
