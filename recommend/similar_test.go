package recommend

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
)

type recordingSimilarCatalogStore struct {
	items       []catalog.Item
	listFilters []catalog.ListFilter
	deadlines   []time.Time
}

func (s *recordingSimilarCatalogStore) Upsert(context.Context, string, ...catalog.Item) error {
	return nil
}
func (s *recordingSimilarCatalogStore) Delete(context.Context, string, ...catalog.DeleteRef) error {
	return nil
}
func (s *recordingSimilarCatalogStore) Get(_ context.Context, _, system, itemType, id string) (catalog.Item, error) {
	for _, it := range s.items {
		if it.System == system && it.Type == itemType && it.ID == id {
			return it, nil
		}
	}
	return catalog.Item{}, catalog.ErrNotFound
}
func (s *recordingSimilarCatalogStore) List(ctx context.Context, _ string, filter catalog.ListFilter) (catalog.ItemPage, error) {
	if _, err := catalog.ValidateListFilter(filter); err != nil {
		return catalog.ItemPage{}, err
	}
	s.listFilters = append(s.listFilters, filter)
	if dl, ok := ctx.Deadline(); ok {
		s.deadlines = append(s.deadlines, dl)
	}
	return catalog.ItemPage{Items: s.items}, nil
}
func (s *recordingSimilarCatalogStore) ListByIDs(context.Context, string, []string, catalog.ListFilter) ([]catalog.Item, error) {
	return s.items, nil
}
func (s *recordingSimilarCatalogStore) ListKinds(context.Context, string, string) ([]string, error) {
	return []string{"gallery"}, nil
}
func (s *recordingSimilarCatalogStore) Browse(context.Context, string, catalog.BrowseQuery) (catalog.BrowseResult, error) {
	return catalog.BrowseResult{Items: s.items, Total: len(s.items)}, nil
}
func (s *recordingSimilarCatalogStore) CountAndFacets(context.Context, string, catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	return len(s.items), nil, nil
}

func filterContainsFacetInKey(f *catalog.Filter, key string) bool {
	if f == nil {
		return false
	}
	if f.FacetIn != nil && f.FacetIn.Key == key {
		return true
	}
	if f.Not != nil && filterContainsFacetInKey(f.Not, key) {
		return true
	}
	for _, c := range f.And {
		if filterContainsFacetInKey(c, key) {
			return true
		}
	}
	for _, c := range f.Or {
		if filterContainsFacetInKey(c, key) {
			return true
		}
	}
	return false
}

func TestGatherSimilarCandidatesExcludesConstantAndForcedFacetKeys(t *testing.T) {
	t.Run("system-only facets never emit a facet-overlap List query", func(t *testing.T) {
		store := &recordingSimilarCatalogStore{}
		seed := catalog.Item{
			System: "doujins",
			Type:   "gallery",
			ID:     "seed_1",
			Title:  "Seed",
			Facets: map[string][]string{"system": {"doujins"}},
			Active: true,
		}
		if _, err := gatherSimilarCandidates(context.Background(), store, "site-a", seed, SimilarQuery{ID: "seed_1"}); err != nil {
			t.Fatalf("gatherSimilarCandidates: %v", err)
		}
		if len(store.listFilters) != 0 {
			t.Fatalf("expected 0 List calls when only constant facet 'system' is present, got %d: %+v", len(store.listFilters), store.listFilters)
		}
	})

	t.Run("excludes system and FacetEq keys from q.Filter while keeping selective facets", func(t *testing.T) {
		store := &recordingSimilarCatalogStore{}
		seed := catalog.Item{
			System: "doujins",
			Type:   "gallery",
			ID:     "seed_2",
			Title:  "Seed 2",
			Facets: map[string][]string{
				"system": {"doujins"},
				"site":   {"doujins"},
				"parody": {"touhou"},
			},
			Active: true,
		}
		forced := &catalog.Filter{
			And: []*catalog.Filter{
				{FacetEq: &catalog.FacetEq{Key: "site", Value: "doujins"}},
				{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
			},
		}
		start := time.Now()
		if _, err := gatherSimilarCandidates(context.Background(), store, "site-a", seed, SimilarQuery{
			ID:     "seed_2",
			Filter: forced,
		}); err != nil {
			t.Fatalf("gatherSimilarCandidates: %v", err)
		}
		if len(store.listFilters) != 1 {
			t.Fatalf("expected exactly 1 facet-overlap List call, got %d", len(store.listFilters))
		}
		gotFilter := store.listFilters[0].Filter
		if filterContainsFacetInKey(gotFilter, "system") {
			t.Fatalf("expected 'system' excluded from facet overlap filter: %+v", gotFilter)
		}
		if filterContainsFacetInKey(gotFilter, "site") {
			t.Fatalf("expected forced FacetEq key 'site' excluded from facet overlap filter: %+v", gotFilter)
		}
		if !filterContainsFacetInKey(gotFilter, "parody") {
			t.Fatalf("expected selective facet 'parody' retained in facet overlap filter: %+v", gotFilter)
		}
		if len(store.deadlines) != 1 {
			t.Fatalf("expected bounded deadline on List context")
		}
		if rem := store.deadlines[0].Sub(start); rem <= 0 || rem > similarCandidateFetchTimeout+500*time.Millisecond {
			t.Fatalf("unexpected candidate fetch timeout %v (want <= %v)", rem, similarCandidateFetchTimeout)
		}
	})

	t.Run("depth-5 composed forced+user filter does not drop candidate branches", func(t *testing.T) {
		store := &recordingSimilarCatalogStore{}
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
			ID:     "seed_3",
			Title:  "Seed 3",
			Tags:   []string{"sci-fi"},
			Facets: map[string][]string{"site": {"doujins"}, "parody": {"touhou"}, "circle": {"nova"}},
			Active: true,
		}
		if _, err := gatherSimilarCandidates(context.Background(), store, "site-a", seed, SimilarQuery{
			ID:     "seed_3",
			Filter: composed,
		}); err != nil {
			t.Fatalf("gatherSimilarCandidates: %v", err)
		}
		if len(store.listFilters) != 2 {
			t.Fatalf("expected both tag and facet candidate branches to execute with depth-5 composed filter, got %d", len(store.listFilters))
		}
	})
}

func TestClampBrowseExcludeIDs(t *testing.T) {
	explicit := []string{"exp_1", "exp_2"}
	warm := []string{"warm_1", "exp_1", "warm_2"}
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
