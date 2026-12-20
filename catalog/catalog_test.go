package catalog

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestValidateItem(t *testing.T) {
	pub := time.Date(2026, 6, 1, 12, 0, 0, 123456789, time.FixedZone("UTC+2", 2*3600))
	in := Item{
		Scope:            "  site-main ",
		System:           "contentkit",
		Type:             "gallery",
		ID:               "gal_001",
		Title:            "  Starlight Anthology  ",
		Description:      "  Collection of sci-fi shorts  ",
		Tags:             []string{" Sci-Fi ", "anime", "SCI-FI", ""},
		Creators:         []string{"Studio Nova", " studio nova ", "Rin"},
		Language:         " EN ",
		AccessTiers:      []string{" Supporter ", "vip", "VIP"},
		BlockedCountries: []string{" jp ", "de", "JP"},
		PublishedAt:      &pub,
		Active:           true,
		Metadata:         map[string]any{"pages": 42},
	}

	got, err := ValidateItem(in)
	if err != nil {
		t.Fatalf("ValidateItem: %v", err)
	}
	if got.Scope != "site-main" || got.Title != "Starlight Anthology" || got.Description != "Collection of sci-fi shorts" {
		t.Fatalf("unexpected strings: %+v", got)
	}
	if !slices.Equal(got.Tags, []string{"sci-fi", "anime"}) {
		t.Fatalf("Tags = %v, want [sci-fi anime]", got.Tags)
	}
	if !slices.Equal(got.Creators, []string{"studio nova", "rin"}) {
		t.Fatalf("Creators = %v, want [studio nova rin]", got.Creators)
	}
	if got.Language != "en" {
		t.Fatalf("Language = %q, want en", got.Language)
	}
	if !slices.Equal(got.AccessTiers, []string{"supporter", "vip"}) {
		t.Fatalf("AccessTiers = %v, want [supporter vip]", got.AccessTiers)
	}
	if !slices.Equal(got.BlockedCountries, []string{"JP", "DE"}) {
		t.Fatalf("BlockedCountries = %v, want [JP DE]", got.BlockedCountries)
	}
	if got.PublishedAt == nil || got.PublishedAt.Location() != time.UTC {
		t.Fatalf("PublishedAt not normalized to UTC: %v", got.PublishedAt)
	}

	// Mutating input metadata does not affect returned deep copy.
	in.Metadata["pages"] = 99
	if got.Metadata["pages"] != 42 {
		t.Fatalf("metadata was not cloned: %+v", got.Metadata)
	}

	// Omitted System and Type default to "catalog" / "item" for simple SaaS callers.
	simple, err := ValidateItem(Item{ID: "sku_1", Title: "Widget", Tags: []string{"featured"}})
	if err != nil {
		t.Fatalf("ValidateItem simple: %v", err)
	}
	if simple.System != DefaultSystem || simple.Type != DefaultType {
		t.Fatalf("expected defaults (%q, %q), got (%q, %q)", DefaultSystem, DefaultType, simple.System, simple.Type)
	}
}

func TestValidateItemErrors(t *testing.T) {
	zero := time.Time{}
	cases := []struct {
		name string
		item Item
	}{
		{name: "bad system", item: Item{System: "BadSystem", Type: "gallery", ID: "1", Title: "T"}},
		{name: "bad type", item: Item{System: "contentkit", Type: "123", ID: "1", Title: "T"}},
		{name: "empty id", item: Item{System: "contentkit", Type: "gallery", ID: "  ", Title: "T"}},
		{name: "empty title", item: Item{System: "contentkit", Type: "gallery", ID: "1", Title: "  "}},
		{name: "nul in title", item: Item{System: "contentkit", Type: "gallery", ID: "1", Title: "bad\x00title"}},
		{name: "zero published_at", item: Item{System: "contentkit", Type: "gallery", ID: "1", Title: "T", PublishedAt: &zero}},
		{name: "bad language too long", item: Item{System: "contentkit", Type: "gallery", ID: "1", Title: "T", Language: strings.Repeat("a", MaxLanguageBytes+1)}},
		{name: "bad blocked country", item: Item{System: "contentkit", Type: "gallery", ID: "1", Title: "T", BlockedCountries: []string{"USA"}}},
		{name: "too many access tiers", item: Item{System: "contentkit", Type: "gallery", ID: "1", Title: "T", AccessTiers: make([]string, MaxAccessTiers+1)}},
		{name: "oversized metadata", item: Item{System: "contentkit", Type: "gallery", ID: "1", Title: "T", Metadata: map[string]any{"blob": strings.Repeat("x", MaxMetadataBytes+10)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ValidateItem(tc.item)
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
		})
	}
}

func TestValidateDeleteRefAndListFilter(t *testing.T) {
	ref, err := ValidateDeleteRef(DeleteRef{System: "contentkit", Type: "gallery", ID: " gal_1 "})
	if err != nil || ref.ID != "gal_1" {
		t.Fatalf("ValidateDeleteRef: %+v, err=%v", ref, err)
	}
	defRef, err := ValidateDeleteRef(DeleteRef{ID: "sku_1"})
	if err != nil || defRef.System != DefaultSystem || defRef.Type != DefaultType || defRef.ID != "sku_1" {
		t.Fatalf("ValidateDeleteRef defaults: %+v, err=%v", defRef, err)
	}
	if _, err := ValidateDeleteRef(DeleteRef{System: "bad!", Type: "gallery", ID: "1"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad system, got %v", err)
	}

	f, err := ValidateListFilter(ListFilter{
		Tags:               []string{" Action ", "action"},
		Language:           " JA ",
		AllowedAccessTiers: []string{" VIP ", "vip"},
		Country:            " us ",
	})
	if err != nil {
		t.Fatalf("ValidateListFilter: %v", err)
	}
	if f.Limit != DefaultListLimit || f.Language != "ja" || !slices.Equal(f.Tags, []string{"action"}) ||
		!slices.Equal(f.AllowedAccessTiers, []string{"vip"}) || f.Country != "US" {
		t.Fatalf("unexpected normalized filter: %+v", f)
	}
	if _, err := ValidateListFilter(ListFilter{Country: "USA"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad country, got %v", err)
	}
	if ListFilterFingerprint(ListFilter{Country: "US"}) == ListFilterFingerprint(ListFilter{Country: "JP"}) {
		t.Fatalf("expected different filter fingerprints for different countries")
	}
	if ListFilterFingerprint(ListFilter{AllowedAccessTiers: []string{"vip"}}) == ListFilterFingerprint(ListFilter{}) {
		t.Fatalf("expected different filter fingerprints for access tiers")
	}
	if _, err := ValidateListFilter(ListFilter{Limit: MaxListLimit + 1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for excessive limit, got %v", err)
	}
	if _, err := ValidateListFilter(ListFilter{Cursor: strings.Repeat("a", 1025)}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for oversized cursor, got %v", err)
	}
}

func TestValidateItemAliasesFacetsAndCard(t *testing.T) {
	in := Item{
		System:        "contentkit",
		Type:          "gallery",
		ID:            "gal_100",
		Title:         "Attack on Titan",
		Aliases:       []string{" 進撃の巨人 ", "Shingeki no Kyojin", "進撃の巨人", "  "},
		Facets:        map[string][]string{"rating": {" All_Ages ", "all_ages"}, "series": {"AOT"}, "empty_key": {"  "}},
		NumericFacets: map[string]float64{"pages": 42, "rating_score": 4.8},
		Card: map[string]any{
			"title": "Attack on Titan",
			"cover": []map[string]any{{"url": "https://cdn.example/cover.webp", "w": 400}},
		},
		Active: true,
	}
	got, err := ValidateItem(in)
	if err != nil {
		t.Fatalf("ValidateItem: %v", err)
	}
	if !slices.Equal(got.Aliases, []string{"進撃の巨人", "Shingeki no Kyojin"}) {
		t.Fatalf("Aliases = %v", got.Aliases)
	}
	if !slices.Equal(got.Facets["rating"], []string{"all_ages"}) || !slices.Equal(got.Facets["series"], []string{"aot"}) {
		t.Fatalf("Facets = %+v", got.Facets)
	}
	if _, exists := got.Facets["empty_key"]; exists {
		t.Fatalf("expected empty facet key omitted: %+v", got.Facets)
	}
	if got.NumericFacets["pages"] != 42 || got.NumericFacets["rating_score"] != 4.8 {
		t.Fatalf("NumericFacets = %+v", got.NumericFacets)
	}
	// Mutating input Card must not mutate returned deep copy.
	in.Card["title"] = "mutated"
	if got.Card["title"] != "Attack on Titan" {
		t.Fatalf("Card was not cloned: %+v", got.Card)
	}

	// Nesting depth 6 succeeds, depth 7 fails.
	nest := func(depth int) map[string]any {
		cur := map[string]any{"leaf": "ok"}
		for i := 1; i < depth; i++ {
			cur = map[string]any{"n": cur}
		}
		return cur
	}
	if _, err := ValidateCard(nest(MaxCardDepth)); err != nil {
		t.Fatalf("ValidateCard depth %d: %v", MaxCardDepth, err)
	}
	if _, err := ValidateCard(nest(MaxCardDepth + 1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for card depth %d, got %v", MaxCardDepth+1, err)
	}

	errCases := []struct {
		name string
		item Item
	}{
		{name: "too many aliases", item: Item{ID: "1", Title: "T", Aliases: make([]string, MaxAliases+1)}},
		{name: "alias nul", item: Item{ID: "1", Title: "T", Aliases: []string{"a\x00b"}}},
		{name: "bad facet key", item: Item{ID: "1", Title: "T", Facets: map[string][]string{"BadKey": {"a"}}}},
		{name: "bad numeric key", item: Item{ID: "1", Title: "T", NumericFacets: map[string]float64{"1bad": 1}}},
		{name: "numeric NaN", item: Item{ID: "1", Title: "T", NumericFacets: map[string]float64{"pages": math.NaN()}}},
		{name: "numeric Inf", item: Item{ID: "1", Title: "T", NumericFacets: map[string]float64{"pages": math.Inf(-1)}}},
		{name: "card NUL", item: Item{ID: "1", Title: "T", Card: map[string]any{"k": "bad\x00val"}}},
		{name: "card NaN", item: Item{ID: "1", Title: "T", Card: map[string]any{"k": math.NaN()}}},
		{name: "oversized card", item: Item{ID: "1", Title: "T", Card: map[string]any{"blob": strings.Repeat("x", MaxCardBytes+10)}}},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ValidateItem(tc.item); !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
		})
	}
}

func TestValidateListCatalogIDsQuery(t *testing.T) {
	got, err := ValidateListCatalogIDsQuery(ListCatalogIDsQuery{
		Scope:              " site-main ",
		System:             " contentkit ",
		ItemType:           " gallery ",
		AfterID:            " ULID_MixedCase_01 ",
		IncludeUnpublished: true,
	})
	if err != nil {
		t.Fatalf("ValidateListCatalogIDsQuery: %v", err)
	}
	if got.Scope != "site-main" || got.System != "contentkit" || got.ItemType != "gallery" ||
		got.AfterID != "ULID_MixedCase_01" || got.Limit != DefaultListCatalogIDsLimit || !got.IncludeUnpublished {
		t.Fatalf("unexpected normalized query: %+v", got)
	}

	maxQ, err := ValidateListCatalogIDsQuery(ListCatalogIDsQuery{
		Scope: "site-main",
		Limit: MaxListCatalogIDsLimit,
	})
	if err != nil || maxQ.Limit != MaxListCatalogIDsLimit {
		t.Fatalf("max limit query = (%+v, %v)", maxQ, err)
	}

	errCases := []struct {
		name string
		q    ListCatalogIDsQuery
	}{
		{name: "empty scope", q: ListCatalogIDsQuery{}},
		{name: "bad system", q: ListCatalogIDsQuery{Scope: "site-main", System: "BadSystem"}},
		{name: "bad item_type", q: ListCatalogIDsQuery{Scope: "site-main", ItemType: "123bad"}},
		{name: "negative limit", q: ListCatalogIDsQuery{Scope: "site-main", Limit: -1}},
		{name: "limit exceeds max", q: ListCatalogIDsQuery{Scope: "site-main", Limit: MaxListCatalogIDsLimit + 1}},
		{name: "after_id NUL", q: ListCatalogIDsQuery{Scope: "site-main", AfterID: "abc\x00def"}},
		{name: "after_id too long", q: ListCatalogIDsQuery{Scope: "site-main", AfterID: strings.Repeat("a", MaxIDBytes+1)}},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ValidateListCatalogIDsQuery(tc.q); !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
		})
	}
}

func TestMemoryStoreListCatalogIDs(t *testing.T) {
	ctx := t.Context()
	st := NewMemoryStore()
	if err := st.Upsert(ctx, "site-a",
		Item{System: "contentkit", Type: "gallery", ID: "id_03", Title: "Three", Active: true},
		Item{System: "contentkit", Type: "gallery", ID: "id_01", Title: "One", Active: true},
		Item{System: "contentkit", Type: "gallery", ID: "id_04", Title: "Four Unpublished", Active: false},
		Item{System: "contentkit", Type: "gallery", ID: "id_02", Title: "Two", Active: true},
		Item{System: "contentkit", Type: "video", ID: "vid_01", Title: "Video", Active: true},
		Item{System: "other", Type: "gallery", ID: "id_02", Title: "Dup ID Other System", Active: true},
	); err != nil {
		t.Fatalf("Upsert site-a: %v", err)
	}
	if err := st.Upsert(ctx, "site-b",
		Item{System: "contentkit", Type: "gallery", ID: "other_scope_id", Title: "Other Scope", Active: true},
	); err != nil {
		t.Fatalf("Upsert site-b: %v", err)
	}

	// Keyset pagination across active contentkit galleries (page size 2).
	var walked []string
	afterID := ""
	for {
		page, err := st.ListCatalogIDs(ctx, ListCatalogIDsQuery{
			Scope:    "site-a",
			System:   "contentkit",
			ItemType: "gallery",
			AfterID:  afterID,
			Limit:    2,
		})
		if err != nil {
			t.Fatalf("ListCatalogIDs(after=%q): %v", afterID, err)
		}
		if page.HasMore != (page.NextAfterID != "") {
			t.Fatalf("HasMore (%v) != (NextAfterID != \"\") (%q)", page.HasMore, page.NextAfterID)
		}
		walked = append(walked, page.IDs...)
		if !page.HasMore {
			break
		}
		afterID = page.NextAfterID
	}
	if !slices.Equal(walked, []string{"id_01", "id_02", "id_03"}) {
		t.Fatalf("active galleries = %v, want [id_01 id_02 id_03]", walked)
	}

	// IncludeUnpublished surfaces id_04 in deterministic id ASC order.
	withUnpub, err := st.ListCatalogIDs(ctx, ListCatalogIDsQuery{
		Scope:              "site-a",
		System:             "contentkit",
		ItemType:           "gallery",
		IncludeUnpublished: true,
		Limit:              10,
	})
	if err != nil {
		t.Fatalf("ListCatalogIDs(include_unpublished): %v", err)
	}
	if withUnpub.HasMore || withUnpub.NextAfterID != "" || !slices.Equal(withUnpub.IDs, []string{"id_01", "id_02", "id_03", "id_04"}) {
		t.Fatalf("withUnpub = %+v, want [id_01 id_02 id_03 id_04]", withUnpub)
	}

	// Omitting System deduplicates shared IDs across systems within the scope.
	allActive, err := st.ListCatalogIDs(ctx, ListCatalogIDsQuery{
		Scope: "site-a",
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("ListCatalogIDs(all active): %v", err)
	}
	if !slices.Equal(allActive.IDs, []string{"id_01", "id_02", "id_03", "vid_01"}) {
		t.Fatalf("allActive = %v, want [id_01 id_02 id_03 vid_01]", allActive.IDs)
	}

	// Empty scope returns non-nil empty slice.
	emptyRes, err := st.ListCatalogIDs(ctx, ListCatalogIDsQuery{Scope: "site-empty"})
	if err != nil || emptyRes.IDs == nil || len(emptyRes.IDs) != 0 || emptyRes.HasMore {
		t.Fatalf("emptyRes = %+v, err=%v", emptyRes, err)
	}
}
