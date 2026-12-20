package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
)

func f64(v float64) *float64 { return &v }

func TestFilterNormalizeAndMatches(t *testing.T) {
	itemA := Item{
		System:        "contentkit",
		Type:          "gallery",
		ID:            "g1",
		Title:         "Starlight",
		Tags:          []string{"sci-fi", "space"},
		Creators:      []string{"studio-nova"},
		Facets:        map[string][]string{"rating": {"all_ages"}, "series": {"starlight", "anthology"}},
		NumericFacets: map[string]float64{"pages": 32, "likes": 150},
		Active:        true,
	}
	itemB := Item{
		System:   "contentkit",
		Type:     "video",
		ID:       "v1",
		Title:    "No Numeric",
		Tags:     []string{"romance"},
		Creators: []string{"rin"},
		Facets:   map[string][]string{"rating": {"mature"}},
		Active:   true,
	}

	raw := &Filter{
		And: []*Filter{
			{FacetEq: &FacetEq{Key: " rating ", Value: " ALL_AGES "}},
			{FacetIn: &FacetIn{Key: "series", Values: []string{"Anthology", "other", "anthology"}}},
			{NumRange: &NumRange{Key: "pages", Min: f64(20), Max: f64(40)}},
			{KindIn: []string{"video", "gallery", "gallery"}},
			{TagIn: []string{"Space", "fantasy"}},
			{CreatorIn: []string{"Studio-Nova", "other"}},
		},
	}
	norm, err := raw.Normalize()
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if !norm.Matches(itemA) {
		t.Fatalf("expected itemA to match normalized filter")
	}
	if norm.Matches(itemB) {
		t.Fatalf("expected itemB not to match normalized filter")
	}

	// Missing numeric_facets key evaluates NumRange to false, so Not(NumRange) is true.
	nr := &Filter{NumRange: &NumRange{Key: "pages", Min: f64(1)}}
	if nr.Matches(itemB) {
		t.Fatalf("expected missing numeric key to return false for NumRange")
	}
	notNR := &Filter{Not: nr}
	if !notNR.Matches(itemB) {
		t.Fatalf("expected Not(NumRange) to return true when numeric key is missing")
	}
	if notNR.Matches(itemA) {
		t.Fatalf("expected Not(NumRange) to return false when numeric key is in range")
	}

	// Exclusive numeric bounds.
	exclMin, err := (&Filter{NumRange: &NumRange{Key: "pages", Min: f64(32), MinExclusive: true}}).Normalize()
	if err != nil {
		t.Fatalf("Normalize exclMin: %v", err)
	}
	if exclMin.Matches(itemA) {
		t.Fatalf("pages=32 must not match min_exclusive=32")
	}
	exclMax, err := (&Filter{NumRange: &NumRange{Key: "pages", Max: f64(32), MaxExclusive: true}}).Normalize()
	if err != nil {
		t.Fatalf("Normalize exclMax: %v", err)
	}
	if exclMax.Matches(itemA) {
		t.Fatalf("pages=32 must not match max_exclusive=32")
	}

	// Canonical fingerprint stability regardless of slice ordering/case/duplicates.
	f1, err := ValidateListFilter(ListFilter{Filter: &Filter{TagIn: []string{"B", "a", "A"}}})
	if err != nil {
		t.Fatalf("ValidateListFilter f1: %v", err)
	}
	f2, err := ValidateListFilter(ListFilter{Filter: &Filter{TagIn: []string{"a", "b"}}})
	if err != nil {
		t.Fatalf("ValidateListFilter f2: %v", err)
	}
	if ListFilterFingerprint(f1) != ListFilterFingerprint(f2) {
		t.Fatalf("expected identical fingerprint for canonically equivalent filters")
	}
}

func TestFilterBoundsAndValidationErrors(t *testing.T) {
	// Depth 4 is allowed: Or -> And -> Not -> FacetEq (levels 1..4).
	depth4 := &Filter{
		Or: []*Filter{
			{And: []*Filter{
				{Not: &Filter{FacetEq: &FacetEq{Key: "rating", Value: "mature"}}},
			}},
		},
	}
	if _, err := depth4.Normalize(); err != nil {
		t.Fatalf("depth 4 should be allowed: %v", err)
	}

	// Depth 5 is rejected by standard Normalize().
	depth5 := &Filter{And: []*Filter{depth4}}
	if _, err := depth5.Normalize(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for depth 5, got %v", err)
	}

	// ComposeForcedFilters allows depth-4 user filter + forced filter (internal depth 5).
	forced := &Filter{FacetEq: &FacetEq{Key: "visibility", Value: "public"}}
	composed, err := ComposeForcedFilters(forced, depth4)
	if err != nil {
		t.Fatalf("ComposeForcedFilters(forced, depth4): %v", err)
	}
	if _, err := ValidateListFilter(ListFilter{Filter: composed}); err != nil {
		t.Fatalf("ValidateListFilter on ComposeForcedFilters result: %v", err)
	}
	// Re-composing an already-composed depth-5 filter with a shallow predicate
	// flattens top-level ANDs so depth stays <= MaxFilterDepth+1.
	recomposed, err := ComposeForcedFilters(composed, &Filter{TagIn: []string{"sci-fi"}})
	if err != nil {
		t.Fatalf("ComposeForcedFilters(composed, TagIn): %v", err)
	}
	if _, err := ValidateListFilter(ListFilter{Filter: recomposed}); err != nil {
		t.Fatalf("ValidateListFilter on recomposed filter: %v", err)
	}
	// Round-tripping depth-5 composed filter through untrusted JSON must still fail Normalize().
	rawJSON, err := json.Marshal(composed)
	if err != nil {
		t.Fatalf("marshal composed: %v", err)
	}
	var fromUntrusted Filter
	if err := json.Unmarshal(rawJSON, &fromUntrusted); err != nil {
		t.Fatalf("unmarshal composed: %v", err)
	}
	if _, err := fromUntrusted.Normalize(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected untrusted depth-5 JSON filter to fail Normalize(), got %v", err)
	}

	// MaxFilterPredicates = 32 accepted, 33 rejected.
	makePreds := func(n int) *Filter {
		children := make([]*Filter, n)
		for i := range children {
			children[i] = &Filter{FacetEq: &FacetEq{Key: "k", Value: "v"}}
		}
		return &Filter{And: children}
	}
	if _, err := makePreds(MaxFilterPredicates).Normalize(); err != nil {
		t.Fatalf("MaxFilterPredicates should succeed: %v", err)
	}
	if _, err := makePreds(MaxFilterPredicates + 1).Normalize(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for >MaxFilterPredicates, got %v", err)
	}

	// MaxFilterInValues = 512 accepted, 513 rejected.
	vals512 := make([]string, MaxFilterInValues)
	for i := range vals512 {
		vals512[i] = fmt.Sprintf("v_%03d", i)
	}
	if _, err := (&Filter{FacetIn: &FacetIn{Key: "k", Values: vals512}}).Normalize(); err != nil {
		t.Fatalf("MaxFilterInValues (%d) should succeed: %v", MaxFilterInValues, err)
	}
	vals513 := append(vals512, "v_extra")

	cases := []struct {
		name string
		f    *Filter
	}{
		{name: "empty node", f: &Filter{}},
		{name: "two operators", f: &Filter{FacetEq: &FacetEq{Key: "k", Value: "v"}, KindIn: []string{"gallery"}}},
		{name: "empty and slice", f: &Filter{And: []*Filter{}}},
		{name: "empty or slice", f: &Filter{Or: []*Filter{}}},
		{name: "nil child in and", f: &Filter{And: []*Filter{nil}}},
		{name: "invalid facet key", f: &Filter{FacetEq: &FacetEq{Key: "BadKey", Value: "v"}}},
		{name: "empty facet value", f: &Filter{FacetEq: &FacetEq{Key: "k", Value: "   "}}},
		{name: "too many in values", f: &Filter{FacetIn: &FacetIn{Key: "k", Values: vals513}}},
		{name: "too many id_in values", f: &Filter{IDIn: vals513}},
		{name: "empty id_in", f: &Filter{IDIn: []string{}}},
		{name: "blank id_in", f: &Filter{IDIn: []string{"   "}}},
		{name: "num_range missing bounds", f: &Filter{NumRange: &NumRange{Key: "pages"}}},
		{name: "num_range NaN", f: &Filter{NumRange: &NumRange{Key: "pages", Min: f64(math.NaN())}}},
		{name: "num_range Inf", f: &Filter{NumRange: &NumRange{Key: "pages", Max: f64(math.Inf(1))}}},
		{name: "num_range min > max", f: &Filter{NumRange: &NumRange{Key: "pages", Min: f64(10), Max: f64(5)}}},
		{name: "num_range empty equal exclusive", f: &Filter{NumRange: &NumRange{Key: "pages", Min: f64(10), Max: f64(10), MinExclusive: true}}},
		{name: "invalid kind_in", f: &Filter{KindIn: []string{"123bad"}}},
		{name: "oversized filter json", f: &Filter{TagIn: func() []string {
			out := make([]string, 300)
			for i := range out {
				out[i] = fmt.Sprintf("tag_%03d_%s", i, strings.Repeat("a", 115))
			}
			return out
		}()}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.f.Normalize(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected ErrInvalid, got %v", err)
			}
		})
	}
}

func TestAndFilters(t *testing.T) {
	if got := AndFilters(nil, nil); got != nil {
		t.Fatalf("expected nil, got %+v", got)
	}
	f1 := &Filter{KindIn: []string{"gallery"}}
	if got := AndFilters(nil, f1, nil); got != f1 {
		t.Fatalf("expected single filter returned unchanged")
	}
	f2 := &Filter{TagIn: []string{"sci-fi"}}
	got := AndFilters(f1, nil, f2)
	if got == nil || len(got.And) != 2 || got.And[0] != f1 || got.And[1] != f2 {
		t.Fatalf("unexpected AndFilters result: %+v", got)
	}
}

func TestFilterIDInCaseSensitivityAnd512Cap(t *testing.T) {
	// Mixed-case ULID/nanoid values MUST NOT be lowercased.
	raw := &Filter{IDIn: []string{"  01JAbCdEfGh  ", "01JabcdefgH", "01JAbCdEfGh", "NanoID_Zz9"}}
	norm, err := raw.Normalize()
	if err != nil {
		t.Fatalf("Normalize IDIn: %v", err)
	}
	want := []string{"01JAbCdEfGh", "01JabcdefgH", "NanoID_Zz9"}
	if len(norm.IDIn) != len(want) {
		t.Fatalf("IDIn = %v, want %v", norm.IDIn, want)
	}
	for i := range want {
		if norm.IDIn[i] != want[i] {
			t.Fatalf("IDIn[%d] = %q, want %q", i, norm.IDIn[i], want[i])
		}
	}

	if !norm.Matches(Item{ID: "01JAbCdEfGh"}) {
		t.Fatal("expected exact mixed-case ID match")
	}
	if norm.Matches(Item{ID: "01jabcdefgh"}) {
		t.Fatal("IDIn must be case-sensitive and not match lowercased ID")
	}
	if !(&Filter{Not: norm}).Matches(Item{ID: "01jabcdefgh"}) {
		t.Fatal("NOT(IDIn) should match non-matching case")
	}

	// 512 UUIDs (~20 KB JSON) must normalize under MaxFilterJSONBytes = 32768.
	ids512 := make([]string, MaxFilterInValues)
	for i := range ids512 {
		ids512[i] = fmt.Sprintf("01JXYZ%020d", i)
	}
	big, err := (&Filter{IDIn: ids512}).Normalize()
	if err != nil {
		t.Fatalf("512-entry IDIn should succeed: %v", err)
	}
	if len(big.IDIn) != MaxFilterInValues {
		t.Fatalf("got %d IDs, want %d", len(big.IDIn), MaxFilterInValues)
	}
	if !big.Matches(Item{ID: ids512[511]}) || big.Matches(Item{ID: "other"}) {
		t.Fatal("512-entry IDIn Matches failed")
	}
}

func TestFilterNormalizeIdempotentSinglePass(t *testing.T) {
	raw := &Filter{
		And: []*Filter{
			{FacetEq: &FacetEq{Key: "rating", Value: " All_Ages "}},
			{TagIn: []string{"Sci-Fi", "Mecha"}},
		},
	}
	norm1, err := raw.Normalize()
	if err != nil {
		t.Fatalf("Normalize 1: %v", err)
	}
	if !norm1.normalized {
		t.Fatal("expected normalized=true after first Normalize()")
	}
	norm2, err := norm1.Normalize()
	if err != nil {
		t.Fatalf("Normalize 2: %v", err)
	}
	if norm2 != norm1 {
		t.Fatal("expected second Normalize() on already-normalized Filter to return the exact same pointer in O(1)")
	}
	composed, err := ComposeForcedFilters(&Filter{FacetEq: &FacetEq{Key: "site", Value: "main"}}, norm1)
	if err != nil {
		t.Fatalf("ComposeForcedFilters: %v", err)
	}
	if !composed.normalized || !composed.composed {
		t.Fatalf("expected composed+normalized flags set: composed=%v normalized=%v", composed.composed, composed.normalized)
	}
	composed2, err := composed.Normalize()
	if err != nil || composed2 != composed {
		t.Fatalf("expected composed Normalize() to short-circuit: err=%v same=%v", err, composed2 == composed)
	}
}
