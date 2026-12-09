package catalog

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestValidateItem(t *testing.T) {
	pub := time.Date(2026, 6, 1, 12, 0, 0, 123456789, time.FixedZone("UTC+2", 2*3600))
	in := Item{
		Scope:       "  site-main ",
		System:      "contentkit",
		Kind:        "gallery",
		ID:          "gal_001",
		Title:       "  Starlight Anthology  ",
		Description: "  Collection of sci-fi shorts  ",
		Tags:        []string{" Sci-Fi ", "anime", "SCI-FI", ""},
		Creators:    []string{"Studio Nova", " studio nova ", "Rin"},
		Language:    " EN ",
		PublishedAt: &pub,
		Active:      true,
		Metadata:    map[string]any{"pages": 42},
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
	if got.PublishedAt == nil || got.PublishedAt.Location() != time.UTC {
		t.Fatalf("PublishedAt not normalized to UTC: %v", got.PublishedAt)
	}

	// Mutating input metadata does not affect returned deep copy.
	in.Metadata["pages"] = 99
	if got.Metadata["pages"] != 42 {
		t.Fatalf("metadata was not cloned: %+v", got.Metadata)
	}
}

func TestValidateItemErrors(t *testing.T) {
	zero := time.Time{}
	cases := []struct {
		name string
		item Item
	}{
		{name: "bad system", item: Item{System: "BadSystem", Kind: "gallery", ID: "1", Title: "T"}},
		{name: "bad kind", item: Item{System: "contentkit", Kind: "123", ID: "1", Title: "T"}},
		{name: "empty id", item: Item{System: "contentkit", Kind: "gallery", ID: "  ", Title: "T"}},
		{name: "empty title", item: Item{System: "contentkit", Kind: "gallery", ID: "1", Title: "  "}},
		{name: "nul in title", item: Item{System: "contentkit", Kind: "gallery", ID: "1", Title: "bad\x00title"}},
		{name: "zero published_at", item: Item{System: "contentkit", Kind: "gallery", ID: "1", Title: "T", PublishedAt: &zero}},
		{name: "oversized metadata", item: Item{System: "contentkit", Kind: "gallery", ID: "1", Title: "T", Metadata: map[string]any{"blob": strings.Repeat("x", MaxMetadataBytes+10)}}},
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
	ref, err := ValidateDeleteRef(DeleteRef{System: "contentkit", Kind: "gallery", ID: " gal_1 "})
	if err != nil || ref.ID != "gal_1" {
		t.Fatalf("ValidateDeleteRef: %+v, err=%v", ref, err)
	}
	if _, err := ValidateDeleteRef(DeleteRef{System: "bad!", Kind: "gallery", ID: "1"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad system, got %v", err)
	}

	f, err := ValidateListFilter(ListFilter{Tags: []string{" Action ", "action"}, Language: " JA "})
	if err != nil {
		t.Fatalf("ValidateListFilter: %v", err)
	}
	if f.Limit != DefaultListLimit || f.Language != "ja" || !slices.Equal(f.Tags, []string{"action"}) {
		t.Fatalf("unexpected normalized filter: %+v", f)
	}
	if _, err := ValidateListFilter(ListFilter{Limit: MaxListLimit + 1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for excessive limit, got %v", err)
	}
	if _, err := ValidateListFilter(ListFilter{Offset: -1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for negative offset, got %v", err)
	}
}
