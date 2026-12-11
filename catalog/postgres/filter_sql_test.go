package postgres

import (
	"slices"
	"testing"

	"github.com/open-rails/user-intelligence/catalog"
)

func TestCompileFilterSQLSingleAndMultiKindIn(t *testing.T) {
	t.Run("single kind uses equality for composite index ordering", func(t *testing.T) {
		a := &sqlArgs{}
		expr, err := compileFilterSQL(&catalog.Filter{KindIn: []string{"gallery"}}, a.add)
		if err != nil {
			t.Fatalf("compileFilterSQL: %v", err)
		}
		if expr != "(kind = $1)" {
			t.Fatalf("expr = %q, want %q", expr, "(kind = $1)")
		}
		if len(a.values) != 1 || a.values[0] != "gallery" {
			t.Fatalf("args = %#v, want [\"gallery\"]", a.values)
		}
	})

	t.Run("multiple kinds use ANY", func(t *testing.T) {
		a := &sqlArgs{}
		expr, err := compileFilterSQL(&catalog.Filter{KindIn: []string{"gallery", "video"}}, a.add)
		if err != nil {
			t.Fatalf("compileFilterSQL: %v", err)
		}
		if expr != "(kind = ANY($1::text[]))" {
			t.Fatalf("expr = %q, want %q", expr, "(kind = ANY($1::text[]))")
		}
		got, ok := a.values[0].([]string)
		if len(a.values) != 1 || !ok || !slices.Equal(got, []string{"gallery", "video"}) {
			t.Fatalf("args = %#v, want [[\"gallery\",\"video\"]]", a.values)
		}
	})
}

func TestBaseColumnsForFacets(t *testing.T) {
	cases := []struct {
		name   string
		facets []string
		want   string
	}{
		{name: "empty", facets: nil, want: "1"},
		{name: "kind only", facets: []string{"kind"}, want: "kind"},
		{name: "language only", facets: []string{"language"}, want: "language"},
		{name: "tags only", facets: []string{"tags"}, want: "tags"},
		{name: "creators only", facets: []string{"creators"}, want: "creators"},
		{name: "custom facet only", facets: []string{"rating"}, want: "facets"},
		{name: "multiple custom facets dedupe facets col", facets: []string{"rating", "series", "parody"}, want: "facets"},
		{name: "language and custom", facets: []string{"language", "rating"}, want: "language, facets"},
		{name: "all columns", facets: []string{"tags", "creators", "kind", "language", "rating"}, want: "kind, language, tags, creators, facets"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := baseColumnsForFacets(tc.facets); got != tc.want {
				t.Fatalf("baseColumnsForFacets(%v) = %q, want %q", tc.facets, got, tc.want)
			}
		})
	}
}
