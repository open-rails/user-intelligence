package postgres

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/open-rails/user-intelligence/catalog"
)

type sqlArgs struct {
	values []any
}

func (a *sqlArgs) add(v any) string {
	a.values = append(a.values, v)
	return "$" + strconv.Itoa(len(a.values))
}

type catalogWhereSpec struct {
	System             string
	Type               string
	Tags               []string
	Creators           []string
	Language           string
	AllowedAccessTiers []string
	Country            string
	IDs                []string
	ExcludeIDs         []string
	Filter             *catalog.Filter
	ActiveOnly         bool
}

// buildCatalogWhere constructs the unified parameterized WHERE clause shared by
// List, ListByIDs, Browse, CountAndFacets, GatherCandidates, and SearchLexical.
// $1 is always scope so callers joining on c.scope = $1 can rely on it.
func buildCatalogWhere(scope string, spec catalogWhereSpec) (string, *sqlArgs, error) {
	a := &sqlArgs{values: []any{scope}}
	where := `scope = $1`
	if spec.ActiveOnly {
		where += ` AND active = true`
	}
	if len(spec.IDs) > 0 {
		where += ` AND id = ANY(` + a.add(spec.IDs) + `::text[])`
	}
	if spec.System != "" {
		where += ` AND system = ` + a.add(spec.System)
	}
	if spec.Type != "" {
		where += ` AND kind = ` + a.add(spec.Type)
	}
	if len(spec.Tags) > 0 {
		where += ` AND tags @> ` + a.add(spec.Tags) + `::text[]`
	}
	if len(spec.Creators) > 0 {
		where += ` AND creators && ` + a.add(spec.Creators) + `::text[]`
	}
	if spec.Language != "" {
		where += ` AND language = ` + a.add(spec.Language)
	}
	if len(spec.AllowedAccessTiers) > 0 {
		where += ` AND (cardinality(access_tiers) = 0 OR access_tiers && ` + a.add(spec.AllowedAccessTiers) + `::text[])`
	}
	if spec.Country != "" {
		where += ` AND NOT (` + a.add(spec.Country) + ` = ANY(blocked_countries))`
	}
	if len(spec.ExcludeIDs) > 0 {
		where += ` AND NOT (id = ANY(` + a.add(spec.ExcludeIDs) + `::text[]))`
	}
	if spec.Filter != nil {
		filterSQL, err := compileFilterSQL(spec.Filter, a.add)
		if err != nil {
			return "", nil, err
		}
		where += ` AND ` + filterSQL
	}
	return where, a, nil
}

// compileFilterSQL compiles a normalized catalog.Filter AST into a strictly
// parameterized PostgreSQL boolean expression with zero raw identifier or value
// interpolation. Every leaf predicate evaluates to a strict non-NULL boolean so
// NOT(...) preserves exact 2-valued parity with (*catalog.Filter).Matches.
func compileFilterSQL(f *catalog.Filter, arg func(any) string) (string, error) {
	if f == nil {
		return "", nil
	}
	switch {
	case len(f.And) > 0:
		parts := make([]string, len(f.And))
		for i, child := range f.And {
			sqlExpr, err := compileFilterSQL(child, arg)
			if err != nil {
				return "", err
			}
			parts[i] = sqlExpr
		}
		return "(" + strings.Join(parts, " AND ") + ")", nil

	case len(f.Or) > 0:
		parts := make([]string, len(f.Or))
		for i, child := range f.Or {
			sqlExpr, err := compileFilterSQL(child, arg)
			if err != nil {
				return "", err
			}
			parts[i] = sqlExpr
		}
		return "(" + strings.Join(parts, " OR ") + ")", nil

	case f.Not != nil:
		inner, err := compileFilterSQL(f.Not, arg)
		if err != nil {
			return "", err
		}
		return "(NOT " + inner + ")", nil

	case f.FacetEq != nil:
		raw, err := json.Marshal(map[string][]string{f.FacetEq.Key: {f.FacetEq.Value}})
		if err != nil {
			return "", fmt.Errorf("%w: marshal facet_eq: %w", catalog.ErrInvalid, err)
		}
		return "(facets @> " + arg(string(raw)) + "::jsonb)", nil

	case f.FacetIn != nil:
		if len(f.FacetIn.Values) <= 32 {
			parts := make([]string, len(f.FacetIn.Values))
			for i, val := range f.FacetIn.Values {
				raw, err := json.Marshal(map[string][]string{f.FacetIn.Key: {val}})
				if err != nil {
					return "", fmt.Errorf("%w: marshal facet_in: %w", catalog.ErrInvalid, err)
				}
				parts[i] = "(facets @> " + arg(string(raw)) + "::jsonb)"
			}
			return "(" + strings.Join(parts, " OR ") + ")", nil
		}
		keyArg := arg(f.FacetIn.Key)
		valsArg := arg(f.FacetIn.Values)
		return "(CASE WHEN facets ? " + keyArg +
			" AND jsonb_typeof(facets -> " + keyArg + ") = 'array'" +
			" THEN (facets -> " + keyArg + ") ?| " + valsArg + "::text[]" +
			" ELSE FALSE END)", nil

	case f.NumRange != nil:
		keyArg := arg(f.NumRange.Key)
		var bounds []string
		if f.NumRange.Min != nil {
			op := ">="
			if f.NumRange.MinExclusive {
				op = ">"
			}
			bounds = append(bounds, "(numeric_facets ->> "+keyArg+")::double precision "+op+" "+arg(*f.NumRange.Min))
		}
		if f.NumRange.Max != nil {
			op := "<="
			if f.NumRange.MaxExclusive {
				op = "<"
			}
			bounds = append(bounds, "(numeric_facets ->> "+keyArg+")::double precision "+op+" "+arg(*f.NumRange.Max))
		}
		if len(bounds) == 0 {
			return "", fmt.Errorf("%w: num_range requires min and/or max", catalog.ErrInvalid)
		}
		return "(CASE WHEN numeric_facets ? " + keyArg +
			" AND jsonb_typeof(numeric_facets -> " + keyArg + ") = 'number'" +
			" THEN (" + strings.Join(bounds, " AND ") + ")" +
			" ELSE FALSE END)", nil

	case len(f.KindIn) > 0:
		if len(f.KindIn) == 1 {
			return "(kind = " + arg(f.KindIn[0]) + ")", nil
		}
		return "(kind = ANY(" + arg(f.KindIn) + "::text[]))", nil

	case len(f.TagIn) > 0:
		return "(tags && " + arg(f.TagIn) + "::text[])", nil

	case len(f.CreatorIn) > 0:
		return "(creators && " + arg(f.CreatorIn) + "::text[])", nil

	case len(f.IDIn) > 0:
		return "(id = ANY(" + arg(f.IDIn) + "::text[]))", nil

	default:
		return "", fmt.Errorf("%w: empty or unsupported filter node", catalog.ErrInvalid)
	}
}
