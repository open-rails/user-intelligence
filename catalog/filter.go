package catalog

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

// Bounds enforced on boolean Filter ASTs.
const (
	MaxFilterDepth      = 4
	MaxFilterPredicates = 32
	MaxFilterInValues   = 512
	MaxFilterJSONBytes  = 32768
)

// FacetEq matches catalog items whose Facets[Key] contains Value.
type FacetEq struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// FacetIn matches catalog items whose Facets[Key] contains at least one entry
// in Values (OR semantics).
type FacetIn struct {
	Key    string   `json:"key"`
	Values []string `json:"values"`
}

// NumRange matches catalog items whose NumericFacets[Key] exists, is numeric,
// and lies within [Min, Max] (or open bounds when MinExclusive / MaxExclusive
// is true). Items missing Key do NOT match NumRange, so Not(NumRange) matches
// them (mirroring SQL semantics).
type NumRange struct {
	Key          string   `json:"key"`
	Min          *float64 `json:"min,omitempty"`
	Max          *float64 `json:"max,omitempty"`
	MinExclusive bool     `json:"min_exclusive,omitempty"`
	MaxExclusive bool     `json:"max_exclusive,omitempty"`
}

// Filter is a bounded boolean AST over catalog facets, numeric facets, kinds,
// tags, creators, and item IDs. Exactly one operator field must be set per node.
type Filter struct {
	And       []*Filter `json:"and,omitempty"`
	Or        []*Filter `json:"or,omitempty"`
	Not       *Filter   `json:"not,omitempty"`
	FacetEq   *FacetEq  `json:"facet_eq,omitempty"`
	FacetIn   *FacetIn  `json:"facet_in,omitempty"`
	NumRange  *NumRange `json:"num_range,omitempty"`
	KindIn    []string  `json:"kind_in,omitempty"`
	TagIn     []string  `json:"tag_in,omitempty"`
	CreatorIn  []string  `json:"creator_in,omitempty"`
	IDIn       []string  `json:"id_in,omitempty"`
	composed   bool
	normalized bool
}

// Normalize validates and canonicalizes f against the standard filter bounds
// (MaxFilterDepth, MaxFilterPredicates, MaxFilterInValues, MaxFilterJSONBytes).
// Filters constructed via ComposeForcedFilters carry an internal allowance of
// MaxFilterDepth+1 and 2*MaxFilterPredicates. A nil Filter returns (nil, nil).
// Already-normalized filters return immediately in O(1) without re-walking or
// re-marshaling.
func (f *Filter) Normalize() (*Filter, error) {
	if f == nil || f.normalized {
		return f, nil
	}
	if f.composed {
		norm, err := f.normalizeWithBounds(MaxFilterDepth+1, 2*MaxFilterPredicates, 2*MaxFilterJSONBytes)
		if err != nil {
			return nil, err
		}
		norm.composed = true
		return norm, nil
	}
	return f.normalizeWithBounds(MaxFilterDepth, MaxFilterPredicates, MaxFilterJSONBytes)
}

// NormalizeWithLimits validates and canonicalizes f using custom depth and
// predicate ceilings (e.g. when a host composes a forced tenant filter with a
// validated user filter). A nil Filter returns (nil, nil).
func (f *Filter) NormalizeWithLimits(maxDepth, maxPredicates int) (*Filter, error) {
	if maxDepth <= 0 || maxPredicates <= 0 {
		return nil, fmt.Errorf("%w: filter limits must be positive", ErrInvalid)
	}
	maxBytes := MaxFilterJSONBytes
	if maxPredicates > MaxFilterPredicates {
		scale := (maxPredicates + MaxFilterPredicates - 1) / MaxFilterPredicates
		maxBytes = MaxFilterJSONBytes * scale
	}
	return f.normalizeWithBounds(maxDepth, maxPredicates, maxBytes)
}

// ComposeForcedFilters validates forced and user independently against the
// standard filter bounds and composes them with AND using an internal depth
// allowance of MaxFilterDepth+1 and predicate ceiling of 2*MaxFilterPredicates
// so a depth-4 user filter combined with a forced host filter never fails
// spuriously.
func ComposeForcedFilters(forced, user *Filter) (*Filter, error) {
	normForced, err := forced.Normalize()
	if err != nil {
		return nil, fmt.Errorf("forced filter: %w", err)
	}
	normUser, err := user.Normalize()
	if err != nil {
		return nil, fmt.Errorf("user filter: %w", err)
	}
	if normForced == nil {
		return normUser, nil
	}
	if normUser == nil {
		return normForced, nil
	}
	var children []*Filter
	if len(normForced.And) > 0 {
		children = append(children, normForced.And...)
	} else {
		children = append(children, normForced)
	}
	if len(normUser.And) > 0 {
		children = append(children, normUser.And...)
	} else {
		children = append(children, normUser)
	}
	composed := &Filter{And: children}
	out, err := composed.normalizeWithBounds(MaxFilterDepth+1, 2*MaxFilterPredicates, 2*MaxFilterJSONBytes)
	if err != nil {
		return nil, err
	}
	out.composed = true
	return out, nil
}

// AndFilters combines non-nil filters into a single Filter. Returns nil if no
// non-nil filters are supplied, or the single filter unchanged if only one is
// non-nil.
func AndFilters(filters ...*Filter) *Filter {
	var nonNil []*Filter
	for _, f := range filters {
		if f != nil {
			nonNil = append(nonNil, f)
		}
	}
	switch len(nonNil) {
	case 0:
		return nil
	case 1:
		return nonNil[0]
	default:
		return &Filter{And: nonNil}
	}
}

func (f *Filter) normalizeWithBounds(maxDepth, maxPredicates, maxJSONBytes int) (*Filter, error) {
	if f == nil {
		return nil, nil
	}
	predicates := 0
	norm, err := normalizeFilterNode(f, 1, maxDepth, &predicates, maxPredicates)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(norm)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal filter: %w", ErrInvalid, err)
	}
	if len(raw) > maxJSONBytes {
		return nil, fmt.Errorf("%w: filter JSON exceeds %d bytes", ErrInvalid, maxJSONBytes)
	}
	norm.normalized = true
	return norm, nil
}

func normalizeFilterNode(f *Filter, depth, maxDepth int, predicates *int, maxPredicates int) (*Filter, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: filter node must not be nil", ErrInvalid)
	}
	if depth > maxDepth {
		return nil, fmt.Errorf("%w: filter depth exceeds %d", ErrInvalid, maxDepth)
	}

	ops := 0
	if f.And != nil {
		ops++
	}
	if f.Or != nil {
		ops++
	}
	if f.Not != nil {
		ops++
	}
	if f.FacetEq != nil {
		ops++
	}
	if f.FacetIn != nil {
		ops++
	}
	if f.NumRange != nil {
		ops++
	}
	if f.KindIn != nil {
		ops++
	}
	if f.TagIn != nil {
		ops++
	}
	if f.CreatorIn != nil {
		ops++
	}
	if f.IDIn != nil {
		ops++
	}
	if ops != 1 {
		return nil, fmt.Errorf("%w: filter node must specify exactly one operator", ErrInvalid)
	}

	switch {
	case f.And != nil:
		if len(f.And) == 0 {
			return nil, fmt.Errorf("%w: filter.and must be non-empty", ErrInvalid)
		}
		children := make([]*Filter, len(f.And))
		for i, child := range f.And {
			c, err := normalizeFilterNode(child, depth+1, maxDepth, predicates, maxPredicates)
			if err != nil {
				return nil, err
			}
			children[i] = c
		}
		return &Filter{And: children, normalized: true}, nil

	case f.Or != nil:
		if len(f.Or) == 0 {
			return nil, fmt.Errorf("%w: filter.or must be non-empty", ErrInvalid)
		}
		children := make([]*Filter, len(f.Or))
		for i, child := range f.Or {
			c, err := normalizeFilterNode(child, depth+1, maxDepth, predicates, maxPredicates)
			if err != nil {
				return nil, err
			}
			children[i] = c
		}
		return &Filter{Or: children, normalized: true}, nil

	case f.Not != nil:
		inner, err := normalizeFilterNode(f.Not, depth+1, maxDepth, predicates, maxPredicates)
		if err != nil {
			return nil, err
		}
		return &Filter{Not: inner, normalized: true}, nil

	case f.FacetEq != nil:
		if err := bumpPredicates(predicates, maxPredicates); err != nil {
			return nil, err
		}
		k := strings.TrimSpace(f.FacetEq.Key)
		if !ValidKey(k) {
			return nil, fmt.Errorf("%w: invalid facet_eq key %q", ErrInvalid, f.FacetEq.Key)
		}
		v := strings.ToLower(strings.TrimSpace(f.FacetEq.Value))
		if v == "" || len(v) > MaxFacetValueBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return nil, fmt.Errorf("%w: facet_eq value must be 1-%d valid UTF-8 bytes without NUL", ErrInvalid, MaxFacetValueBytes)
		}
		return &Filter{FacetEq: &FacetEq{Key: k, Value: v}, normalized: true}, nil

	case f.FacetIn != nil:
		if err := bumpPredicates(predicates, maxPredicates); err != nil {
			return nil, err
		}
		k := strings.TrimSpace(f.FacetIn.Key)
		if !ValidKey(k) {
			return nil, fmt.Errorf("%w: invalid facet_in key %q", ErrInvalid, f.FacetIn.Key)
		}
		vals, err := normalizeFilterValues("facet_in.values", f.FacetIn.Values, MaxFilterInValues, MaxFacetValueBytes, false)
		if err != nil {
			return nil, err
		}
		return &Filter{FacetIn: &FacetIn{Key: k, Values: vals}, normalized: true}, nil

	case f.NumRange != nil:
		if err := bumpPredicates(predicates, maxPredicates); err != nil {
			return nil, err
		}
		k := strings.TrimSpace(f.NumRange.Key)
		if !ValidKey(k) {
			return nil, fmt.Errorf("%w: invalid num_range key %q", ErrInvalid, f.NumRange.Key)
		}
		if f.NumRange.Min == nil && f.NumRange.Max == nil {
			return nil, fmt.Errorf("%w: num_range requires min and/or max", ErrInvalid)
		}
		out := &NumRange{
			Key:          k,
			MinExclusive: f.NumRange.MinExclusive,
			MaxExclusive: f.NumRange.MaxExclusive,
		}
		if f.NumRange.Min != nil {
			v := *f.NumRange.Min
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("%w: num_range min must be finite", ErrInvalid)
			}
			if v == 0 {
				v = 0
			}
			out.Min = &v
		} else if out.MinExclusive {
			out.MinExclusive = false
		}
		if f.NumRange.Max != nil {
			v := *f.NumRange.Max
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("%w: num_range max must be finite", ErrInvalid)
			}
			if v == 0 {
				v = 0
			}
			out.Max = &v
		} else if out.MaxExclusive {
			out.MaxExclusive = false
		}
		if out.Min != nil && out.Max != nil {
			if *out.Min > *out.Max || (*out.Min == *out.Max && (out.MinExclusive || out.MaxExclusive)) {
				return nil, fmt.Errorf("%w: num_range min/max bounds are empty", ErrInvalid)
			}
		}
		return &Filter{NumRange: out, normalized: true}, nil

	case f.KindIn != nil:
		if err := bumpPredicates(predicates, maxPredicates); err != nil {
			return nil, err
		}
		vals, err := normalizeFilterValues("kind_in", f.KindIn, MaxFilterInValues, 64, true)
		if err != nil {
			return nil, err
		}
		return &Filter{KindIn: vals, normalized: true}, nil

	case f.TagIn != nil:
		if err := bumpPredicates(predicates, maxPredicates); err != nil {
			return nil, err
		}
		vals, err := normalizeFilterValues("tag_in", f.TagIn, MaxFilterInValues, MaxTagBytes, false)
		if err != nil {
			return nil, err
		}
		return &Filter{TagIn: vals, normalized: true}, nil

	case f.CreatorIn != nil:
		if err := bumpPredicates(predicates, maxPredicates); err != nil {
			return nil, err
		}
		vals, err := normalizeFilterValues("creator_in", f.CreatorIn, MaxFilterInValues, MaxCreatorBytes, false)
		if err != nil {
			return nil, err
		}
		return &Filter{CreatorIn: vals, normalized: true}, nil

	case f.IDIn != nil:
		if err := bumpPredicates(predicates, maxPredicates); err != nil {
			return nil, err
		}
		vals, err := normalizeFilterIDValues("id_in", f.IDIn, MaxFilterInValues, MaxIDBytes)
		if err != nil {
			return nil, err
		}
		return &Filter{IDIn: vals, normalized: true}, nil

	default:
		return nil, fmt.Errorf("%w: unsupported filter node", ErrInvalid)
	}
}

func bumpPredicates(predicates *int, maxPredicates int) error {
	*predicates++
	if *predicates > maxPredicates {
		return fmt.Errorf("%w: filter exceeds %d predicates", ErrInvalid, maxPredicates)
	}
	return nil
}

func normalizeFilterValues(field string, values []string, maxCount, maxBytes int, requireKey bool) ([]string, error) {
	if len(values) == 0 {
		return nil, fmt.Errorf("%w: %s must be non-empty", ErrInvalid, field)
	}
	if len(values) > maxCount {
		return nil, fmt.Errorf("%w: %s exceeds %d entries", ErrInvalid, field, maxCount)
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		v := strings.TrimSpace(raw)
		if !requireKey {
			v = strings.ToLower(v)
		}
		if v == "" {
			continue
		}
		if requireKey {
			if !ValidKey(v) {
				return nil, fmt.Errorf("%w: invalid %s entry %q", ErrInvalid, field, raw)
			}
		} else if len(v) > maxBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return nil, fmt.Errorf("%w: %s entry must be 1-%d valid UTF-8 bytes without NUL", ErrInvalid, field, maxBytes)
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: %s must be non-empty", ErrInvalid, field)
	}
	slices.Sort(out)
	return out, nil
}

// normalizeFilterIDValues trims, validates, deduplicates, and sorts item IDs
// WITHOUT lowercasing them so case-sensitive IDs (ULIDs, nanoids, base62) are
// preserved verbatim.
func normalizeFilterIDValues(field string, values []string, maxCount, maxBytes int) ([]string, error) {
	if len(values) == 0 {
		return nil, fmt.Errorf("%w: %s must be non-empty", ErrInvalid, field)
	}
	if len(values) > maxCount {
		return nil, fmt.Errorf("%w: %s exceeds %d entries", ErrInvalid, field, maxCount)
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		v := strings.TrimSpace(raw)
		if v == "" {
			continue
		}
		if len(v) > maxBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return nil, fmt.Errorf("%w: %s entry must be 1-%d valid UTF-8 bytes without NUL", ErrInvalid, field, maxBytes)
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: %s must be non-empty", ErrInvalid, field)
	}
	slices.Sort(out)
	return out, nil
}

// Matches evaluates f in memory against it with exact parity to the SQL filter
// compiler. A nil Filter matches every item. Missing numeric_facets keys evaluate
// NumRange to false (so Not(NumRange) evaluates to true).
func (f *Filter) Matches(it Item) bool {
	if f == nil {
		return true
	}
	switch {
	case len(f.And) > 0:
		for _, child := range f.And {
			if !child.Matches(it) {
				return false
			}
		}
		return true

	case len(f.Or) > 0:
		for _, child := range f.Or {
			if child.Matches(it) {
				return true
			}
		}
		return false

	case f.Not != nil:
		return !f.Not.Matches(it)

	case f.FacetEq != nil:
		vals := it.Facets[f.FacetEq.Key]
		target := f.FacetEq.Value
		if !f.normalized {
			target = strings.ToLower(strings.TrimSpace(target))
		}
		for _, v := range vals {
			if v == target || strings.ToLower(strings.TrimSpace(v)) == target {
				return true
			}
		}
		return false

	case f.FacetIn != nil:
		return matchLowerSlice(it.Facets[f.FacetIn.Key], f.FacetIn.Values, f.normalized)

	case f.NumRange != nil:
		if it.NumericFacets == nil {
			return false
		}
		val, ok := it.NumericFacets[f.NumRange.Key]
		if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
			return false
		}
		if f.NumRange.Min != nil {
			if f.NumRange.MinExclusive {
				if !(val > *f.NumRange.Min) {
					return false
				}
			} else if !(val >= *f.NumRange.Min) {
				return false
			}
		}
		if f.NumRange.Max != nil {
			if f.NumRange.MaxExclusive {
				if !(val < *f.NumRange.Max) {
					return false
				}
			} else if !(val <= *f.NumRange.Max) {
				return false
			}
		}
		return true

	case len(f.KindIn) > 0:
		return slices.Contains(f.KindIn, it.Type)

	case len(f.TagIn) > 0:
		return matchLowerSlice(it.Tags, f.TagIn, f.normalized)

	case len(f.CreatorIn) > 0:
		return matchLowerSlice(it.Creators, f.CreatorIn, f.normalized)

	case len(f.IDIn) > 0:
		target := strings.TrimSpace(it.ID)
		if f.normalized {
			_, found := slices.BinarySearch(f.IDIn, target)
			return found
		}
		for _, want := range f.IDIn {
			if target == strings.TrimSpace(want) {
				return true
			}
		}
		return false

	default:
		return false
	}
}

func matchLowerSlice(have, wants []string, normalized bool) bool {
	if len(have) == 0 || len(wants) == 0 {
		return false
	}
	if normalized {
		for _, v := range have {
			if _, ok := slices.BinarySearch(wants, v); ok {
				return true
			}
			nv := strings.ToLower(strings.TrimSpace(v))
			if nv != v {
				if _, ok := slices.BinarySearch(wants, nv); ok {
					return true
				}
			}
		}
		return false
	}
	for _, v := range have {
		nv := strings.ToLower(strings.TrimSpace(v))
		for _, want := range wants {
			if nv == strings.ToLower(strings.TrimSpace(want)) {
				return true
			}
		}
	}
	return false
}
