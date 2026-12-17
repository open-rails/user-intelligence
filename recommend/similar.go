package recommend

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
)

const (
	ModelBaselineSimilar         = "baseline-similar-v1"
	similarCandidateFetchTimeout = 2 * time.Second
)

func popularitySortWindow(sortMode string) (window time.Duration, allTime bool, ok bool) {
	switch sortMode {
	case SortPopular, SortPopularWeek:
		return 7 * 24 * time.Hour, false, true
	case SortPopularDay:
		return 24 * time.Hour, false, true
	case SortPopularMonth:
		return 30 * 24 * time.Hour, false, true
	case SortPopularAll:
		return 0, true, true
	default:
		return 0, false, false
	}
}

func sortReason(sortMode string) string {
	switch sortMode {
	case SortNewest:
		return "newest"
	case SortOldest:
		return "oldest"
	case SortTitle:
		return "title"
	case SortRandom:
		return "random"
	default:
		if strings.HasPrefix(sortMode, "numeric:") {
			return "numeric"
		}
		return "browse"
	}
}

func deterministicRandomHash(seed string, it catalog.Item) string {
	sum := md5.Sum([]byte(seed + ":" + it.System + ":" + it.Type + ":" + it.ID))
	return hex.EncodeToString(sum[:])
}

func comparePublishedDescTieBreak(a, b catalog.Item) bool {
	var pi, pj time.Time
	if a.PublishedAt != nil {
		pi = *a.PublishedAt
	}
	if b.PublishedAt != nil {
		pj = *b.PublishedAt
	}
	if !pi.Equal(pj) {
		return pi.After(pj)
	}
	if !a.UpdatedAt.Equal(b.UpdatedAt) {
		return a.UpdatedAt.After(b.UpdatedAt)
	}
	if a.System != b.System {
		return a.System < b.System
	}
	if a.Type != b.Type {
		return a.Type < b.Type
	}
	return a.ID < b.ID
}

func sortCandidatesByMode(cands []scoredCandidate, sortMode, randomSeed string) {
	switch sortMode {
	case "", SortRelevance, SortPopular, SortPopularDay, SortPopularWeek, SortPopularMonth, SortPopularAll:
		sortCandidates(cands)
	case SortNewest:
		sort.Slice(cands, func(i, j int) bool {
			return comparePublishedDescTieBreak(cands[i].item, cands[j].item)
		})
	case SortOldest:
		sort.Slice(cands, func(i, j int) bool {
			ai, aj := cands[i].item, cands[j].item
			if (ai.PublishedAt != nil) != (aj.PublishedAt != nil) {
				return ai.PublishedAt != nil // NULLS LAST
			}
			if ai.PublishedAt != nil && aj.PublishedAt != nil && !ai.PublishedAt.Equal(*aj.PublishedAt) {
				return ai.PublishedAt.Before(*aj.PublishedAt)
			}
			if !ai.UpdatedAt.Equal(aj.UpdatedAt) {
				return ai.UpdatedAt.Before(aj.UpdatedAt)
			}
			if ai.System != aj.System {
				return ai.System < aj.System
			}
			if ai.Type != aj.Type {
				return ai.Type < aj.Type
			}
			return ai.ID < aj.ID
		})
	case SortTitle:
		sort.Slice(cands, func(i, j int) bool {
			ti := strings.ToLower(strings.TrimSpace(cands[i].item.Title))
			tj := strings.ToLower(strings.TrimSpace(cands[j].item.Title))
			if ti != tj {
				return ti < tj
			}
			if cands[i].item.System != cands[j].item.System {
				return cands[i].item.System < cands[j].item.System
			}
			if cands[i].item.Type != cands[j].item.Type {
				return cands[i].item.Type < cands[j].item.Type
			}
			return cands[i].item.ID < cands[j].item.ID
		})
	case SortRandom:
		if randomSeed != "" {
			hashes := make([]string, len(cands))
			for i, c := range cands {
				hashes[i] = deterministicRandomHash(randomSeed, c.item)
			}
			order := make([]int, len(cands))
			for i := range order {
				order[i] = i
			}
			sort.Slice(order, func(i, j int) bool {
				return hashes[order[i]] < hashes[order[j]]
			})
			reordered := make([]scoredCandidate, len(cands))
			for i, idx := range order {
				reordered[i] = cands[idx]
			}
			copy(cands, reordered)
		} else {
			rand.Shuffle(len(cands), func(i, j int) {
				cands[i], cands[j] = cands[j], cands[i]
			})
		}
	default:
		if key, desc, ok := ParseNumericSort(sortMode); ok {
			sort.Slice(cands, func(i, j int) bool {
				vi, oki := numericFacetValue(cands[i].item, key)
				vj, okj := numericFacetValue(cands[j].item, key)
				if oki != okj {
					return oki // NULLS LAST
				}
				if oki && vi != vj {
					if desc {
						return vi > vj
					}
					return vi < vj
				}
				return comparePublishedDescTieBreak(cands[i].item, cands[j].item)
			})
		} else {
			sortCandidates(cands)
		}
	}
}

func numericFacetValue(it catalog.Item, key string) (float64, bool) {
	if it.NumericFacets == nil {
		return 0, false
	}
	v, ok := it.NumericFacets[key]
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

func toRankedPage(cands []scoredCandidate, offset, limit int) []RankedItem {
	if offset >= len(cands) {
		return []RankedItem{}
	}
	end := min(offset+limit, len(cands))
	return toRankedItems(cands[offset:end], limit)
}

func candidateItems(cands []scoredCandidate) []catalog.Item {
	items := make([]catalog.Item, len(cands))
	for i, c := range cands {
		items[i] = c.item
	}
	return items
}

func mergeExcludeIDs(base []string, extra ...map[itemKey]struct{}) []string {
	total := len(base)
	for _, m := range extra {
		total += len(m)
	}
	if total == 0 {
		return nil
	}
	seen := make(map[string]struct{}, total)
	out := make([]string, 0, total)
	for _, id := range base {
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	for _, m := range extra {
		for k := range m {
			if k.id == "" {
				continue
			}
			if _, dup := seen[k.id]; dup {
				continue
			}
			seen[k.id] = struct{}{}
			out = append(out, k.id)
		}
	}
	return out
}

// ClampBrowseExcludeIDs deduplicates and caps exclusion ID groups to
// catalog.MaxBrowseExcludeIDs, preserving priority order across groups.
func ClampBrowseExcludeIDs(groups ...[]string) []string {
	return clampBrowseExcludeIDs(groups...)
}

func clampBrowseExcludeIDs(groups ...[]string) []string {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	if total == 0 {
		return nil
	}
	capHint := min(total, catalog.MaxBrowseExcludeIDs)
	seen := make(map[string]struct{}, capHint)
	out := make([]string, 0, capHint)
	for _, g := range groups {
		for _, id := range g {
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, id)
			if len(out) >= catalog.MaxBrowseExcludeIDs {
				return out
			}
		}
	}
	return out
}

// excludedSimilarFacetKeys returns facet keys that provide zero selectivity for
// similar-candidate OR queries: always "system", plus any facet key already
// constrained to a single value by top-level AND/FacetEq (or single-value
// FacetIn) predicates in f (such as forced tenant filters).
func excludedSimilarFacetKeys(f *catalog.Filter) map[string]struct{} {
	excl := map[string]struct{}{
		"system": {},
	}
	var walk func(node *catalog.Filter)
	walk = func(node *catalog.Filter) {
		if node == nil {
			return
		}
		if node.FacetEq != nil && node.FacetEq.Key != "" {
			excl[node.FacetEq.Key] = struct{}{}
			return
		}
		if node.FacetIn != nil && node.FacetIn.Key != "" && len(node.FacetIn.Values) == 1 {
			excl[node.FacetIn.Key] = struct{}{}
			return
		}
		for _, child := range node.And {
			walk(child)
		}
	}
	walk(f)
	return excl
}

func filterDepth(f *catalog.Filter) int {
	if f == nil {
		return 0
	}
	switch {
	case len(f.And) > 0:
		best := 0
		for _, c := range f.And {
			if d := filterDepth(c); d > best {
				best = d
			}
		}
		return best + 1
	case len(f.Or) > 0:
		best := 0
		for _, c := range f.Or {
			if d := filterDepth(c); d > best {
				best = d
			}
		}
		return best + 1
	case f.Not != nil:
		return filterDepth(f.Not) + 1
	default:
		return 1
	}
}

// composeSimilarFilter combines base (which may already be a composed forced +
// user filter at depth MaxFilterDepth+1) with a shallow candidate predicate
// without nesting an unnecessary extra AND layer that would trip depth limits.
func composeSimilarFilter(base, extra *catalog.Filter) (*catalog.Filter, error) {
	if base == nil {
		return extra, nil
	}
	if extra == nil {
		return base, nil
	}
	var children []*catalog.Filter
	if len(base.And) > 0 {
		children = append(children, base.And...)
	} else {
		children = append(children, base)
	}
	if len(extra.And) > 0 {
		children = append(children, extra.And...)
	} else {
		children = append(children, extra)
	}
	if norm, err := (&catalog.Filter{And: children}).Normalize(); err == nil {
		return norm, nil
	}
	var deep, shallow []*catalog.Filter
	for _, c := range children {
		if filterDepth(c) >= catalog.MaxFilterDepth {
			deep = append(deep, c)
		} else {
			shallow = append(shallow, c)
		}
	}
	if len(deep) == 1 && len(shallow) > 0 {
		if composed, err := catalog.ComposeForcedFilters(deep[0], catalog.AndFilters(shallow...)); err == nil {
			return composed, nil
		}
	}
	return catalog.ComposeForcedFilters(base, extra)
}

func cosineStringOverlap(a, b []string) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	setA := make(map[string]struct{}, len(a))
	for _, v := range a {
		if v != "" {
			setA[v] = struct{}{}
		}
	}
	if len(setA) == 0 {
		return 0
	}
	seenB := make(map[string]struct{}, len(b))
	overlap := 0
	for _, v := range b {
		if v == "" {
			continue
		}
		if _, dup := seenB[v]; dup {
			continue
		}
		seenB[v] = struct{}{}
		if _, ok := setA[v]; ok {
			overlap++
		}
	}
	if overlap == 0 || len(seenB) == 0 {
		return 0
	}
	return float64(overlap) / math.Sqrt(float64(len(setA))*float64(len(seenB)))
}

func cosineFacetOverlap(a, b map[string][]string) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	type kv struct{ k, v string }
	setA := make(map[kv]struct{})
	for k, vals := range a {
		for _, v := range vals {
			if v != "" {
				setA[kv{k: k, v: v}] = struct{}{}
			}
		}
	}
	if len(setA) == 0 {
		return 0
	}
	seenB := make(map[kv]struct{})
	overlap := 0
	for k, vals := range b {
		for _, v := range vals {
			if v == "" {
				continue
			}
			p := kv{k: k, v: v}
			if _, dup := seenB[p]; dup {
				continue
			}
			seenB[p] = struct{}{}
			if _, ok := setA[p]; ok {
				overlap++
			}
		}
	}
	if overlap == 0 || len(seenB) == 0 {
		return 0
	}
	return float64(overlap) / math.Sqrt(float64(len(setA))*float64(len(seenB)))
}

// ScoreContentSimilarity computes content-based item-to-item similarity between
// seed and candidate using cosine creator, tag, and facet overlap plus optional
// language bonus and popularity prior. Returns (0, "") when there is zero
// metadata overlap.
func ScoreContentSimilarity(seed, cand catalog.Item, pop float64) (float64, string) {
	creatorSim := 2.0 * cosineStringOverlap(seed.Creators, cand.Creators)
	tagSim := 1.5 * cosineStringOverlap(seed.Tags, cand.Tags)
	facetSim := 1.0 * cosineFacetOverlap(seed.Facets, cand.Facets)
	metaScore := creatorSim + tagSim + facetSim
	if metaScore <= 0 {
		return 0, ""
	}
	score := metaScore
	if seed.Language != "" && strings.EqualFold(seed.Language, cand.Language) {
		score += 0.15
	}
	if pop > 0 {
		score += 0.15 * math.Log1p(pop)
	}
	reason := "tag_similar"
	switch {
	case creatorSim > 0 && creatorSim >= tagSim && creatorSim >= facetSim:
		reason = "creator_similar"
	case tagSim > 0 && tagSim >= facetSim:
		reason = "tag_similar"
	case facetSim > 0:
		reason = "facet_similar"
	}
	return score, reason
}

func buildSelectiveFacetFilter(seedFacets map[string][]string, baseFilter *catalog.Filter) *catalog.Filter {
	if len(seedFacets) == 0 {
		return nil
	}
	excludedKeys := excludedSimilarFacetKeys(baseFilter)
	facetKeys := make([]string, 0, len(seedFacets))
	for k := range seedFacets {
		if _, skip := excludedKeys[k]; skip {
			continue
		}
		facetKeys = append(facetKeys, k)
	}
	slices.Sort(facetKeys)
	var orClauses []*catalog.Filter
	for _, k := range facetKeys {
		vals := seedFacets[k]
		if len(vals) == 0 {
			continue
		}
		if len(vals) > 32 {
			vals = vals[:32]
		}
		orClauses = append(orClauses, &catalog.Filter{FacetIn: &catalog.FacetIn{Key: k, Values: vals}})
		if len(orClauses) >= 8 {
			break
		}
	}
	switch len(orClauses) {
	case 0:
		return nil
	case 1:
		return orClauses[0]
	default:
		return &catalog.Filter{Or: orClauses}
	}
}

// gatherSimilarCandidates collects bounded active candidates sharing creators,
// tags, or selective facets with seed.
func gatherSimilarCandidates(ctx context.Context, store catalog.Store, scope string, seed catalog.Item, q SimilarQuery) ([]catalog.Item, error) {
	return gatherSimilarCandidatesWithCoIDs(ctx, store, scope, seed, q, nil)
}

func gatherSimilarCandidatesWithCoIDs(ctx context.Context, store catalog.Store, scope string, seed catalog.Item, q SimilarQuery, coIDs []string) ([]catalog.Item, error) {
	fetchCtx, cancel := context.WithTimeout(ctx, similarCandidateFetchTimeout)
	defer cancel()

	facetNode := buildSelectiveFacetFilter(seed.Facets, q.Filter)

	// Fast single-round-trip UNION ALL path when store implements CandidateGatherer.
	if cg, ok := store.(catalog.CandidateGatherer); ok {
		branches := make([]catalog.CandidateBranch, 0, 4)
		for start := 0; start < len(coIDs); start += catalog.MaxListByIDs {
			end := min(start+catalog.MaxListByIDs, len(coIDs))
			branches = append(branches, catalog.CandidateBranch{IDs: coIDs[start:end]})
		}
		if len(seed.Creators) > 0 {
			branches = append(branches, catalog.CandidateBranch{Creators: seed.Creators, Limit: 200})
		}
		if len(seed.Tags) > 0 {
			tags := seed.Tags
			if len(tags) > catalog.MaxFilterInValues {
				tags = tags[:catalog.MaxFilterInValues]
			}
			branches = append(branches, catalog.CandidateBranch{ExtraFilter: &catalog.Filter{TagIn: tags}, Limit: 300})
		}
		if facetNode != nil {
			branches = append(branches, catalog.CandidateBranch{ExtraFilter: facetNode, Limit: 200})
		}
		if len(branches) == 0 {
			return []catalog.Item{}, nil
		}
		return cg.GatherCandidates(fetchCtx, scope, catalog.CandidateQuery{
			System:             q.System,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         q.ExcludeIDs,
			Filter:             q.Filter,
			Branches:           branches,
		})
	}

	// Standard catalog.Store path (used by MemoryStore and recording test stores).
	seen := make(map[itemKey]struct{})
	var out []catalog.Item
	addItems := func(items []catalog.Item) {
		for _, it := range items {
			k := keyForItem(it)
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			out = append(out, it)
		}
	}

	if len(coIDs) > 0 {
		lf := catalog.ListFilter{
			System:             q.System,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			Filter:             q.Filter,
			ActiveOnly:         true,
		}
		for start := 0; start < len(coIDs); start += catalog.MaxListByIDs {
			end := min(start+catalog.MaxListByIDs, len(coIDs))
			hydrated, err := store.ListByIDs(fetchCtx, scope, coIDs[start:end], lf)
			if err != nil {
				return nil, err
			}
			addItems(hydrated)
		}
	}

	baseFilter := func(extraFilter *catalog.Filter, creators []string, limit int) (catalog.ListFilter, error) {
		merged, err := composeSimilarFilter(q.Filter, extraFilter)
		if err != nil {
			return catalog.ListFilter{}, err
		}
		return catalog.ListFilter{
			System:             q.System,
			Tags:               q.Tags,
			Creators:           creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			Filter:             merged,
			ActiveOnly:         true,
			Limit:              limit,
		}, nil
	}

	// 1. Creator overlap candidates.
	if len(seed.Creators) > 0 {
		var creatorFilter *catalog.Filter
		creatorsArg := q.Creators
		if len(q.Creators) == 0 {
			creatorsArg = seed.Creators
		} else {
			creatorFilter = &catalog.Filter{CreatorIn: seed.Creators}
		}
		if lf, err := baseFilter(creatorFilter, creatorsArg, 200); err == nil {
			if page, lerr := store.List(fetchCtx, scope, lf); lerr == nil {
				addItems(page.Items)
			}
		}
	}

	// 2. Tag overlap candidates.
	if len(seed.Tags) > 0 {
		tags := seed.Tags
		if len(tags) > catalog.MaxFilterInValues {
			tags = tags[:catalog.MaxFilterInValues]
		}
		if lf, err := baseFilter(&catalog.Filter{TagIn: tags}, q.Creators, 300); err == nil {
			if page, lerr := store.List(fetchCtx, scope, lf); lerr == nil {
				addItems(page.Items)
			}
		}
	}

	// 3. Selective facet overlap candidates.
	if facetNode != nil {
		if lf, err := baseFilter(facetNode, q.Creators, 200); err == nil {
			if page, lerr := store.List(fetchCtx, scope, lf); lerr == nil {
				addItems(page.Items)
			}
		}
	}

	return out, nil
}
