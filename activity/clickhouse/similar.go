package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/recommend"
)

const (
	similarTimeout               = 6 * time.Second
	similarCandidateFetchTimeout = 2 * time.Second
	defaultMaxSeedReaders        = 5000
	defaultMinCoReaders          = 2
	defaultMaxCoEngagedIDs       = 200
)

// CoEngagedContent is one co-engaged item returned by Store.CoEngagement.
type CoEngagedContent struct {
	ContentKind string
	ContentID   string
	CoReaders   uint64
}

// CoEngagement finds up to limit content items co-engaged by at least
// minCoReaders distinct subjects who positively engaged with seedContentID in
// [from, to), sampling up to maxSeedReaders distinct seed readers and honoring
// GDPR erasures. Bounded by max_execution_time = 5s and 512 MiB memory.
func (st *Store) CoEngagement(
	ctx context.Context,
	scope string,
	seedContentID uuid.UUID,
	from, to time.Time,
	maxSeedReaders, minCoReaders, limit int,
) ([]CoEngagedContent, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || seedContentID == uuid.Nil {
		return nil, fmt.Errorf("clickhouse: co-engagement requires scope and seed content ID")
	}
	if maxSeedReaders <= 0 || maxSeedReaders > defaultMaxSeedReaders {
		maxSeedReaders = defaultMaxSeedReaders
	}
	if minCoReaders <= 0 {
		minCoReaders = defaultMinCoReaders
	}
	if limit <= 0 || limit > defaultMaxCoEngagedIDs {
		limit = defaultMaxCoEngagedIDs
	}

	ctx, cancel := context.WithTimeout(ctx, similarTimeout)
	defer cancel()

	q := fmt.Sprintf(`WITH seed_readers AS (
 SELECT DISTINCT subject
 FROM %s.activity
 WHERE tenant = ?
  AND ts >= ? AND ts < ?
  AND content_id = toUUID(?)
  AND action IN ('open', 'progress', 'favorite', 'reaction')
  AND (action != 'reaction' OR value > 0)
  AND %s
 LIMIT %d
)
SELECT content_kind, toString(content_id), uniqExact(subject) AS co_readers
FROM %s.activity
WHERE tenant = ?
 AND ts >= ? AND ts < ?
 AND content_id != toUUID(?)
 AND content_id != %s
 AND action IN ('open', 'progress', 'favorite', 'reaction')
 AND (action != 'reaction' OR value > 0)
 AND subject IN (SELECT subject FROM seed_readers)
 AND %s
GROUP BY content_kind, content_id
HAVING co_readers >= %d
ORDER BY co_readers DESC, content_id ASC
LIMIT %d
SETTINGS max_execution_time = 5, max_memory_usage = 536870912`,
		st.db, st.notErased("subject"), maxSeedReaders,
		st.db, zeroUUID, st.notErased("subject"), minCoReaders, limit,
	)

	seedStr := seedContentID.String()
	rows, err := st.conn.Query(ctx, q,
		scope, from.UTC(), to.UTC(), seedStr, scope,
		scope, from.UTC(), to.UTC(), seedStr, scope,
	)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: co-engagement: %w", err)
	}
	defer rows.Close()

	out := make([]CoEngagedContent, 0)
	for rows.Next() {
		var row CoEngagedContent
		if err := rows.Scan(&row.ContentKind, &row.ContentID, &row.CoReaders); err != nil {
			return nil, fmt.Errorf("clickhouse: co-engagement scan: %w", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: co-engagement rows: %w", err)
	}
	return out, nil
}

// Similar returns active catalog items similar to the seed item identified by
// (q.System, q.Type, q.ID), blending ClickHouse co-engagement with cosine
// creator/tag/facet similarity, language bonus, and popularity prior.
// Loads inactive seeds cleanly; returns recommend.ErrNotFound when missing.
func (r *Recommender) Similar(ctx context.Context, scope string, q recommend.SimilarQuery) (recommend.SimilarResult, error) {
	if r.catalog == nil {
		return recommend.SimilarResult{}, fmt.Errorf("%w: catalog store is required", recommend.ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return recommend.SimilarResult{}, fmt.Errorf("%w: %v", recommend.ErrInvalid, err)
	}
	q, err = recommend.ValidateSimilarQuery(q)
	if err != nil {
		return recommend.SimilarResult{}, err
	}

	seedSys := q.System
	if seedSys == "" {
		seedSys = catalog.DefaultSystem
	}
	seedType := q.Type
	if seedType == "" {
		seedType = catalog.DefaultType
	}
	seed, err := r.catalog.Get(ctx, scope, seedSys, seedType, q.ID)
	if err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			return recommend.SimilarResult{}, fmt.Errorf("%w: %v", recommend.ErrNotFound, err)
		}
		return recommend.SimilarResult{}, err
	}

	ch := r.activeStore()
	if ch == nil {
		return r.fallbackSimilar(ctx, scope, q)
	}

	now := r.now().UTC().Truncate(time.Microsecond)
	from := utcDay(now.Add(-r.affinityWindow))
	to := utcDay(now).AddDate(0, 0, 1)

	seedUUID := activity.ContentUUID(scope, seed.Type, seed.ID)
	coRows, err := ch.CoEngagement(ctx, scope, seedUUID, from, to, defaultMaxSeedReaders, defaultMinCoReaders, defaultMaxCoEngagedIDs)
	if err != nil {
		r.log.Warn("user-intelligence: ClickHouse co-engagement query failed; falling back", "scope", scope, "err", err)
		return r.fallbackSimilar(ctx, scope, q)
	}

	coReadersByKey := make(map[contentKey]uint64, len(coRows))
	coIDs := make([]string, 0, len(coRows))
	for _, row := range coRows {
		coReadersByKey[contentKey{kind: row.ContentKind, id: row.ContentID}] = row.CoReaders
		coIDs = append(coIDs, row.ContentID)
	}

	var exclSeen, exclHidden map[uuid.UUID]struct{}
	if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") {
		subjects, links, lerr := r.resolveActorSubjects(ctx, scope, q.UserID, q.AnonymousID)
		if lerr != nil {
			r.log.Warn("user-intelligence: similar actor link lookup failed; falling back", "scope", scope, "err", lerr)
			return r.fallbackSimilar(ctx, scope, q)
		}
		if len(subjects) > 0 {
			exclSeen, exclHidden, err = ch.SubjectExclusions(ctx, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden, MaxExcludedContentIDs)
			if err != nil {
				r.log.Warn("user-intelligence: ClickHouse exclusions query for similar failed; falling back", "scope", scope, "err", err)
				return r.fallbackSimilar(ctx, scope, q)
			}
		}
	}

	candidateItems, err := r.gatherSimilarCandidates(ctx, scope, seed, q, coIDs)
	if err != nil {
		return recommend.SimilarResult{}, err
	}

	filtered := filterItems(candidateItems, facetSpec{
		system:             q.System,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         toSet(q.ExcludeIDs),
		filter:             q.Filter,
	})

	valTable, err := r.loadValues(ctx, scope)
	if err != nil {
		r.log.Warn("user-intelligence: load outcome values for similar failed; falling back", "scope", scope, "err", err)
		return r.fallbackSimilar(ctx, scope, q)
	}
	popByContent := r.loadPopularityPrior(ctx, ch, scope, q.Language, filtered, valTable, now)

	seedItemKey := catalogItemKey{system: seed.System, kind: seed.Type, id: seed.ID}
	cands := make([]scoredCandidate, 0, len(filtered))
	for _, it := range filtered {
		if (catalogItemKey{system: it.System, kind: it.Type, id: it.ID}) == seedItemKey {
			continue
		}
		cidUUID := activity.ContentUUID(scope, it.Type, it.ID)
		if q.ExcludeSeen {
			if _, seen := exclSeen[cidUUID]; seen {
				continue
			}
		}
		if q.ExcludeHidden {
			if _, hidden := exclHidden[cidUUID]; hidden {
				continue
			}
		}

		cidStr := cidUUID.String()
		var pop float64
		var opens uint64
		if row, ok := popByContent[contentKey{kind: it.Type, id: cidStr}]; ok && len(row.Score) > 0 {
			pop = row.Score[0]
			if len(row.Opens) > 0 {
				opens = row.Opens[0]
			}
		}
		metaScore, metaReason := recommend.ScoreContentSimilarity(seed, it, pop)
		coReaders := coReadersByKey[contentKey{kind: it.Type, id: cidStr}]
		var score float64
		var reason string
		if coReaders >= defaultMinCoReaders {
			coBoost := 1.5 * math.Log1p(float64(coReaders))
			if metaScore > 0 {
				score = metaScore + coBoost
			} else {
				score = coBoost
				if seed.Language != "" && strings.EqualFold(seed.Language, it.Language) {
					score += 0.15
				}
				if pop > 0 {
					score += 0.15 * math.Log1p(pop)
				}
			}
			reason = "co_engaged"
		} else if metaScore > 0 {
			score = metaScore
			reason = metaReason
		} else {
			continue
		}

		cands = append(cands, scoredCandidate{
			item:   it,
			score:  score,
			opens:  opens,
			reason: reason,
		})
	}
	sortCandidates(cands)
	total := len(cands)
	ranked := toRankedPage(cands, q.Offset, q.Limit)
	var facetCounts map[string][]recommend.FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidatesToItems(cands), q.FacetsRequested)
	}
	return recommend.SimilarResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       ModelSimilar,
		GeneratedAt: now,
	}, nil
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

func (r *Recommender) gatherSimilarCandidates(ctx context.Context, scope string, seed catalog.Item, q recommend.SimilarQuery, coIDs []string) ([]catalog.Item, error) {
	fetchCtx, cancel := context.WithTimeout(ctx, similarCandidateFetchTimeout)
	defer cancel()

	idStore, hasIDLookup := r.catalog.(catalog.IDLookupStore)
	if !hasIDLookup {
		return listAllCatalog(fetchCtx, r.catalog, scope, catalog.ListFilter{
			System:             q.System,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			Filter:             q.Filter,
			ActiveOnly:         true,
			Limit:              catalog.MaxListLimit,
		})
	}

	seen := make(map[catalogItemKey]struct{})
	var out []catalog.Item
	addItems := func(items []catalog.Item) {
		for _, it := range items {
			k := catalogItemKey{system: it.System, kind: it.Type, id: it.ID}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			out = append(out, it)
		}
	}

	// 1. Hydrate ClickHouse co-engaged candidates via ListByIDs with full SQL Filter.
	if len(coIDs) > 0 {
		hydrated, err := hydrateByIDs(fetchCtx, idStore, scope, coIDs, catalog.ListFilter{
			System:             q.System,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			Filter:             q.Filter,
			ActiveOnly:         true,
		})
		if err != nil {
			return nil, err
		}
		addItems(hydrated)
	}

	buildListFilter := func(extra *catalog.Filter, creators []string, limit int) (catalog.ListFilter, error) {
		merged, err := composeSimilarFilter(q.Filter, extra)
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

	// 2. Creator overlap candidates (GIN creators index).
	if len(seed.Creators) > 0 {
		var creatorFilter *catalog.Filter
		creatorsArg := q.Creators
		if len(q.Creators) == 0 {
			creatorsArg = seed.Creators
		} else {
			creatorFilter = &catalog.Filter{CreatorIn: seed.Creators}
		}
		if lf, err := buildListFilter(creatorFilter, creatorsArg, 200); err == nil {
			if page, lerr := r.catalog.List(fetchCtx, scope, lf); lerr == nil {
				addItems(page.Items)
			}
		}
	}

	// 3. Tag overlap candidates (GIN tags index via TagIn OR semantics).
	if len(seed.Tags) > 0 {
		tags := seed.Tags
		if len(tags) > catalog.MaxFilterInValues {
			tags = tags[:catalog.MaxFilterInValues]
		}
		if lf, err := buildListFilter(&catalog.Filter{TagIn: tags}, q.Creators, 300); err == nil {
			if page, lerr := r.catalog.List(fetchCtx, scope, lf); lerr == nil {
				addItems(page.Items)
			}
		}
	}

	// 4. Facet overlap candidates (GIN jsonb_path_ops facets index).
	// Exclude constant/low-selectivity keys ("system" and keys already fixed by
	// FacetEq in q.Filter) so an OR branch never matches 100% of the catalog.
	if len(seed.Facets) > 0 {
		excludedKeys := excludedSimilarFacetKeys(q.Filter)
		facetKeys := make([]string, 0, len(seed.Facets))
		for k := range seed.Facets {
			if _, skip := excludedKeys[k]; skip {
				continue
			}
			facetKeys = append(facetKeys, k)
		}
		slices.Sort(facetKeys)
		var orClauses []*catalog.Filter
		for _, k := range facetKeys {
			vals := seed.Facets[k]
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
		if len(orClauses) > 0 {
			var fNode *catalog.Filter
			if len(orClauses) == 1 {
				fNode = orClauses[0]
			} else {
				fNode = &catalog.Filter{Or: orClauses}
			}
			if lf, err := buildListFilter(fNode, q.Creators, 200); err == nil {
				if page, lerr := r.catalog.List(fetchCtx, scope, lf); lerr == nil {
					addItems(page.Items)
				}
			}
		}
	}

	return out, nil
}
