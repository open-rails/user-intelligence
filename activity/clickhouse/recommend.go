package clickhouse

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/recommend"
)

// Model identifiers returned in Recommend / Rankings / Search result envelopes.
const (
	ModelPopularity = "clickhouse-popularity-v1"
	ModelAffinity   = "clickhouse-affinity-v1"
	ModelSearch     = "clickhouse-search-v1"

	defaultAffinityWindow   = 90 * 24 * time.Hour
	defaultTrendingMax      = 7 * 24 * time.Hour
	defaultPriorWindow      = 30 * 24 * time.Hour
	defaultStrongThreshold  = 0.5
	maxCatalogPages         = 10
)

// GatedDaysProvider supplies paywall/tier-gated day spans for contents in scope
// so Popularity scales gated days by audience_daily denominators.
type GatedDaysProvider func(ctx context.Context, scope, language string, from, until time.Time) ([]activity.GatedDays, error)

// OutcomeValuesProvider supplies the outcome value table q by segment and outcome
// for scope. Nil defaults to activity.Defaults().
type OutcomeValuesProvider func(ctx context.Context, scope string) (activity.Table, error)

// RecommenderOption configures NewRecommender.
type RecommenderOption func(*Recommender)

// WithRecommenderNow overrides the clock used for window bounds and GeneratedAt.
func WithRecommenderNow(now func() time.Time) RecommenderOption {
	return func(r *Recommender) {
		if now != nil {
			r.now = now
		}
	}
}

// WithRecommenderDomain scopes ClickHouse content_daily queries to a specific
// site domain (empty spans all domains within scope).
func WithRecommenderDomain(domain string) RecommenderOption {
	return func(r *Recommender) {
		r.domain = strings.TrimSpace(domain)
	}
}

// WithRecommenderThresholds overrides activity.DefaultThresholds for Outcomes.
func WithRecommenderThresholds(t activity.Thresholds) RecommenderOption {
	return func(r *Recommender) {
		r.thresholds = t
	}
}

// WithRecommenderValues supplies fitted outcome_values q tables per scope.
func WithRecommenderValues(fn OutcomeValuesProvider) RecommenderOption {
	return func(r *Recommender) {
		r.values = fn
	}
}

// WithRecommenderSegment maps a content kind (catalog Item.Type) to its outcome
// value segment ("gallery", "video", "post"). Defaults to activity.SegmentOf.
func WithRecommenderSegment(fn func(contentKind string) string) RecommenderOption {
	return func(r *Recommender) {
		if fn != nil {
			r.segment = fn
		}
	}
}

// WithRecommenderGatedDays supplies gated-day spans for audience_daily scaling.
func WithRecommenderGatedDays(fn GatedDaysProvider) RecommenderOption {
	return func(r *Recommender) {
		r.gatedDays = fn
	}
}

// WithRecommenderLinks supplies anonymous->account subject links (e.g.
// behavior/postgres.Store.ListVisitorLinks) for user affinity folding.
func WithRecommenderLinks(fn LinksProvider) RecommenderOption {
	return func(r *Recommender) {
		r.links = fn
	}
}

// WithRecommenderLogger overrides slog.Default() for fallback warnings.
func WithRecommenderLogger(log *slog.Logger) RecommenderOption {
	return func(r *Recommender) {
		if log != nil {
			r.log = log
		}
	}
}

// WithRecommenderAffinityWindow overrides the trailing lookback window for user
// ClickHouse Outcomes (default 90 days).
func WithRecommenderAffinityWindow(d time.Duration) RecommenderOption {
	return func(r *Recommender) {
		if d > 0 {
			r.affinityWindow = d
		}
	}
}

// WithRecommenderTrendingMax overrides the maximum RankingsQuery.Window duration
// that receives LiveDays trending normalization (default 7 days).
func WithRecommenderTrendingMax(d time.Duration) RecommenderOption {
	return func(r *Recommender) {
		if d > 0 {
			r.trendingMax = d
		}
	}
}

// Recommender implements recommend.Engine over ClickHouse activity/rollups and
// catalog.Store, falling back transparently to a fallback recommend.Engine
// (recommend.Baseline by default) whenever ClickHouse is unavailable or cold.
type Recommender struct {
	store          func() *Store
	catalog        catalog.Store
	fallback       recommend.Engine
	now            func() time.Time
	domain         string
	thresholds     activity.Thresholds
	values         OutcomeValuesProvider
	segment        func(contentKind string) string
	gatedDays      GatedDaysProvider
	links          LinksProvider
	log            *slog.Logger
	affinityWindow time.Duration
	trendingMax    time.Duration
}

// Compile-time check that *Recommender implements recommend.Engine.
var _ recommend.Engine = (*Recommender)(nil)

// NewRecommender builds a ClickHouse-backed recommend.Engine. store may return
// nil during ClickHouse outages; fallback defaults to recommend.NewBaseline
// over catalogStore when nil.
func NewRecommender(store func() *Store, catalogStore catalog.Store, fallback recommend.Engine, opts ...RecommenderOption) *Recommender {
	r := &Recommender{
		store:          store,
		catalog:        catalogStore,
		fallback:       fallback,
		now:            time.Now,
		thresholds:     activity.DefaultThresholds,
		segment:        activity.SegmentOf,
		log:            slog.Default(),
		affinityWindow: defaultAffinityWindow,
		trendingMax:    defaultTrendingMax,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	if r.fallback == nil && r.catalog != nil {
		r.fallback = recommend.NewBaseline(r.catalog, nil, recommend.WithNow(r.now))
	}
	return r
}

// Rankings ranks active catalog items using ClickHouse content_daily multi-window
// popularity (with optional GatedDays denominator scaling and LiveDays trending
// normalization for short windows), enforcing all Algolia-style facets and
// falling back transparently to Baseline if ClickHouse is unavailable or cold.
func (r *Recommender) Rankings(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
	if r.catalog == nil {
		return recommend.RankingsResult{}, fmt.Errorf("%w: catalog store is required", recommend.ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return recommend.RankingsResult{}, fmt.Errorf("%w: %v", recommend.ErrInvalid, err)
	}
	q, err = recommend.ValidateRankingsQuery(q)
	if err != nil {
		return recommend.RankingsResult{}, err
	}

	ch := r.activeStore()
	if ch == nil {
		return r.fallbackRankings(ctx, scope, q)
	}

	now := r.now().UTC().Truncate(time.Microsecond)
	items, err := listAllCatalog(ctx, r.catalog, scope, catalog.ListFilter{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		Filter:             q.Filter,
		ActiveOnly:         true,
		Limit:              catalog.MaxListLimit,
	})
	if err != nil {
		return recommend.RankingsResult{}, err
	}

	filtered := filterItems(items, facetSpec{
		system:             q.System,
		itemType:           q.Type,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         toSet(q.ExcludeIDs),
		filter:             q.Filter,
	})
	if len(filtered) == 0 {
		return recommend.RankingsResult{
			RequestID:   newRequestID(),
			Items:       []recommend.RankedItem{},
			Model:       ModelPopularity,
			GeneratedAt: now,
		}, nil
	}

	valTable, err := r.loadValues(ctx, scope)
	if err != nil {
		r.log.Warn("user-intelligence: load outcome values failed; falling back", "scope", scope, "err", err)
		return r.fallbackRankings(ctx, scope, q)
	}
	quality := qualityForItems(filtered, valTable, r.segment)

	from, until, trending := r.windowBounds(q.Window, now)
	var gated []activity.GatedDays
	if r.gatedDays != nil {
		if gated, err = r.gatedDays(ctx, scope, q.Language, from, until); err != nil {
			r.log.Warn("user-intelligence: load gated days failed; falling back", "scope", scope, "err", err)
			return r.fallbackRankings(ctx, scope, q)
		}
	}

	popRows, err := ch.Popularity(ctx, scope, activity.PopularityQuery{
		Domain:   r.domain,
		Language: q.Language,
		Windows:  []time.Time{from},
		Until:    until,
		Quality:  quality,
		Strong:   defaultStrongThreshold,
		Gated:    gated,
	})
	if err != nil {
		r.log.Warn("user-intelligence: ClickHouse popularity query failed; falling back", "scope", scope, "err", err)
		return r.fallbackRankings(ctx, scope, q)
	}

	popByContent := indexPopularity(popRows)

	var exclSeen, exclHidden map[uuid.UUID]struct{}
	if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") {
		subjects, links, lerr := r.resolveActorSubjects(ctx, scope, q.UserID, q.AnonymousID)
		if lerr != nil {
			r.log.Warn("user-intelligence: rankings actor link lookup failed; falling back", "scope", scope, "err", lerr)
			return r.fallbackRankings(ctx, scope, q)
		}
		if len(subjects) > 0 {
			exclFrom := utcDay(now.Add(-r.affinityWindow))
			exclTo := utcDay(now).AddDate(0, 0, 1)
			exclSeen, exclHidden, err = ch.SubjectExclusions(ctx, scope, subjects, links, exclFrom, exclTo, q.ExcludeSeen, q.ExcludeHidden, MaxExcludedContentIDs)
			if err != nil {
				r.log.Warn("user-intelligence: ClickHouse exclusions query for rankings failed; falling back", "scope", scope, "err", err)
				return r.fallbackRankings(ctx, scope, q)
			}
		}
	}

	popReason := windowReason(q.Window)
	cands := make([]scoredCandidate, 0, len(filtered))
	warm := false
	for _, it := range filtered {
		cidUUID := activity.ContentUUID(scope, it.Type, it.ID)
		cid := cidUUID.String()
		row, hasPop := popByContent[contentKey{kind: it.Type, id: cid}]
		var score float64
		var opens uint64
		reason := "recent"
		if hasPop && len(row.Score) > 0 {
			score = row.Score[0]
			if len(row.Opens) > 0 {
				opens = row.Opens[0]
			}
			if opens > 0 || score != 0 {
				warm = true
				reason = popReason
				if trending {
					var liveFrom time.Time
					if it.PublishedAt != nil {
						liveFrom = *it.PublishedAt
					}
					score = TrendingScore(score, liveFrom, from, now)
				}
			}
		}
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
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  score,
			opens:  opens,
			reason: reason,
		})
	}
	if !warm {
		return r.fallbackRankings(ctx, scope, q)
	}
	sortCandidates(cands)
	return recommend.RankingsResult{
		RequestID:   newRequestID(),
		Items:       toRankedItems(cands, q.Limit),
		Model:       ModelPopularity,
		GeneratedAt: now,
	}, nil
}

// Recommend scores active catalog items using the user's trailing 90-day
// ClickHouse Outcomes and outcomevalue.Q tag/creator affinity plus a ClickHouse
// popularity prior. Seen items (when ExcludeSeen is true), disliked/hidden
// items, and ExcludeIDs are excluded; all Algolia-style facets are enforced.
// Backfills from ClickHouse Rankings -> Baseline on cold start or outage.
func (r *Recommender) Recommend(ctx context.Context, scope string, q recommend.RecommendQuery) (recommend.RecommendResult, error) {
	if r.catalog == nil {
		return recommend.RecommendResult{}, fmt.Errorf("%w: catalog store is required", recommend.ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return recommend.RecommendResult{}, fmt.Errorf("%w: %v", recommend.ErrInvalid, err)
	}
	q, err = recommend.ValidateRecommendQuery(q)
	if err != nil {
		return recommend.RecommendResult{}, err
	}

	ch := r.activeStore()
	if ch == nil {
		return r.fallbackRecommend(ctx, scope, q)
	}

	now := r.now().UTC().Truncate(time.Microsecond)
	subjects, links, err := r.resolveActorSubjects(ctx, scope, q.UserID, q.AnonymousID)
	if err != nil {
		r.log.Warn("user-intelligence: resolve actor links failed; falling back", "scope", scope, "err", err)
		return r.fallbackRecommend(ctx, scope, q)
	}
	if len(subjects) == 0 {
		return r.coldStartRecommend(ctx, scope, q, now)
	}

	from := utcDay(now.Add(-r.affinityWindow))
	to := utcDay(now).AddDate(0, 0, 1)
	outcomes, err := ch.Outcomes(ctx, scope, r.thresholds, subjects, links, from, to)
	if err != nil {
		r.log.Warn("user-intelligence: ClickHouse outcomes query failed; falling back", "scope", scope, "err", err)
		return r.fallbackRecommend(ctx, scope, q)
	}
	if len(outcomes) == 0 {
		return r.coldStartRecommend(ctx, scope, q, now)
	}

	var exclSeen, exclHidden map[uuid.UUID]struct{}
	if q.ExcludeSeen || q.ExcludeHidden {
		exclSeen, exclHidden, err = ch.SubjectExclusions(ctx, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden, MaxExcludedContentIDs)
		if err != nil {
			r.log.Warn("user-intelligence: ClickHouse exclusions query for recommend failed; falling back", "scope", scope, "err", err)
			return r.fallbackRecommend(ctx, scope, q)
		}
	}

	// Load candidate items matching facets AND all active catalog items (for
	// cross-facet history tag/creator extraction).
	allActive, err := listAllCatalog(ctx, r.catalog, scope, catalog.ListFilter{
		System:     q.System,
		Type:       q.Type,
		ActiveOnly: true,
		Limit:      catalog.MaxListLimit,
	})
	if err != nil {
		return recommend.RecommendResult{}, err
	}
	byUUID := make(map[uuid.UUID]catalog.Item, len(allActive))
	for _, it := range allActive {
		byUUID[activity.ContentUUID(scope, it.Type, it.ID)] = it
	}

	valTable, err := r.loadValues(ctx, scope)
	if err != nil {
		r.log.Warn("user-intelligence: load outcome values failed; falling back", "scope", scope, "err", err)
		return r.fallbackRecommend(ctx, scope, q)
	}

	aff := buildClickHouseAffinity(outcomes, byUUID, valTable, r.segment)

	candidates := filterItems(allActive, facetSpec{
		system:             q.System,
		itemType:           q.Type,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         toSet(q.ExcludeIDs),
		filter:             q.Filter,
	})
	if len(candidates) == 0 {
		return recommend.RecommendResult{
			RequestID:   newRequestID(),
			Items:       []recommend.RankedItem{},
			Model:       ModelAffinity,
			GeneratedAt: now,
		}, nil
	}

	popByContent := r.loadPopularityPrior(ctx, ch, scope, q.Language, candidates, valTable, now)

	cands := make([]scoredCandidate, 0, len(candidates))
	for _, it := range candidates {
		cid := activity.ContentUUID(scope, it.Type, it.ID)
		if _, neg := aff.negative[cid]; neg {
			continue
		}
		if q.ExcludeSeen {
			if _, seen := exclSeen[cid]; seen {
				continue
			}
		}
		if q.ExcludeHidden {
			if _, hidden := exclHidden[cid]; hidden {
				continue
			}
		}

		tagScore, creatorScore := scoreAffinity(it, aff)
		var pop float64
		var opens uint64
		if row, ok := popByContent[contentKey{kind: it.Type, id: cid.String()}]; ok && len(row.Score) > 0 {
			pop = row.Score[0]
			if len(row.Opens) > 0 {
				opens = row.Opens[0]
			}
		}
		var popPrior float64
		if pop > 0 {
			popPrior = 0.25 * math.Log1p(pop)
		} else if pop < 0 {
			popPrior = -0.10 * math.Log1p(-pop)
		}
		total := tagScore + creatorScore + popPrior

		reason := "recent"
		switch {
		case creatorScore > 0 && creatorScore >= tagScore:
			reason = "creator_affinity"
		case tagScore > 0:
			reason = "tag_affinity"
		case pop > 0:
			reason = windowReason(defaultPriorWindow)
		}
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  total,
			opens:  opens,
			reason: reason,
		})
	}
	sortCandidates(cands)
	return recommend.RecommendResult{
		RequestID:   newRequestID(),
		Items:       toRankedItems(cands, q.Limit),
		Model:       ModelAffinity,
		GeneratedAt: now,
	}, nil
}

// Search scores matching active catalog items using ALL Algolia-style facets
// (Language, AllowedAccessTiers, Country, Tags, Creators, ExcludeIDs) and
// boosts matches by the caller's ClickHouse tag/creator affinity when UserID
// or AnonymousID is present. Falls back cleanly to Baseline.Search when
// ClickHouse is unavailable.
func (r *Recommender) Search(ctx context.Context, scope string, q recommend.SearchQuery) (recommend.SearchResult, error) {
	if r.catalog == nil {
		return recommend.SearchResult{}, fmt.Errorf("%w: catalog store is required", recommend.ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return recommend.SearchResult{}, fmt.Errorf("%w: %v", recommend.ErrInvalid, err)
	}
	q, err = recommend.ValidateSearchQuery(q)
	if err != nil {
		return recommend.SearchResult{}, err
	}

	ch := r.activeStore()
	if ch == nil {
		return r.fallbackSearch(ctx, scope, q)
	}

	now := r.now().UTC().Truncate(time.Microsecond)

	// Prefer store-native indexed multi-language lexical/fuzzy search when
	// available (e.g. *catalog/postgres.Store) and fuse with ClickHouse
	// personal affinity and popularity via RRF.
	if ls, ok := r.catalog.(catalog.LexicalSearcher); ok && q.Query != "" {
		candLimit := q.Limit * 4
		if candLimit < 100 {
			candLimit = 100
		}
		if candLimit > catalog.MaxListLimit {
			candLimit = catalog.MaxListLimit
		}
		hits, err := ls.SearchLexical(ctx, scope, catalog.LexicalSearchQuery{
			Query:              q.Query,
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         q.ExcludeIDs,
			Filter:             q.Filter,
			Limit:              candLimit,
		})
		if err != nil {
			return recommend.SearchResult{}, err
		}

		fSpec := facetSpec{
			system:             q.System,
			itemType:           q.Type,
			language:           q.Language,
			tags:               q.Tags,
			creators:           q.Creators,
			allowedAccessTiers: q.AllowedAccessTiers,
			country:            q.Country,
			excludeIDs:         toSet(q.ExcludeIDs),
			filter:             q.Filter,
		}
		filteredHits := make([]catalog.LexicalSearchHit, 0, len(hits))
		hitItems := make([]catalog.Item, 0, len(hits))
		for _, h := range hits {
			if len(filterItems([]catalog.Item{h.Item}, fSpec)) == 0 {
				continue
			}
			filteredHits = append(filteredHits, h)
			hitItems = append(hitItems, h.Item)
		}
		if len(filteredHits) == 0 {
			return recommend.SearchResult{
				RequestID:   newRequestID(),
				Items:       []recommend.RankedItem{},
				Model:       ModelSearch,
				GeneratedAt: now,
			}, nil
		}

		valTable, verr := r.loadValues(ctx, scope)
		if verr != nil {
			r.log.Warn("user-intelligence: load outcome values for search failed; falling back", "scope", scope, "err", verr)
			return r.fallbackSearch(ctx, scope, q)
		}

		var aff chAffinity
		var exclSeen, exclHidden map[uuid.UUID]struct{}
		if q.UserID != "" || q.AnonymousID != "" {
			subjects, links, lerr := r.resolveActorSubjects(ctx, scope, q.UserID, q.AnonymousID)
			if lerr != nil {
				r.log.Warn("user-intelligence: search actor link lookup failed; falling back", "scope", scope, "err", lerr)
				return r.fallbackSearch(ctx, scope, q)
			}
			if len(subjects) > 0 {
				from := utcDay(now.Add(-r.affinityWindow))
				to := utcDay(now).AddDate(0, 0, 1)
				if q.ExcludeSeen || q.ExcludeHidden {
					var eerr error
					exclSeen, exclHidden, eerr = ch.SubjectExclusions(ctx, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden, MaxExcludedContentIDs)
					if eerr != nil {
						r.log.Warn("user-intelligence: ClickHouse exclusions query for search failed; falling back", "scope", scope, "err", eerr)
						return r.fallbackSearch(ctx, scope, q)
					}
					keptHits := filteredHits[:0]
					keptItems := hitItems[:0]
					for i, h := range filteredHits {
						cid := activity.ContentUUID(scope, h.Item.Type, h.Item.ID)
						if q.ExcludeSeen {
							if _, seen := exclSeen[cid]; seen {
								continue
							}
						}
						if q.ExcludeHidden {
							if _, hidden := exclHidden[cid]; hidden {
								continue
							}
						}
						keptHits = append(keptHits, h)
						keptItems = append(keptItems, hitItems[i])
					}
					filteredHits = keptHits
					hitItems = keptItems
					if len(filteredHits) == 0 {
						return recommend.SearchResult{
							RequestID:   newRequestID(),
							Items:       []recommend.RankedItem{},
							Model:       ModelSearch,
							GeneratedAt: now,
						}, nil
					}
				}
				outcomes, oerr := ch.Outcomes(ctx, scope, r.thresholds, subjects, links, from, to)
				if oerr != nil {
					r.log.Warn("user-intelligence: ClickHouse outcomes query for search failed; falling back", "scope", scope, "err", oerr)
					return r.fallbackSearch(ctx, scope, q)
				}
				if len(outcomes) > 0 {
					allActive, aerr := listAllCatalog(ctx, r.catalog, scope, catalog.ListFilter{
						System:     q.System,
						Type:       q.Type,
						ActiveOnly: true,
						Limit:      catalog.MaxListLimit,
					})
					if aerr != nil {
						return recommend.SearchResult{}, aerr
					}
					byUUID := make(map[uuid.UUID]catalog.Item, len(allActive))
					for _, it := range allActive {
						byUUID[activity.ContentUUID(scope, it.Type, it.ID)] = it
					}
					aff = buildClickHouseAffinity(outcomes, byUUID, valTable, r.segment)
				}
			}
		}

		popByContent := r.loadPopularityPrior(ctx, ch, scope, q.Language, hitItems, valTable, now)

		type hitSig struct {
			aff   float64
			pop   float64
			opens uint64
		}
		sigs := make([]hitSig, len(filteredHits))
		var affOrder, popOrder []int
		for i, h := range filteredHits {
			ts, cs := scoreAffinity(h.Item, aff)
			sigs[i].aff = ts + cs
			cid := activity.ContentUUID(scope, h.Item.Type, h.Item.ID).String()
			if row, ok := popByContent[contentKey{kind: h.Item.Type, id: cid}]; ok && len(row.Score) > 0 {
				sigs[i].pop = row.Score[0]
				if len(row.Opens) > 0 {
					sigs[i].opens = row.Opens[0]
				}
			}
			if sigs[i].aff > 0 {
				affOrder = append(affOrder, i)
			}
			if sigs[i].pop > 0 {
				popOrder = append(popOrder, i)
			}
		}
		sort.SliceStable(affOrder, func(a, b int) bool { return sigs[affOrder[a]].aff > sigs[affOrder[b]].aff })
		sort.SliceStable(popOrder, func(a, b int) bool { return sigs[popOrder[a]].pop > sigs[popOrder[b]].pop })

		affRank := make(map[int]int, len(affOrder))
		for rank, idx := range affOrder {
			affRank[idx] = rank + 1
		}
		popRank := make(map[int]int, len(popOrder))
		for rank, idx := range popOrder {
			popRank[idx] = rank + 1
		}

		const rrfK = 60.0
		cands := make([]scoredCandidate, 0, len(filteredHits))
		for i, h := range filteredHits {
			score := h.Score
			reason := h.Reason
			if reason == "" {
				reason = "keyword_match"
			}
			if rank, ok := affRank[i]; ok {
				score += 0.05 * (rrfK / (rrfK + float64(rank)))
				if reason == "keyword_match" || reason == "lexical_match" {
					reason = "keyword_affinity"
				}
			} else if sigs[i].aff < 0 {
				score -= 0.04 * math.Min(1.0, math.Log1p(-sigs[i].aff))
			}
			if rank, ok := popRank[i]; ok {
				score += 0.02 * (rrfK / (rrfK + float64(rank)))
			}
			if score < 0.01 {
				score = 0.01
			}
			cands = append(cands, scoredCandidate{
				item:   h.Item,
				score:  score,
				opens:  sigs[i].opens,
				reason: reason,
			})
		}
		sortCandidates(cands)
		return recommend.SearchResult{
			RequestID:   newRequestID(),
			Items:       toRankedItems(cands, q.Limit),
			Model:       ModelSearch,
			GeneratedAt: now,
		}, nil
	}

	allActive, err := listAllCatalog(ctx, r.catalog, scope, catalog.ListFilter{
		System:     q.System,
		Type:       q.Type,
		ActiveOnly: true,
		Limit:      catalog.MaxListLimit,
	})
	if err != nil {
		return recommend.SearchResult{}, err
	}

	var aff chAffinity
	var exclSeen, exclHidden map[uuid.UUID]struct{}
	if q.UserID != "" || q.AnonymousID != "" {
		subjects, links, lerr := r.resolveActorSubjects(ctx, scope, q.UserID, q.AnonymousID)
		if lerr != nil {
			r.log.Warn("user-intelligence: search actor link lookup failed; falling back", "scope", scope, "err", lerr)
			return r.fallbackSearch(ctx, scope, q)
		}
		if len(subjects) > 0 {
			from := utcDay(now.Add(-r.affinityWindow))
			to := utcDay(now).AddDate(0, 0, 1)
			if q.ExcludeSeen || q.ExcludeHidden {
				var eerr error
				exclSeen, exclHidden, eerr = ch.SubjectExclusions(ctx, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden, MaxExcludedContentIDs)
				if eerr != nil {
					r.log.Warn("user-intelligence: ClickHouse exclusions query for search failed; falling back", "scope", scope, "err", eerr)
					return r.fallbackSearch(ctx, scope, q)
				}
			}
			outcomes, oerr := ch.Outcomes(ctx, scope, r.thresholds, subjects, links, from, to)
			if oerr != nil {
				r.log.Warn("user-intelligence: ClickHouse outcomes query for search failed; falling back", "scope", scope, "err", oerr)
				return r.fallbackSearch(ctx, scope, q)
			}
			if len(outcomes) > 0 {
				valTable, verr := r.loadValues(ctx, scope)
				if verr != nil {
					r.log.Warn("user-intelligence: load outcome values for search failed; falling back", "scope", scope, "err", verr)
					return r.fallbackSearch(ctx, scope, q)
				}
				byUUID := make(map[uuid.UUID]catalog.Item, len(allActive))
				for _, it := range allActive {
					byUUID[activity.ContentUUID(scope, it.Type, it.ID)] = it
				}
				aff = buildClickHouseAffinity(outcomes, byUUID, valTable, r.segment)
			}
		}
	}

	candidates := filterItems(allActive, facetSpec{
		system:             q.System,
		itemType:           q.Type,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         toSet(q.ExcludeIDs),
		filter:             q.Filter,
	})

	queryLower := strings.ToLower(q.Query)
	tokens := tokenize(q.Query)
	if len(tokens) == 0 {
		tokens = []string{queryLower}
	}

	cands := make([]scoredCandidate, 0)
	for _, it := range candidates {
		if q.ExcludeSeen || q.ExcludeHidden {
			cid := activity.ContentUUID(scope, it.Type, it.ID)
			if q.ExcludeSeen {
				if _, seen := exclSeen[cid]; seen {
					continue
				}
			}
			if q.ExcludeHidden {
				if _, hidden := exclHidden[cid]; hidden {
					continue
				}
			}
		}
		kwScore := keywordScore(it, queryLower, tokens)
		if kwScore <= 0 {
			continue
		}
		tagScore, creatorScore := scoreAffinity(it, aff)
		combinedAff := tagScore + creatorScore
		var boost float64
		reason := "keyword_match"
		if combinedAff > 0 {
			boost = 0.35 * math.Log1p(combinedAff)
			reason = "keyword_affinity"
		} else if combinedAff < 0 {
			boost = -0.20 * math.Log1p(-combinedAff)
		}
		score := kwScore + boost
		if score < 0.01 {
			score = 0.01
		}
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  score,
			reason: reason,
		})
	}
	sortCandidates(cands)
	return recommend.SearchResult{
		RequestID:   newRequestID(),
		Items:       toRankedItems(cands, q.Limit),
		Model:       ModelSearch,
		GeneratedAt: now,
	}, nil
}

func (r *Recommender) activeStore() *Store {
	if r == nil || r.store == nil {
		return nil
	}
	return r.store()
}

func (r *Recommender) loadValues(ctx context.Context, scope string) (activity.Table, error) {
	if r.values != nil {
		return r.values(ctx, scope)
	}
	return activity.Defaults(), nil
}

func (r *Recommender) windowBounds(window time.Duration, now time.Time) (from, until time.Time, trending bool) {
	today := utcDay(now)
	until = today.AddDate(0, 0, 1)
	days := int(math.Ceil(window.Hours() / 24))
	if days < 1 {
		days = 1
	}
	from = today.AddDate(0, 0, -(days - 1))
	trending = window <= r.trendingMax
	return from, until, trending
}

func (r *Recommender) resolveActorSubjects(ctx context.Context, scope, userID, anonymousID string) ([]uuid.UUID, []activity.Link, error) {
	var subjects []uuid.UUID
	seen := map[uuid.UUID]struct{}{}
	addSubject := func(id uuid.UUID) {
		if id == uuid.Nil {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		subjects = append(subjects, id)
	}

	var acct uuid.UUID
	if userID != "" {
		acct = activity.SubjectUUID(scope, userID, nil)
		addSubject(acct)
	}
	var anon uuid.UUID
	if anonymousID != "" {
		anon = activity.SubjectUUID(scope, "", behavior.HashVisitor(scope, anonymousID))
		addSubject(anon)
	}

	var links []activity.Link
	if acct != uuid.Nil {
		if anon != uuid.Nil && anon != acct {
			links = append(links, activity.Link{Anonymous: anon, Account: acct})
		}
		if r.links != nil {
			allLinks, err := r.links(ctx, scope, time.Time{})
			if err != nil {
				return nil, nil, err
			}
			for _, l := range allLinks {
				if l.Account == acct && l.Anonymous != uuid.Nil {
					addSubject(l.Anonymous)
					links = append(links, l)
				}
			}
		}
	}
	return subjects, links, nil
}

func (r *Recommender) coldStartRecommend(ctx context.Context, scope string, q recommend.RecommendQuery, now time.Time) (recommend.RecommendResult, error) {
	popRes, err := r.Rankings(ctx, scope, recommend.RankingsQuery{
		UserID:             q.UserID,
		AnonymousID:        q.AnonymousID,
		System:             q.System,
		Type:               q.Type,
		Window:             defaultPriorWindow,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		ExcludeIDs:         q.ExcludeIDs,
		ExcludeSeen:        q.ExcludeSeen,
		ExcludeHidden:      q.ExcludeHidden,
		Filter:             q.Filter,
		Limit:              q.Limit,
	})
	if err == nil && popRes.Model == ModelPopularity && (len(popRes.Items) > 0 || q.ExcludeSeen || q.ExcludeHidden) {
		return recommend.RecommendResult{
			RequestID:   popRes.RequestID,
			Items:       popRes.Items,
			Model:       ModelAffinity,
			GeneratedAt: now,
		}, nil
	}
	return r.fallbackRecommend(ctx, scope, q)
}

func (r *Recommender) loadPopularityPrior(ctx context.Context, ch *Store, scope, language string, items []catalog.Item, valTable activity.Table, now time.Time) map[contentKey]activity.ContentPopularity {
	quality := qualityForItems(items, valTable, r.segment)
	if len(quality) == 0 {
		return nil
	}
	from, until, _ := r.windowBounds(defaultPriorWindow, now)
	var gated []activity.GatedDays
	if r.gatedDays != nil {
		if g, err := r.gatedDays(ctx, scope, language, from, until); err == nil {
			gated = g
		}
	}
	rows, err := ch.Popularity(ctx, scope, activity.PopularityQuery{
		Domain:   r.domain,
		Language: language,
		Windows:  []time.Time{from},
		Until:    until,
		Quality:  quality,
		Strong:   defaultStrongThreshold,
		Gated:    gated,
	})
	if err != nil {
		return nil
	}
	return indexPopularity(rows)
}

func (r *Recommender) fallbackRankings(ctx context.Context, scope string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
	if r.fallback == nil {
		return recommend.RankingsResult{}, ErrDown
	}
	return r.fallback.Rankings(ctx, scope, q)
}

func (r *Recommender) fallbackRecommend(ctx context.Context, scope string, q recommend.RecommendQuery) (recommend.RecommendResult, error) {
	if r.fallback == nil {
		return recommend.RecommendResult{}, ErrDown
	}
	return r.fallback.Recommend(ctx, scope, q)
}

func (r *Recommender) fallbackSearch(ctx context.Context, scope string, q recommend.SearchQuery) (recommend.SearchResult, error) {
	if r.fallback == nil {
		return recommend.SearchResult{}, ErrDown
	}
	return r.fallback.Search(ctx, scope, q)
}

type chAffinity struct {
	tags     map[string]float64
	creators map[string]float64
	seen     map[uuid.UUID]struct{}
	negative map[uuid.UUID]struct{}
}

func buildClickHouseAffinity(outcomes []activity.Outcome, byUUID map[uuid.UUID]catalog.Item, values activity.Table, segment func(string) string) chAffinity {
	aff := chAffinity{
		tags:     make(map[string]float64),
		creators: make(map[string]float64),
		seen:     make(map[uuid.UUID]struct{}, len(outcomes)),
		negative: make(map[uuid.UUID]struct{}),
	}
	for _, o := range outcomes {
		aff.seen[o.ContentID] = struct{}{}
		if o.Reaction == activity.ReactionDislike {
			aff.negative[o.ContentID] = struct{}{}
		}
		it, ok := byUUID[o.ContentID]
		if !ok {
			continue
		}
		kind := o.ContentKind
		if kind == "" {
			kind = it.Type
		}
		qVal := values.Of(segment(kind), o.Class, o.Reaction, o.Reason)
		if qVal == 0 {
			continue
		}
		for _, tag := range it.Tags {
			aff.tags[tag] += qVal
		}
		for _, creator := range it.Creators {
			aff.creators[creator] += qVal
		}
	}
	return aff
}

func scoreAffinity(it catalog.Item, aff chAffinity) (tagScore, creatorScore float64) {
	if len(it.Tags) > 0 && len(aff.tags) > 0 {
		var sum float64
		for _, t := range it.Tags {
			sum += aff.tags[t]
		}
		tagScore = sum / math.Sqrt(float64(len(it.Tags)))
	}
	if len(it.Creators) > 0 && len(aff.creators) > 0 {
		var sum float64
		for _, c := range it.Creators {
			sum += aff.creators[c]
		}
		creatorScore = 1.5 * sum / math.Sqrt(float64(len(it.Creators)))
	}
	return tagScore, creatorScore
}

type contentKey struct {
	kind string
	id   string
}

func indexPopularity(rows []activity.ContentPopularity) map[contentKey]activity.ContentPopularity {
	out := make(map[contentKey]activity.ContentPopularity, len(rows))
	for _, row := range rows {
		out[contentKey{kind: row.ContentKind, id: row.ContentID}] = row
	}
	return out
}

func qualityForItems(items []catalog.Item, values activity.Table, segment func(string) string) map[string]map[string]float64 {
	quality := make(map[string]map[string]float64)
	for _, it := range items {
		if _, exists := quality[it.Type]; !exists {
			quality[it.Type] = values.Segment(segment(it.Type))
		}
	}
	return quality
}

func listAllCatalog(ctx context.Context, store catalog.Store, scope string, filter catalog.ListFilter) ([]catalog.Item, error) {
	var out []catalog.Item
	cur := filter.Cursor
	for range maxCatalogPages {
		f := filter
		f.Cursor = cur
		if f.Limit <= 0 || f.Limit > catalog.MaxListLimit {
			f.Limit = catalog.MaxListLimit
		}
		page, err := store.List(ctx, scope, f)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Items...)
		if !page.HasMore || page.NextCursor == "" {
			break
		}
		cur = page.NextCursor
	}
	return out, nil
}

type facetSpec struct {
	system             string
	itemType           string
	language           string
	tags               []string
	creators           []string
	allowedAccessTiers []string
	country            string
	excludeIDs         map[string]struct{}
	filter             *catalog.Filter
}

func filterItems(items []catalog.Item, f facetSpec) []catalog.Item {
	out := make([]catalog.Item, 0, len(items))
	for _, it := range items {
		if !it.Active {
			continue
		}
		if f.system != "" && it.System != f.system {
			continue
		}
		if f.itemType != "" && it.Type != f.itemType {
			continue
		}
		if _, excluded := f.excludeIDs[it.ID]; excluded {
			continue
		}
		if f.language != "" && !strings.EqualFold(it.Language, f.language) {
			continue
		}
		if len(f.tags) > 0 && !containsAll(it.Tags, f.tags) {
			continue
		}
		if len(f.creators) > 0 && !containsAny(it.Creators, f.creators) {
			continue
		}
		if len(f.allowedAccessTiers) > 0 && len(it.AccessTiers) > 0 && !containsAny(it.AccessTiers, f.allowedAccessTiers) {
			continue
		}
		if f.country != "" && slices.Contains(it.BlockedCountries, f.country) {
			continue
		}
		if f.filter != nil && !f.filter.Matches(it) {
			continue
		}
		out = append(out, it)
	}
	return out
}

func containsAll(haystack, needles []string) bool {
	for _, n := range needles {
		if !slices.Contains(haystack, n) {
			return false
		}
	}
	return true
}

func containsAny(haystack, needles []string) bool {
	for _, h := range haystack {
		if slices.Contains(needles, h) {
			return true
		}
	}
	return false
}

func toSet(items []string) map[string]struct{} {
	if len(items) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(items))
	for _, s := range items {
		out[s] = struct{}{}
	}
	return out
}

type scoredCandidate struct {
	item   catalog.Item
	score  float64
	opens  uint64
	reason string
}

func sortCandidates(cands []scoredCandidate) {
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].score != cands[j].score {
			return cands[i].score > cands[j].score
		}
		if cands[i].opens != cands[j].opens {
			return cands[i].opens > cands[j].opens
		}
		var pi, pj time.Time
		if cands[i].item.PublishedAt != nil {
			pi = *cands[i].item.PublishedAt
		}
		if cands[j].item.PublishedAt != nil {
			pj = *cands[j].item.PublishedAt
		}
		if !pi.Equal(pj) {
			return pi.After(pj)
		}
		if !cands[i].item.UpdatedAt.Equal(cands[j].item.UpdatedAt) {
			return cands[i].item.UpdatedAt.After(cands[j].item.UpdatedAt)
		}
		if cands[i].item.System != cands[j].item.System {
			return cands[i].item.System < cands[j].item.System
		}
		if cands[i].item.Type != cands[j].item.Type {
			return cands[i].item.Type < cands[j].item.Type
		}
		return cands[i].item.ID < cands[j].item.ID
	})
}

func toRankedItems(cands []scoredCandidate, limit int) []recommend.RankedItem {
	if len(cands) > limit {
		cands = cands[:limit]
	}
	out := make([]recommend.RankedItem, len(cands))
	for i, c := range cands {
		var card map[string]any
		if len(c.item.Card) > 0 {
			card = catalog.CloneMap(c.item.Card)
		}
		out[i] = recommend.RankedItem{
			System: c.item.System,
			Type:   c.item.Type,
			ID:     c.item.ID,
			Score:  math.Round(c.score*1e6) / 1e6,
			Reason: c.reason,
			Card:   card,
		}
	}
	return out
}

func keywordScore(it catalog.Item, queryLower string, tokens []string) float64 {
	titleLower := strings.ToLower(it.Title)
	descLower := strings.ToLower(it.Description)

	var kwScore float64
	if strings.Contains(titleLower, queryLower) {
		kwScore += 6.0
	}
	for _, alias := range it.Aliases {
		if strings.Contains(strings.ToLower(alias), queryLower) {
			kwScore += 5.0
			break
		}
	}
	for _, tok := range tokens {
		if strings.Contains(titleLower, tok) {
			kwScore += 3.0
		}
		for _, alias := range it.Aliases {
			if strings.Contains(strings.ToLower(alias), tok) {
				kwScore += 2.5
				break
			}
		}
		if strings.Contains(descLower, tok) {
			kwScore += 1.0
		}
		for _, tag := range it.Tags {
			if tag == tok {
				kwScore += 3.5
			} else if strings.Contains(tag, tok) {
				kwScore += 1.5
			}
		}
		for _, creator := range it.Creators {
			if creator == tok {
				kwScore += 4.0
			} else if strings.Contains(creator, tok) {
				kwScore += 2.0
			}
		}
	}
	return kwScore
}

func tokenize(s string) []string {
	var tokens []string
	seen := make(map[string]struct{})
	var cur strings.Builder
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		tok := cur.String()
		cur.Reset()
		if _, dup := seen[tok]; !dup {
			seen[tok] = struct{}{}
			tokens = append(tokens, tok)
		}
	}
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '_' {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return tokens
}

func windowReason(w time.Duration) string {
	hours := int(math.Round(w.Hours()))
	if hours >= 24 && hours%24 == 0 {
		return fmt.Sprintf("popular_%dd", hours/24)
	}
	if hours < 1 {
		hours = 1
	}
	return fmt.Sprintf("popular_%dh", hours)
}

func newRequestID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
