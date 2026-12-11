package clickhouse

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/recommend"
	"golang.org/x/sync/singleflight"
)

// Model identifiers returned in Recommend / Rankings / Search / Similar result envelopes.
const (
	ModelPopularity = "clickhouse-popularity-v1"
	ModelAffinity   = "clickhouse-affinity-v1"
	ModelSearch     = "clickhouse-search-v1"
	ModelSimilar    = "clickhouse-similar-v1"

	defaultAffinityWindow  = 90 * 24 * time.Hour
	defaultTrendingMax     = 7 * 24 * time.Hour
	defaultPriorWindow     = 30 * 24 * time.Hour
	defaultStrongThreshold = 0.5
	defaultCacheTTL        = 2 * time.Minute
	maxCacheEntries        = 256
	maxCatalogPages        = 10
)

// GatedDaysProvider supplies paywall/tier-gated day spans for contents in scope
// so Popularity scales gated days by audience_daily denominators.
type GatedDaysProvider func(ctx context.Context, scope, language string, from, until time.Time) ([]activity.GatedDays, error)

// OutcomeValuesProvider supplies the outcome value table q by segment and outcome
// for scope. Nil defaults to activity.Defaults().
type OutcomeValuesProvider func(ctx context.Context, scope string) (activity.Table, error)

// ThresholdsProvider optionally supplies per-scope outcome classification
// thresholds for Recommender. Nil falls back to Recommender's base Thresholds.
type ThresholdsProvider func(ctx context.Context, scope string) (activity.Thresholds, error)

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
		r.thresholds = t.WithDefaults()
	}
}

// WithRecommenderThresholdsProvider supplies per-scope Thresholds overrides.
func WithRecommenderThresholdsProvider(fn ThresholdsProvider) RecommenderOption {
	return func(r *Recommender) {
		r.thresholdsProvider = fn
	}
}

// WithRecommenderKindThresholds supplies optional per-content-kind Thresholds overrides.
func WithRecommenderKindThresholds(byKind map[string]activity.Thresholds) RecommenderOption {
	return func(r *Recommender) {
		if len(byKind) == 0 {
			r.kindThresholds = nil
			return
		}
		cp := make(map[string]activity.Thresholds, len(byKind))
		for k, v := range byKind {
			if k = strings.TrimSpace(k); k != "" {
				cp[k] = v.WithDefaults()
			}
		}
		r.kindThresholds = cp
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

// UserLinksProvider supplies anonymous->account subject links for a single
// signed-in user (e.g. behavior/postgres.Store.ListVisitorLinksByUser) via an
// indexed (scope, user_id) lookup instead of scanning every link in the scope.
type UserLinksProvider func(ctx context.Context, scope, userID string) ([]activity.Link, error)

// WithRecommenderLinks supplies anonymous->account subject links (e.g.
// behavior/postgres.Store.ListVisitorLinks) for user affinity folding.
func WithRecommenderLinks(fn LinksProvider) RecommenderOption {
	return func(r *Recommender) {
		r.links = fn
	}
}

// WithRecommenderUserLinks supplies per-user anonymous->account subject links
// (e.g. behavior/postgres.Store.ListVisitorLinksByUser). When set, single-actor
// paths call it instead of scanning every visitor link in the scope.
func WithRecommenderUserLinks(fn UserLinksProvider) RecommenderOption {
	return func(r *Recommender) {
		r.userLinks = fn
	}
}

// WithRecommenderLinkStore auto-detects per-user ListVisitorLinksByUser (and
// fallback ListVisitorLinks) from a behavior store (e.g. *behavior/postgres.Store)
// so single-actor calls always hit the indexed (scope, user_id) lookup.
func WithRecommenderLinkStore(store any) RecommenderOption {
	return func(r *Recommender) {
		if store == nil {
			return
		}
		type userLinkLister interface {
			ListVisitorLinksByUser(ctx context.Context, scope, userID string) ([]activity.Link, error)
		}
		type scopeLinkLister interface {
			ListVisitorLinks(ctx context.Context, scope string, since time.Time) ([]activity.Link, error)
		}
		if ul, ok := store.(userLinkLister); ok && ul != nil {
			r.userLinks = ul.ListVisitorLinksByUser
		}
		if sl, ok := store.(scopeLinkLister); ok && sl != nil && r.links == nil {
			r.links = sl.ListVisitorLinks
		}
	}
}

// WithRecommenderCacheTTL overrides the singleflight cache TTL for ListKinds
// and ClickHouse Popularity queries (default 2m). Pass <= 0 to disable caching.
func WithRecommenderCacheTTL(d time.Duration) RecommenderOption {
	return func(r *Recommender) {
		r.cacheTTL = d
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

type cachedKindsEntry struct {
	kinds     []string
	expiresAt time.Time
}

type cachedPopularityEntry struct {
	rows      []activity.ContentPopularity
	expiresAt time.Time
}

type browseItemsStore interface {
	BrowseItems(ctx context.Context, scope string, q catalog.BrowseQuery) ([]catalog.Item, error)
}

// Recommender implements recommend.Engine over ClickHouse activity/rollups and
// catalog.Store, falling back transparently to a fallback recommend.Engine
// (recommend.Baseline by default) whenever ClickHouse is unavailable or cold.
type Recommender struct {
	store              func() *Store
	catalog            catalog.Store
	fallback           recommend.Engine
	now                func() time.Time
	domain             string
	thresholds         activity.Thresholds
	thresholdsProvider ThresholdsProvider
	kindThresholds     map[string]activity.Thresholds
	values             OutcomeValuesProvider
	segment            func(contentKind string) string
	gatedDays          GatedDaysProvider
	links              LinksProvider
	userLinksMu        sync.RWMutex
	userLinks          UserLinksProvider
	log                *slog.Logger
	affinityWindow     time.Duration
	trendingMax        time.Duration
	cacheTTL           time.Duration

	kindsMu    sync.RWMutex
	kindsCache map[string]cachedKindsEntry
	kindsSF    singleflight.Group

	popMu    sync.RWMutex
	popCache map[string]cachedPopularityEntry
	popSF    singleflight.Group
}

// SetUserVisitorLinkLister wires a default per-user visitor-link lookup when
// WithRecommenderUserLinks was not explicitly provided. embedded.New and
// server.New invoke this automatically when the behavior store supports
// indexed per-user lookups so single-actor calls never scan all scope links.
func (r *Recommender) SetUserVisitorLinkLister(fn func(ctx context.Context, scope, userID string) ([]activity.Link, error)) {
	if fn == nil {
		return
	}
	r.userLinksMu.Lock()
	if r.userLinks == nil {
		r.userLinks = fn
	}
	r.userLinksMu.Unlock()
}

func (r *Recommender) getUserLinks() UserLinksProvider {
	r.userLinksMu.RLock()
	fn := r.userLinks
	r.userLinksMu.RUnlock()
	return fn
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
		cacheTTL:       defaultCacheTTL,
		kindsCache:     make(map[string]cachedKindsEntry),
		popCache:       make(map[string]cachedPopularityEntry),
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

// Rankings ranks active catalog items using ClickHouse content_daily
// popularity (rolling Window, explicit calendar range [From, To), or AllTime,
// with optional GatedDays denominator scaling and LiveDays trending
// normalization for short windows), enforcing all Algolia-style facets and
// falling back transparently to Baseline if ClickHouse is unavailable or cold.
// Uses bounded ListByIDs hydration when catalog.Store implements IDLookupStore
// (eliminating the 10k RAM scan cap).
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

	// Bounded ListByIDs + ListKinds + DiscoveryStore path (zero 10k catalog scan!).
	if idStore, ok := r.catalog.(catalog.IDLookupStore); ok {
		return r.rankingsBounded(ctx, ch, idStore, scope, q, now)
	}

	// Legacy fallback for custom mock catalog.Store implementations that do not
	// implement catalog.IDLookupStore.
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
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyFacetCounts(q.FacetsRequested),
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

	from, until, allTime, trending, popReason := r.rankingsBounds(q, now)
	var gated []activity.GatedDays
	if r.gatedDays != nil {
		if gated, err = r.gatedDays(ctx, scope, q.Language, from, until); err != nil {
			r.log.Warn("user-intelligence: load gated days failed; falling back", "scope", scope, "err", err)
			return r.fallbackRankings(ctx, scope, q)
		}
	}

	popQ := activity.PopularityQuery{
		Domain:   r.domain,
		Language: q.Language,
		AllTime:  allTime,
		Quality:  quality,
		Strong:   defaultStrongThreshold,
		Gated:    gated,
	}
	if !allTime {
		popQ.Windows = []time.Time{from}
		popQ.Until = until
	}
	popRows, err := r.cachedPopularity(ctx, ch, scope, popQ, now)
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
	total := len(cands)
	ranked := toRankedPage(cands, q.Offset, q.Limit)
	var facetCounts map[string][]recommend.FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidatesToItems(cands), q.FacetsRequested)
	}
	return recommend.RankingsResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       ModelPopularity,
		GeneratedAt: now,
	}, nil
}

func (r *Recommender) rankingsBounded(
	ctx context.Context,
	ch *Store,
	idStore catalog.IDLookupStore,
	scope string,
	q recommend.RankingsQuery,
	now time.Time,
) (recommend.RankingsResult, error) {
	var kinds []string
	if q.Type != "" {
		kinds = []string{q.Type}
	} else {
		var err error
		kinds, err = r.cachedListKinds(ctx, idStore, scope, q.System, now)
		if err != nil {
			return recommend.RankingsResult{}, err
		}
	}
	if len(kinds) == 0 {
		return recommend.RankingsResult{
			RequestID:   newRequestID(),
			Items:       []recommend.RankedItem{},
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyFacetCounts(q.FacetsRequested),
			Model:       ModelPopularity,
			GeneratedAt: now,
		}, nil
	}

	valTable, err := r.loadValues(ctx, scope)
	if err != nil {
		r.log.Warn("user-intelligence: load outcome values failed; falling back", "scope", scope, "err", err)
		return r.fallbackRankings(ctx, scope, q)
	}
	quality := qualityForKinds(kinds, valTable, r.segment)

	from, until, allTime, trending, popReason := r.rankingsBounds(q, now)
	var gated []activity.GatedDays
	if r.gatedDays != nil {
		if gated, err = r.gatedDays(ctx, scope, q.Language, from, until); err != nil {
			r.log.Warn("user-intelligence: load gated days failed; falling back", "scope", scope, "err", err)
			return r.fallbackRankings(ctx, scope, q)
		}
	}

	popQ := activity.PopularityQuery{
		Domain:   r.domain,
		Language: q.Language,
		AllTime:  allTime,
		Quality:  quality,
		Strong:   defaultStrongThreshold,
		Gated:    gated,
	}
	if !allTime {
		popQ.Windows = []time.Time{from}
		popQ.Until = until
	}
	popRows, err := r.cachedPopularity(ctx, ch, scope, popQ, now)
	if err != nil {
		r.log.Warn("user-intelligence: ClickHouse popularity query failed; falling back", "scope", scope, "err", err)
		return r.fallbackRankings(ctx, scope, q)
	}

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

	excludeSet := toSet(q.ExcludeIDs)
	mergedExclIDs := clampBrowseExcludeIDs(mergeUUIDExclusions(q.ExcludeIDs, q.ExcludeSeen, exclSeen, q.ExcludeHidden, exclHidden))

	// Sort warm ClickHouse rows by raw score DESC, opens DESC for bounded chunked hydration.
	type popEntry struct {
		row   activity.ContentPopularity
		score float64
		opens uint64
	}
	popByContent := make(map[contentKey]activity.ContentPopularity, len(popRows))
	warmPop := make([]popEntry, 0, len(popRows))
	for _, row := range popRows {
		if len(row.Score) == 0 {
			continue
		}
		sc := row.Score[0]
		var opens uint64
		if len(row.Opens) > 0 {
			opens = row.Opens[0]
		}
		if opens == 0 && sc == 0 {
			continue
		}
		popByContent[contentKey{kind: row.ContentKind, id: row.ContentID}] = row
		if _, excluded := excludeSet[row.ContentID]; excluded {
			continue
		}
		if cid, perr := uuid.Parse(row.ContentID); perr == nil {
			if q.ExcludeSeen {
				if _, s := exclSeen[cid]; s {
					continue
				}
			}
			if q.ExcludeHidden {
				if _, h := exclHidden[cid]; h {
					continue
				}
			}
		}
		warmPop = append(warmPop, popEntry{row: row, score: sc, opens: opens})
	}
	if len(warmPop) == 0 {
		return r.fallbackRankings(ctx, scope, q)
	}
	sort.Slice(warmPop, func(i, j int) bool {
		if warmPop[i].score != warmPop[j].score {
			return warmPop[i].score > warmPop[j].score
		}
		if warmPop[i].opens != warmPop[j].opens {
			return warmPop[i].opens > warmPop[j].opens
		}
		return warmPop[i].row.ContentID < warmPop[j].row.ContentID
	})

	hydrateTarget := q.Offset + q.Limit + 200
	if trending {
		hydrateTarget = max((q.Offset+q.Limit)*4, 1000)
	}
	lf := catalog.ListFilter{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		Filter:             q.Filter,
		ActiveOnly:         true,
	}

	warmCands := make([]scoredCandidate, 0, min(len(warmPop), hydrateTarget))
	seenHydrated := make(map[catalogItemKey]struct{})
	warmIDs := make([]string, 0, min(len(warmPop), hydrateTarget))

	for start := 0; start < len(warmPop); start += catalog.MaxListByIDs {
		end := start + catalog.MaxListByIDs
		if end > len(warmPop) {
			end = len(warmPop)
		}
		chunkIDs := make([]string, 0, end-start)
		for _, e := range warmPop[start:end] {
			chunkIDs = append(chunkIDs, e.row.ContentID)
		}
		items, lerr := idStore.ListByIDs(ctx, scope, chunkIDs, lf)
		if lerr != nil {
			return recommend.RankingsResult{}, lerr
		}
		for _, it := range items {
			ik := catalogItemKey{system: it.System, kind: it.Type, id: it.ID}
			if _, dup := seenHydrated[ik]; dup {
				continue
			}
			cidUUID := activity.ContentUUID(scope, it.Type, it.ID)
			if _, ex := excludeSet[it.ID]; ex {
				continue
			}
			if q.ExcludeSeen {
				if _, s := exclSeen[cidUUID]; s {
					continue
				}
			}
			if q.ExcludeHidden {
				if _, h := exclHidden[cidUUID]; h {
					continue
				}
			}
			row, hasPop := popByContent[contentKey{kind: it.Type, id: cidUUID.String()}]
			if !hasPop || len(row.Score) == 0 {
				continue
			}
			sc := row.Score[0]
			var opens uint64
			if len(row.Opens) > 0 {
				opens = row.Opens[0]
			}
			if opens == 0 && sc == 0 {
				continue
			}
			if trending {
				var liveFrom time.Time
				if it.PublishedAt != nil {
					liveFrom = *it.PublishedAt
				}
				sc = TrendingScore(sc, liveFrom, from, now)
			}
			seenHydrated[ik] = struct{}{}
			warmIDs = append(warmIDs, it.ID)
			warmCands = append(warmCands, scoredCandidate{
				item:   it,
				score:  sc,
				opens:  opens,
				reason: popReason,
			})
		}
		if len(warmCands) >= hydrateTarget {
			break
		}
	}

	if len(warmCands) == 0 {
		return r.fallbackRankings(ctx, scope, q)
	}
	sortCandidates(warmCands)

	ds, hasDS := r.catalog.(catalog.DiscoveryStore)
	var total int
	var facetCounts map[string][]recommend.FacetCount
	if hasDS {
		var cerr error
		total, facetCounts, cerr = ds.CountAndFacets(ctx, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         mergedExclIDs,
			Filter:             q.Filter,
			FacetsRequested:    q.FacetsRequested,
		})
		if cerr != nil {
			return recommend.RankingsResult{}, cerr
		}
	} else {
		total = len(warmCands)
		if len(q.FacetsRequested) > 0 {
			facetCounts = catalog.ComputeFacetCounts(candidatesToItems(warmCands), q.FacetsRequested)
		}
	}

	var pageCands []scoredCandidate
	if q.Offset < len(warmCands) {
		end := q.Offset + q.Limit
		if end > len(warmCands) {
			end = len(warmCands)
		}
		pageCands = append(pageCands, warmCands[q.Offset:end]...)
	}
	if hasDS && len(pageCands) < q.Limit && q.Offset+len(pageCands) < total {
		need := q.Limit - len(pageCands)
		bfOffset := 0
		if q.Offset > len(warmCands) {
			bfOffset = q.Offset - len(warmCands)
		}
		bfExcl := clampBrowseExcludeIDs(q.ExcludeIDs, warmIDs, mergedExclIDs)
		bfItems, berr := r.browseItems(ctx, ds, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         bfExcl,
			Filter:             q.Filter,
			Sort:               recommend.SortNewest,
			Limit:              need,
			Offset:             bfOffset,
		})
		if berr != nil {
			return recommend.RankingsResult{}, berr
		}
		for _, it := range bfItems {
			pageCands = append(pageCands, scoredCandidate{
				item:   it,
				score:  0,
				reason: "recent",
			})
		}
	}
	ranked := toRankedItems(pageCands, q.Limit)
	return recommend.RankingsResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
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
	outcomes, exclSeen, exclHidden, err := r.loadOutcomesWithExclusions(ctx, ch, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden)
	if err != nil {
		r.log.Warn("user-intelligence: ClickHouse outcomes query failed; falling back", "scope", scope, "err", err)
		return r.fallbackRecommend(ctx, scope, q)
	}
	if len(outcomes) == 0 {
		return r.coldStartRecommend(ctx, scope, q, now)
	}

	valTable, err := r.loadValues(ctx, scope)
	if err != nil {
		r.log.Warn("user-intelligence: load outcome values failed; falling back", "scope", scope, "err", err)
		return r.fallbackRecommend(ctx, scope, q)
	}

	// Bounded ListByIDs + indexed candidate generation path (zero 10k catalog scan!).
	if idStore, ok := r.catalog.(catalog.IDLookupStore); ok {
		return r.recommendBounded(ctx, ch, idStore, scope, q, outcomes, exclSeen, exclHidden, valTable, now)
	}

	// Legacy fallback for custom mock catalog.Store implementations that do not
	// implement catalog.IDLookupStore.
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
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyFacetCounts(q.FacetsRequested),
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
		totalScore := tagScore + creatorScore + popPrior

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
			score:  totalScore,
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
	return recommend.RecommendResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       ModelAffinity,
		GeneratedAt: now,
	}, nil
}

func (r *Recommender) recommendBounded(
	ctx context.Context,
	ch *Store,
	idStore catalog.IDLookupStore,
	scope string,
	q recommend.RecommendQuery,
	outcomes []activity.Outcome,
	exclSeen, exclHidden map[uuid.UUID]struct{},
	valTable activity.Table,
	now time.Time,
) (recommend.RecommendResult, error) {
	byUUID, err := r.hydrateOutcomeItems(ctx, idStore, scope, q.System, q.Type, outcomes)
	if err != nil {
		return recommend.RecommendResult{}, err
	}
	aff := buildClickHouseAffinity(outcomes, byUUID, valTable, r.segment)

	mergedExclIDs := mergeUUIDExclusions(q.ExcludeIDs, q.ExcludeSeen, exclSeen, q.ExcludeHidden, exclHidden)
	mergedExclIDs = clampBrowseExcludeIDs(appendUUIDSet(mergedExclIDs, aff.negative))

	ds, hasDS := r.catalog.(catalog.DiscoveryStore)
	var total int
	var facetCounts map[string][]recommend.FacetCount
	if hasDS {
		total, facetCounts, err = ds.CountAndFacets(ctx, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         mergedExclIDs,
			Filter:             q.Filter,
			FacetsRequested:    q.FacetsRequested,
		})
		if err != nil {
			return recommend.RecommendResult{}, err
		}
		if total == 0 {
			return recommend.RecommendResult{
				RequestID:   newRequestID(),
				Items:       []recommend.RankedItem{},
				Total:       0,
				HasMore:     false,
				FacetCounts: facetCounts,
				Model:       ModelAffinity,
				GeneratedAt: now,
			}, nil
		}
	}

	// Gather bounded candidates from 3 indexed sources:
	// 1) Top positive affinity creators & tags (GIN indexes)
	// 2) Popularity prior (ClickHouse content_daily -> ListByIDs)
	// 3) Newest active catalog items (DiscoveryStore.Browse / Store.List)
	seenCand := make(map[catalogItemKey]struct{})
	var candidates []catalog.Item
	addCandidates := func(items []catalog.Item) {
		for _, it := range items {
			k := catalogItemKey{system: it.System, kind: it.Type, id: it.ID}
			if _, dup := seenCand[k]; dup {
				continue
			}
			seenCand[k] = struct{}{}
			candidates = append(candidates, it)
		}
	}

	topCreators := topPositiveKeys(aff.creators, 10)
	if len(topCreators) > 0 {
		var extraFilter *catalog.Filter
		creatorsArg := q.Creators
		if len(q.Creators) == 0 {
			creatorsArg = topCreators
		} else {
			extraFilter = &catalog.Filter{CreatorIn: topCreators}
		}
		mergedFilter := q.Filter
		if extraFilter != nil {
			if q.Filter != nil {
				mergedFilter, _ = catalog.ComposeForcedFilters(q.Filter, extraFilter)
			} else {
				mergedFilter = extraFilter
			}
		}
		if page, lerr := r.catalog.List(ctx, scope, catalog.ListFilter{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           creatorsArg,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			Filter:             mergedFilter,
			ActiveOnly:         true,
			Limit:              200,
		}); lerr == nil {
			addCandidates(page.Items)
		}
	}

	topTags := topPositiveKeys(aff.tags, 10)
	if len(topTags) > 0 {
		tagFilter := &catalog.Filter{TagIn: topTags}
		mergedFilter := tagFilter
		if q.Filter != nil {
			if cf, cerr := catalog.ComposeForcedFilters(q.Filter, tagFilter); cerr == nil {
				mergedFilter = cf
			}
		}
		if page, lerr := r.catalog.List(ctx, scope, catalog.ListFilter{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			Filter:             mergedFilter,
			ActiveOnly:         true,
			Limit:              300,
		}); lerr == nil {
			addCandidates(page.Items)
		}
	}

	var kinds []string
	if q.Type != "" {
		kinds = []string{q.Type}
	} else if ks, kerr := r.cachedListKinds(ctx, idStore, scope, q.System, now); kerr == nil {
		kinds = ks
	}
	popByContent := r.loadPopularityPriorForKinds(ctx, ch, scope, q.Language, kinds, valTable, now)
	if len(popByContent) > 0 {
		type popRankEntry struct {
			id    string
			score float64
		}
		topPop := make([]popRankEntry, 0, len(popByContent))
		for _, row := range popByContent {
			if len(row.Score) > 0 {
				topPop = append(topPop, popRankEntry{id: row.ContentID, score: row.Score[0]})
			}
		}
		sort.Slice(topPop, func(i, j int) bool {
			if topPop[i].score != topPop[j].score {
				return topPop[i].score > topPop[j].score
			}
			return topPop[i].id < topPop[j].id
		})
		popCap := max(q.Offset+q.Limit+200, 300)
		if len(topPop) > popCap {
			topPop = topPop[:popCap]
		}
		popIDs := make([]string, len(topPop))
		for i, e := range topPop {
			popIDs[i] = e.id
		}
		if hydrated, herr := hydrateByIDs(ctx, idStore, scope, popIDs, catalog.ListFilter{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			Filter:             q.Filter,
			ActiveOnly:         true,
		}); herr == nil {
			addCandidates(hydrated)
		}
	}

	newestCap := max(q.Offset+q.Limit, 200)
	if newestCap > catalog.MaxListLimit {
		newestCap = catalog.MaxListLimit
	}
	if hasDS {
		if newestItems, berr := r.browseItems(ctx, ds, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         mergedExclIDs,
			Filter:             q.Filter,
			Sort:               recommend.SortNewest,
			Limit:              newestCap,
		}); berr == nil {
			addCandidates(newestItems)
		}
	} else if page, lerr := r.catalog.List(ctx, scope, catalog.ListFilter{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		Filter:             q.Filter,
		ActiveOnly:         true,
		Limit:              newestCap,
	}); lerr == nil {
		addCandidates(page.Items)
	}

	filtered := filterItems(candidates, facetSpec{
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

	cands := make([]scoredCandidate, 0, len(filtered))
	scoredIDs := make([]string, 0, len(filtered))
	for _, it := range filtered {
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
		totalScore := tagScore + creatorScore + popPrior

		reason := "recent"
		switch {
		case creatorScore > 0 && creatorScore >= tagScore:
			reason = "creator_affinity"
		case tagScore > 0:
			reason = "tag_affinity"
		case pop > 0:
			reason = windowReason(defaultPriorWindow)
		}
		scoredIDs = append(scoredIDs, it.ID)
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  totalScore,
			opens:  opens,
			reason: reason,
		})
	}
	sortCandidates(cands)

	if !hasDS {
		total = len(cands)
		if len(q.FacetsRequested) > 0 {
			facetCounts = catalog.ComputeFacetCounts(candidatesToItems(cands), q.FacetsRequested)
		}
	}

	var pageCands []scoredCandidate
	if q.Offset < len(cands) {
		end := q.Offset + q.Limit
		if end > len(cands) {
			end = len(cands)
		}
		pageCands = append(pageCands, cands[q.Offset:end]...)
	}
	if hasDS && len(pageCands) < q.Limit && q.Offset+len(pageCands) < total {
		need := q.Limit - len(pageCands)
		bfOffset := 0
		if q.Offset > len(cands) {
			bfOffset = q.Offset - len(cands)
		}
		bfExcl := clampBrowseExcludeIDs(q.ExcludeIDs, scoredIDs, mergedExclIDs)
		if bfItems, berr := r.browseItems(ctx, ds, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         bfExcl,
			Filter:             q.Filter,
			Sort:               recommend.SortNewest,
			Limit:              need,
			Offset:             bfOffset,
		}); berr == nil {
			for _, it := range bfItems {
				pageCands = append(pageCands, scoredCandidate{
					item:   it,
					score:  0,
					reason: "recent",
				})
			}
		}
	}
	ranked := toRankedItems(pageCands, q.Limit)
	return recommend.RecommendResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       ModelAffinity,
		GeneratedAt: now,
	}, nil
}

// Search scores matching active catalog items (or browses filtered active
// catalog items when Query is empty) using ALL Algolia-style facets, explicit
// sort orders, offset pagination, exact totals, facet counts, and ClickHouse
// personal affinity / popularity. Falls back cleanly to Baseline.Search when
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

	// Empty-query browse mode.
	if q.Query == "" {
		if popWin, allTime, isPop := popularitySortWindow(q.Sort); isPop {
			rkRes, rerr := r.Rankings(ctx, scope, recommend.RankingsQuery{
				UserID:             q.UserID,
				AnonymousID:        q.AnonymousID,
				System:             q.System,
				Type:               q.Type,
				Window:             popWin,
				AllTime:            allTime,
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
				Offset:             q.Offset,
				FacetsRequested:    q.FacetsRequested,
			})
			if rerr != nil {
				return recommend.SearchResult{}, rerr
			}
			return recommend.SearchResult{
				RequestID:   rkRes.RequestID,
				Items:       rkRes.Items,
				Total:       rkRes.Total,
				HasMore:     rkRes.HasMore,
				FacetCounts: rkRes.FacetCounts,
				Model:       ModelSearch,
				GeneratedAt: now,
			}, nil
		}

		var exclSeen, exclHidden map[uuid.UUID]struct{}
		if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") {
			subjects, links, lerr := r.resolveActorSubjects(ctx, scope, q.UserID, q.AnonymousID)
			if lerr != nil {
				r.log.Warn("user-intelligence: browse actor link lookup failed; falling back", "scope", scope, "err", lerr)
				return r.fallbackSearch(ctx, scope, q)
			}
			if len(subjects) > 0 {
				from := utcDay(now.Add(-r.affinityWindow))
				to := utcDay(now).AddDate(0, 0, 1)
				exclSeen, exclHidden, err = ch.SubjectExclusions(ctx, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden, MaxExcludedContentIDs)
				if err != nil {
					r.log.Warn("user-intelligence: ClickHouse exclusions query for browse failed; falling back", "scope", scope, "err", err)
					return r.fallbackSearch(ctx, scope, q)
				}
			}
		}

		if ds, ok := r.catalog.(catalog.DiscoveryStore); ok {
			mergedExcl := clampBrowseExcludeIDs(mergeUUIDExclusions(q.ExcludeIDs, q.ExcludeSeen, exclSeen, q.ExcludeHidden, exclHidden))
			br, berr := ds.Browse(ctx, scope, catalog.BrowseQuery{
				System:             q.System,
				Type:               q.Type,
				Tags:               q.Tags,
				Creators:           q.Creators,
				Language:           q.Language,
				AllowedAccessTiers: q.AllowedAccessTiers,
				Country:            q.Country,
				ExcludeIDs:         mergedExcl,
				Filter:             q.Filter,
				Sort:               q.Sort,
				RandomSeed:         q.RandomSeed,
				Limit:              q.Limit,
				Offset:             q.Offset,
				FacetsRequested:    q.FacetsRequested,
			})
			if berr != nil {
				return recommend.SearchResult{}, berr
			}
			reason := sortReason(q.Sort)
			cands := make([]scoredCandidate, len(br.Items))
			for i, it := range br.Items {
				cands[i] = scoredCandidate{item: it, score: 1.0, reason: reason}
			}
			ranked := toRankedItems(cands, q.Limit)
			return recommend.SearchResult{
				RequestID:   newRequestID(),
				Items:       ranked,
				Total:       br.Total,
				HasMore:     q.Offset+len(ranked) < br.Total,
				FacetCounts: br.FacetCounts,
				Model:       ModelSearch,
				GeneratedAt: now,
			}, nil
		}

		allActive, lerr := listAllCatalog(ctx, r.catalog, scope, catalog.ListFilter{
			System:     q.System,
			Type:       q.Type,
			ActiveOnly: true,
			Limit:      catalog.MaxListLimit,
		})
		if lerr != nil {
			return recommend.SearchResult{}, lerr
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
		reason := sortReason(q.Sort)
		cands := make([]scoredCandidate, 0, len(candidates))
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
			cands = append(cands, scoredCandidate{item: it, score: 1.0, reason: reason})
		}
		sortCandidatesByMode(cands, q.Sort, q.RandomSeed)
		total := len(cands)
		ranked := toRankedPage(cands, q.Offset, q.Limit)
		var facetCounts map[string][]recommend.FacetCount
		if len(q.FacetsRequested) > 0 {
			facetCounts = catalog.ComputeFacetCounts(candidatesToItems(cands), q.FacetsRequested)
		}
		return recommend.SearchResult{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       total,
			HasMore:     q.Offset+len(ranked) < total,
			FacetCounts: facetCounts,
			Model:       ModelSearch,
			GeneratedAt: now,
		}, nil
	}

	// Prefer store-native indexed multi-language lexical/fuzzy search when
	// available (e.g. *catalog/postgres.Store) and fuse with ClickHouse
	// personal affinity and popularity via RRF.
	if ls, ok := r.catalog.(catalog.LexicalSearcher); ok {
		candLimit := max((q.Offset+q.Limit)*2, q.Limit*4)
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
				Total:       0,
				HasMore:     false,
				FacetCounts: emptyFacetCounts(q.FacetsRequested),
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
				outcomes, seenSet, hiddenSet, oerr := r.loadOutcomesWithExclusions(ctx, ch, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden)
				if oerr != nil {
					r.log.Warn("user-intelligence: ClickHouse outcomes query for search failed; falling back", "scope", scope, "err", oerr)
					return r.fallbackSearch(ctx, scope, q)
				}
				exclSeen, exclHidden = seenSet, hiddenSet
				if q.ExcludeSeen || q.ExcludeHidden {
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
							Total:       0,
							HasMore:     false,
							FacetCounts: emptyFacetCounts(q.FacetsRequested),
							Model:       ModelSearch,
							GeneratedAt: now,
						}, nil
					}
				}
				if len(outcomes) > 0 {
					var byUUID map[uuid.UUID]catalog.Item
					if idStore, hasID := r.catalog.(catalog.IDLookupStore); hasID {
						var herr error
						byUUID, herr = r.hydrateOutcomeItems(ctx, idStore, scope, q.System, q.Type, outcomes)
						if herr != nil {
							return recommend.SearchResult{}, herr
						}
					} else {
						allActive, aerr := listAllCatalog(ctx, r.catalog, scope, catalog.ListFilter{
							System:     q.System,
							Type:       q.Type,
							ActiveOnly: true,
							Limit:      catalog.MaxListLimit,
						})
						if aerr != nil {
							return recommend.SearchResult{}, aerr
						}
						byUUID = make(map[uuid.UUID]catalog.Item, len(allActive))
						for _, it := range allActive {
							byUUID[activity.ContentUUID(scope, it.Type, it.ID)] = it
						}
					}
					aff = buildClickHouseAffinity(outcomes, byUUID, valTable, r.segment)
				}
			}
		}

		popWin, popAllTime, isPopSort := popularitySortWindow(q.Sort)
		var popByContent map[contentKey]activity.ContentPopularity
		if isPopSort {
			popByContent = r.loadPopularityForWindow(ctx, ch, scope, q.Language, hitItems, valTable, popWin, popAllTime, now)
		} else {
			popByContent = r.loadPopularityPrior(ctx, ch, scope, q.Language, hitItems, valTable, now)
		}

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
			if isPopSort {
				score = sigs[i].pop
			} else {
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
			}
			cands = append(cands, scoredCandidate{
				item:   h.Item,
				score:  score,
				opens:  sigs[i].opens,
				reason: reason,
			})
		}
		sortCandidatesByMode(cands, q.Sort, q.RandomSeed)
		total := len(cands)
		ranked := toRankedPage(cands, q.Offset, q.Limit)
		var facetCounts map[string][]recommend.FacetCount
		if len(q.FacetsRequested) > 0 {
			facetCounts = catalog.ComputeFacetCounts(candidatesToItems(cands), q.FacetsRequested)
		}
		return recommend.SearchResult{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       total,
			HasMore:     q.Offset+len(ranked) < total,
			FacetCounts: facetCounts,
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
			outcomes, seenSet, hiddenSet, oerr := r.loadOutcomesWithExclusions(ctx, ch, scope, subjects, links, from, to, q.ExcludeSeen, q.ExcludeHidden)
			if oerr != nil {
				r.log.Warn("user-intelligence: ClickHouse outcomes query for search failed; falling back", "scope", scope, "err", oerr)
				return r.fallbackSearch(ctx, scope, q)
			}
			exclSeen, exclHidden = seenSet, hiddenSet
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

	popWin, popAllTime, isPopSort := popularitySortWindow(q.Sort)
	var popByContent map[contentKey]activity.ContentPopularity
	if isPopSort {
		if valTable, verr := r.loadValues(ctx, scope); verr == nil {
			popByContent = r.loadPopularityForWindow(ctx, ch, scope, q.Language, candidates, valTable, popWin, popAllTime, now)
		}
	}

	queryLower := strings.ToLower(q.Query)
	tokens := tokenize(q.Query)
	if len(tokens) == 0 {
		tokens = []string{queryLower}
	}

	cands := make([]scoredCandidate, 0)
	for _, it := range candidates {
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
		kwScore := keywordScore(it, queryLower, tokens)
		if kwScore <= 0 {
			continue
		}
		reason := "keyword_match"
		var score float64
		var opens uint64
		if isPopSort {
			if row, ok := popByContent[contentKey{kind: it.Type, id: cid.String()}]; ok && len(row.Score) > 0 {
				score = row.Score[0]
				if len(row.Opens) > 0 {
					opens = row.Opens[0]
				}
			}
		} else {
			tagScore, creatorScore := scoreAffinity(it, aff)
			combinedAff := tagScore + creatorScore
			var boost float64
			if combinedAff > 0 {
				boost = 0.35 * math.Log1p(combinedAff)
				reason = "keyword_affinity"
			} else if combinedAff < 0 {
				boost = -0.20 * math.Log1p(-combinedAff)
			}
			score = kwScore + boost
			if score < 0.01 {
				score = 0.01
			}
		}
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  score,
			opens:  opens,
			reason: reason,
		})
	}
	sortCandidatesByMode(cands, q.Sort, q.RandomSeed)
	total := len(cands)
	ranked := toRankedPage(cands, q.Offset, q.Limit)
	var facetCounts map[string][]recommend.FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidatesToItems(cands), q.FacetsRequested)
	}
	return recommend.SearchResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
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

func (r *Recommender) loadOutcomes(ctx context.Context, ch *Store, scope string, subjects []uuid.UUID, links []activity.Link, from, to time.Time) ([]activity.Outcome, error) {
	out, _, _, err := r.loadOutcomesWithExclusions(ctx, ch, scope, subjects, links, from, to, false, false)
	return out, err
}

func (r *Recommender) loadOutcomesWithExclusions(
	ctx context.Context,
	ch *Store,
	scope string,
	subjects []uuid.UUID,
	links []activity.Link,
	from, to time.Time,
	wantSeen, wantHidden bool,
) ([]activity.Outcome, map[uuid.UUID]struct{}, map[uuid.UUID]struct{}, error) {
	t := r.thresholds
	if r.thresholdsProvider != nil {
		var err error
		t, err = r.thresholdsProvider(ctx, scope)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	return ch.outcomesWithExclusions(ctx, activity.OutcomesQuery{
		Scope:          scope,
		Thresholds:     t,
		KindThresholds: r.kindThresholds,
		Subjects:       subjects,
		Links:          links,
		From:           from,
		To:             to,
	}, wantSeen, wantHidden, MaxExcludedContentIDs)
}

func clampBrowseExcludeIDs(groups ...[]string) []string {
	total := 0
	for _, g := range groups {
		total += len(g)
	}
	if total == 0 {
		return nil
	}
	capHint := total
	if capHint > catalog.MaxBrowseExcludeIDs {
		capHint = catalog.MaxBrowseExcludeIDs
	}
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

func (r *Recommender) browseItems(ctx context.Context, ds catalog.DiscoveryStore, scope string, q catalog.BrowseQuery) ([]catalog.Item, error) {
	if bs, ok := r.catalog.(browseItemsStore); ok {
		return bs.BrowseItems(ctx, scope, q)
	}
	br, err := ds.Browse(ctx, scope, q)
	if err != nil {
		return nil, err
	}
	return br.Items, nil
}

func (r *Recommender) cachedListKinds(ctx context.Context, idStore catalog.IDLookupStore, scope, system string, now time.Time) ([]string, error) {
	if r.cacheTTL <= 0 {
		return idStore.ListKinds(ctx, scope, system)
	}
	key := scope + "\x00" + system
	r.kindsMu.RLock()
	if ent, ok := r.kindsCache[key]; ok && now.Before(ent.expiresAt) {
		out := slices.Clone(ent.kinds)
		r.kindsMu.RUnlock()
		return out, nil
	}
	r.kindsMu.RUnlock()

	v, err, _ := r.kindsSF.Do(key, func() (any, error) {
		r.kindsMu.RLock()
		if ent, ok := r.kindsCache[key]; ok && now.Before(ent.expiresAt) {
			out := slices.Clone(ent.kinds)
			r.kindsMu.RUnlock()
			return out, nil
		}
		r.kindsMu.RUnlock()

		ks, kerr := idStore.ListKinds(ctx, scope, system)
		if kerr != nil {
			return nil, kerr
		}
		stored := slices.Clone(ks)
		r.kindsMu.Lock()
		if len(r.kindsCache) >= maxCacheEntries {
			for ck, cv := range r.kindsCache {
				if !now.Before(cv.expiresAt) {
					delete(r.kindsCache, ck)
				}
			}
			if len(r.kindsCache) >= maxCacheEntries {
				clear(r.kindsCache)
			}
		}
		r.kindsCache[key] = cachedKindsEntry{kinds: stored, expiresAt: now.Add(r.cacheTTL)}
		r.kindsMu.Unlock()
		return slices.Clone(stored), nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]string), nil
}

func popularityCacheKey(scope string, q activity.PopularityQuery) string {
	var b strings.Builder
	b.Grow(128)
	b.WriteString(scope)
	b.WriteByte(0)
	b.WriteString(q.Domain)
	b.WriteByte(0)
	b.WriteString(q.Language)
	b.WriteByte(0)
	if q.AllTime {
		b.WriteString("all")
	} else {
		for i, w := range q.Windows {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(w.UTC().Format(time.DateOnly))
		}
	}
	b.WriteByte(0)
	if !q.Until.IsZero() {
		b.WriteString(q.Until.UTC().Format(time.DateOnly))
	}
	b.WriteByte(0)
	b.WriteString(strconv.FormatFloat(q.Strong, 'g', -1, 64))
	b.WriteByte(0)
	kinds := make([]string, 0, len(q.Quality))
	for k := range q.Quality {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, k := range kinds {
		b.WriteString(k)
		b.WriteByte('=')
		outcomes := make([]string, 0, len(q.Quality[k]))
		for o := range q.Quality[k] {
			outcomes = append(outcomes, o)
		}
		sort.Strings(outcomes)
		for _, o := range outcomes {
			b.WriteString(o)
			b.WriteByte(':')
			b.WriteString(strconv.FormatFloat(q.Quality[k][o], 'g', -1, 64))
			b.WriteByte(',')
		}
		b.WriteByte(';')
	}
	if len(q.Gated) > 0 {
		b.WriteByte(0)
		for _, g := range q.Gated {
			b.WriteString(g.ContentID)
			b.WriteByte(':')
			b.WriteString(g.From.UTC().Format(time.DateOnly))
			b.WriteByte('-')
			b.WriteString(g.Until.UTC().Format(time.DateOnly))
			b.WriteByte(':')
			b.WriteString(strings.Join(g.Tiers, ","))
			b.WriteByte(';')
		}
	}
	return b.String()
}

func (r *Recommender) cachedPopularity(ctx context.Context, ch *Store, scope string, q activity.PopularityQuery, now time.Time) ([]activity.ContentPopularity, error) {
	if r.cacheTTL <= 0 {
		return ch.Popularity(ctx, scope, q)
	}
	key := popularityCacheKey(scope, q)
	r.popMu.RLock()
	if ent, ok := r.popCache[key]; ok && now.Before(ent.expiresAt) {
		rows := ent.rows
		r.popMu.RUnlock()
		return rows, nil
	}
	r.popMu.RUnlock()

	v, err, _ := r.popSF.Do(key, func() (any, error) {
		r.popMu.RLock()
		if ent, ok := r.popCache[key]; ok && now.Before(ent.expiresAt) {
			rows := ent.rows
			r.popMu.RUnlock()
			return rows, nil
		}
		r.popMu.RUnlock()

		rows, perr := ch.Popularity(ctx, scope, q)
		if perr != nil {
			return nil, perr
		}
		r.popMu.Lock()
		if len(r.popCache) >= maxCacheEntries {
			for ck, cv := range r.popCache {
				if !now.Before(cv.expiresAt) {
					delete(r.popCache, ck)
				}
			}
			if len(r.popCache) >= maxCacheEntries {
				clear(r.popCache)
			}
		}
		r.popCache[key] = cachedPopularityEntry{rows: rows, expiresAt: now.Add(r.cacheTTL)}
		r.popMu.Unlock()
		return rows, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]activity.ContentPopularity), nil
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

func (r *Recommender) rankingsBounds(q recommend.RankingsQuery, now time.Time) (from, until time.Time, allTime, trending bool, popReason string) {
	switch {
	case q.AllTime:
		return time.Time{}, time.Time{}, true, false, "popular_all_time"
	case q.From != nil:
		fromDay := utcDay(*q.From)
		var untilDay time.Time
		if q.To != nil {
			toUTC := q.To.UTC()
			untilDay = utcDay(toUTC)
			if !toUTC.Equal(untilDay) || !untilDay.After(fromDay) {
				untilDay = untilDay.AddDate(0, 0, 1)
			}
		} else {
			untilDay = utcDay(now).AddDate(0, 0, 1)
		}
		return fromDay, untilDay, false, false, "popular_range"
	default:
		f, u, tr := r.windowBounds(q.Window, now)
		return f, u, false, tr, windowReason(q.Window)
	}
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
		if userLinksFn := r.getUserLinks(); userLinksFn != nil {
			userLinks, err := userLinksFn(ctx, scope, userID)
			if err != nil {
				return nil, nil, err
			}
			for _, l := range userLinks {
				if l.Account == acct && l.Anonymous != uuid.Nil {
					addSubject(l.Anonymous)
					links = append(links, l)
				}
			}
		} else if r.links != nil {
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
		Offset:             q.Offset,
		FacetsRequested:    q.FacetsRequested,
	})
	if err == nil && popRes.Model == ModelPopularity && (len(popRes.Items) > 0 || popRes.Total > 0 || q.ExcludeSeen || q.ExcludeHidden) {
		return recommend.RecommendResult{
			RequestID:   popRes.RequestID,
			Items:       popRes.Items,
			Total:       popRes.Total,
			HasMore:     popRes.HasMore,
			FacetCounts: popRes.FacetCounts,
			Model:       ModelAffinity,
			GeneratedAt: now,
		}, nil
	}
	return r.fallbackRecommend(ctx, scope, q)
}

func (r *Recommender) loadPopularityPrior(ctx context.Context, ch *Store, scope, language string, items []catalog.Item, valTable activity.Table, now time.Time) map[contentKey]activity.ContentPopularity {
	return r.loadPopularityForWindow(ctx, ch, scope, language, items, valTable, defaultPriorWindow, false, now)
}

func (r *Recommender) loadPopularityForWindow(ctx context.Context, ch *Store, scope, language string, items []catalog.Item, valTable activity.Table, window time.Duration, allTime bool, now time.Time) map[contentKey]activity.ContentPopularity {
	quality := qualityForItems(items, valTable, r.segment)
	if len(quality) == 0 {
		return nil
	}
	return r.queryPopularityMap(ctx, ch, scope, language, quality, window, allTime, now)
}

func (r *Recommender) loadPopularityPriorForKinds(ctx context.Context, ch *Store, scope, language string, kinds []string, valTable activity.Table, now time.Time) map[contentKey]activity.ContentPopularity {
	quality := qualityForKinds(kinds, valTable, r.segment)
	if len(quality) == 0 {
		return nil
	}
	return r.queryPopularityMap(ctx, ch, scope, language, quality, defaultPriorWindow, false, now)
}

func (r *Recommender) queryPopularityMap(ctx context.Context, ch *Store, scope, language string, quality map[string]map[string]float64, window time.Duration, allTime bool, now time.Time) map[contentKey]activity.ContentPopularity {
	var from, until time.Time
	if !allTime {
		from, until, _ = r.windowBounds(window, now)
	}
	var gated []activity.GatedDays
	if r.gatedDays != nil {
		if g, err := r.gatedDays(ctx, scope, language, from, until); err == nil {
			gated = g
		}
	}
	popQ := activity.PopularityQuery{
		Domain:   r.domain,
		Language: language,
		AllTime:  allTime,
		Quality:  quality,
		Strong:   defaultStrongThreshold,
		Gated:    gated,
	}
	if !allTime {
		popQ.Windows = []time.Time{from}
		popQ.Until = until
	}
	rows, err := r.cachedPopularity(ctx, ch, scope, popQ, now)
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

func (r *Recommender) fallbackSimilar(ctx context.Context, scope string, q recommend.SimilarQuery) (recommend.SimilarResult, error) {
	if r.fallback == nil {
		return recommend.SimilarResult{}, ErrDown
	}
	return r.fallback.Similar(ctx, scope, q)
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

type catalogItemKey struct {
	system string
	kind   string
	id     string
}

func qualityForKinds(kinds []string, values activity.Table, segment func(string) string) map[string]map[string]float64 {
	quality := make(map[string]map[string]float64, len(kinds))
	for _, k := range kinds {
		if k == "" {
			continue
		}
		if _, exists := quality[k]; !exists {
			quality[k] = values.Segment(segment(k))
		}
	}
	return quality
}

func hydrateByIDs(ctx context.Context, idStore catalog.IDLookupStore, scope string, ids []string, filter catalog.ListFilter) ([]catalog.Item, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	out := make([]catalog.Item, 0, min(len(ids), catalog.MaxListByIDs))
	for start := 0; start < len(ids); start += catalog.MaxListByIDs {
		end := start + catalog.MaxListByIDs
		if end > len(ids) {
			end = len(ids)
		}
		chunk, err := idStore.ListByIDs(ctx, scope, ids[start:end], filter)
		if err != nil {
			return nil, err
		}
		out = append(out, chunk...)
	}
	return out, nil
}

func (r *Recommender) hydrateOutcomeItems(ctx context.Context, idStore catalog.IDLookupStore, scope, system, itemType string, outcomes []activity.Outcome) (map[uuid.UUID]catalog.Item, error) {
	seen := make(map[string]struct{}, len(outcomes))
	ids := make([]string, 0, len(outcomes))
	for _, o := range outcomes {
		if o.ContentID == uuid.Nil {
			continue
		}
		s := o.ContentID.String()
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		ids = append(ids, s)
		if len(ids) >= catalog.MaxListByIDs {
			break
		}
	}
	items, err := hydrateByIDs(ctx, idStore, scope, ids, catalog.ListFilter{
		System:     system,
		Type:       itemType,
		ActiveOnly: false,
	})
	if err != nil {
		return nil, err
	}
	byUUID := make(map[uuid.UUID]catalog.Item, len(items))
	for _, it := range items {
		byUUID[activity.ContentUUID(scope, it.Type, it.ID)] = it
	}
	return byUUID, nil
}

func emptyFacetCounts(requested []string) map[string][]recommend.FacetCount {
	if len(requested) == 0 {
		return nil
	}
	out := make(map[string][]recommend.FacetCount, len(requested))
	for _, k := range requested {
		out[k] = []recommend.FacetCount{}
	}
	return out
}

func candidatesToItems(cands []scoredCandidate) []catalog.Item {
	items := make([]catalog.Item, len(cands))
	for i, c := range cands {
		items[i] = c.item
	}
	return items
}

func toRankedPage(cands []scoredCandidate, offset, limit int) []recommend.RankedItem {
	if offset >= len(cands) {
		return []recommend.RankedItem{}
	}
	end := offset + limit
	if end > len(cands) {
		end = len(cands)
	}
	return toRankedItems(cands[offset:end], limit)
}

func mergeUUIDExclusions(base []string, includeSeen bool, seen map[uuid.UUID]struct{}, includeHidden bool, hidden map[uuid.UUID]struct{}) []string {
	total := len(base)
	if includeSeen {
		total += len(seen)
	}
	if includeHidden {
		total += len(hidden)
	}
	if total == 0 {
		return nil
	}
	dedup := make(map[string]struct{}, total)
	out := make([]string, 0, total)
	add := func(id string) {
		if id == "" {
			return
		}
		if _, dup := dedup[id]; dup {
			return
		}
		dedup[id] = struct{}{}
		out = append(out, id)
	}
	for _, id := range base {
		add(id)
	}
	if includeSeen {
		for id := range seen {
			add(id.String())
		}
	}
	if includeHidden {
		for id := range hidden {
			add(id.String())
		}
	}
	return out
}

func appendUUIDSet(base []string, extra map[uuid.UUID]struct{}) []string {
	if len(extra) == 0 {
		return base
	}
	dedup := make(map[string]struct{}, len(base)+len(extra))
	out := make([]string, 0, len(base)+len(extra))
	for _, id := range base {
		if id == "" {
			continue
		}
		if _, dup := dedup[id]; dup {
			continue
		}
		dedup[id] = struct{}{}
		out = append(out, id)
	}
	for id := range extra {
		s := id.String()
		if _, dup := dedup[s]; dup {
			continue
		}
		dedup[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func topPositiveKeys(weights map[string]float64, limit int) []string {
	if len(weights) == 0 || limit <= 0 {
		return nil
	}
	type kv struct {
		k string
		w float64
	}
	var pos []kv
	for k, w := range weights {
		if w > 0 {
			pos = append(pos, kv{k: k, w: w})
		}
	}
	if len(pos) == 0 {
		return nil
	}
	sort.Slice(pos, func(i, j int) bool {
		if pos[i].w != pos[j].w {
			return pos[i].w > pos[j].w
		}
		return pos[i].k < pos[j].k
	})
	if len(pos) > limit {
		pos = pos[:limit]
	}
	out := make([]string, len(pos))
	for i, e := range pos {
		out[i] = e.k
	}
	return out
}

func popularitySortWindow(sortMode string) (window time.Duration, allTime bool, ok bool) {
	switch sortMode {
	case recommend.SortPopular, recommend.SortPopularWeek:
		return 7 * 24 * time.Hour, false, true
	case recommend.SortPopularDay:
		return 24 * time.Hour, false, true
	case recommend.SortPopularMonth:
		return 30 * 24 * time.Hour, false, true
	case recommend.SortPopularAll:
		return 0, true, true
	default:
		return 0, false, false
	}
}

func sortReason(sortMode string) string {
	switch sortMode {
	case recommend.SortNewest:
		return "newest"
	case recommend.SortOldest:
		return "oldest"
	case recommend.SortTitle:
		return "title"
	case recommend.SortRandom:
		return "random"
	default:
		if strings.HasPrefix(sortMode, "numeric:") {
			return "numeric"
		}
		return "browse"
	}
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
	case "", recommend.SortRelevance, recommend.SortPopular, recommend.SortPopularDay, recommend.SortPopularWeek, recommend.SortPopularMonth, recommend.SortPopularAll:
		sortCandidates(cands)
	case recommend.SortNewest:
		sort.Slice(cands, func(i, j int) bool {
			return comparePublishedDescTieBreak(cands[i].item, cands[j].item)
		})
	case recommend.SortOldest:
		sort.Slice(cands, func(i, j int) bool {
			ai, aj := cands[i].item, cands[j].item
			if (ai.PublishedAt != nil) != (aj.PublishedAt != nil) {
				return ai.PublishedAt != nil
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
	case recommend.SortTitle:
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
	case recommend.SortRandom:
		if randomSeed != "" {
			hashes := make([]string, len(cands))
			for i, c := range cands {
				sum := md5.Sum([]byte(randomSeed + ":" + c.item.System + ":" + c.item.Type + ":" + c.item.ID))
				hashes[i] = hex.EncodeToString(sum[:])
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
		if key, desc, ok := recommend.ParseNumericSort(sortMode); ok {
			sort.Slice(cands, func(i, j int) bool {
				vi, oki := numericFacetValue(cands[i].item, key)
				vj, okj := numericFacetValue(cands[j].item, key)
				if oki != okj {
					return oki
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
