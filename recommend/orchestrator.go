package recommend

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/catalog"
	"golang.org/x/sync/errgroup"
)

// ModelNames identifies the model strings stamped into Result.Model for each
// discovery endpoint.
type ModelNames struct {
	Popularity string
	Affinity   string
	Search     string
	Similar    string
}

// PopularityRequest requests popularity scores for a time window, calendar
// range, or all-time over a set of active catalog kinds.
type PopularityRequest struct {
	Scope    string
	System   string
	Type     string
	Kinds    []string
	Language string
	Window   time.Duration
	AllTime  bool
	From     *time.Time
	To       *time.Time
	Now      time.Time
	ForPrior bool
}

// PopularityEntry is one scored item returned by SignalProvider.Popularity.
type PopularityEntry struct {
	System string // optional; empty matches any system
	Type   string
	ID     string // catalog Item.ID (or ClickHouse content UUID string)
	Score  float64
	Opens  uint64
}

// PopularityData holds popularity scores and lookup hooks returned by
// SignalProvider.Popularity.
type PopularityData struct {
	Entries       []PopularityEntry
	Reason        string
	RequireWarm   bool
	HydrateTarget int
	Lookup        func(it catalog.Item) (score float64, opens uint64, ok bool)
	AdjustScore   func(it catalog.Item, raw float64) float64
}

// ActorRequest requests personal affinity and/or seen/hidden exclusions for an
// actor (UserID and/or AnonymousID).
type ActorRequest struct {
	Scope           string
	UserID          string
	AnonymousID     string
	System          string
	Type            string
	NeedAffinity    bool
	ExcludeSeen     bool
	ExcludeHidden   bool
	ExcludeNegative bool
	Now             time.Time
}

// ActorSignals holds resolved personal affinity weights and exclusion checks.
type ActorSignals struct {
	HasHistory bool
	Tags       map[string]float64
	Creators   map[string]float64
	ExcludeIDs []string
	IsExcluded func(it catalog.Item) bool
}

// CoEngagedItem is one co-engaged candidate returned by
// SignalProvider.CoEngagement.
type CoEngagedItem struct {
	Type      string
	ID        string
	CoReaders uint64
}

// CoEngagementData holds item-to-item co-engagement signals for Similar.
type CoEngagementData struct {
	Items  []CoEngagedItem
	Lookup func(it catalog.Item) uint64
}

// SignalProvider supplies behavioral signals (popularity, actor affinity &
// exclusions, and optional co-engagement) to the shared discovery Orchestrator.
// Baseline (PostgreSQL behavior) and ClickHouse each implement SignalProvider
// while sharing one candidate-gathering, filtering, RRF, sorting, pagination,
// and facet-counting implementation in Orchestrator.
type SignalProvider interface {
	Available() bool
	Models() ModelNames
	PriorWindow() time.Duration
	Popularity(ctx context.Context, req PopularityRequest) (PopularityData, error)
	ActorSignals(ctx context.Context, req ActorRequest) (ActorSignals, error)
	CoEngagement(ctx context.Context, scope string, seed catalog.Item, now time.Time) (CoEngagementData, error)
}

// OrchestratorConfig configures NewOrchestrator.
type OrchestratorConfig struct {
	Catalog       catalog.Store
	Provider      SignalProvider
	Fallback      Engine
	FallbackErr   error // returned when Fallback == nil and signal provider is unavailable
	Now           func() time.Time
	KindsCacheTTL time.Duration
}

type browseItemsStore interface {
	BrowseItems(ctx context.Context, scope string, q catalog.BrowseQuery) ([]catalog.Item, error)
}

// Orchestrator implements Engine by combining any catalog.Store with a
// pluggable SignalProvider and optional fallback Engine.
type Orchestrator struct {
	catalog       catalog.Store
	provider      SignalProvider
	fallback      Engine
	fallbackErr   error
	now           func() time.Time
	kindsCacheTTL time.Duration
	kindsCache    *TTLCache[string, []string]
}

var _ Engine = (*Orchestrator)(nil)

// NewOrchestrator constructs a unified discovery Engine over cfg.Catalog and
// cfg.Provider.
func NewOrchestrator(cfg OrchestratorConfig) *Orchestrator {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	fbErr := cfg.FallbackErr
	if fbErr == nil {
		fbErr = ErrSignalUnavailable
	}
	return &Orchestrator{
		catalog:       cfg.Catalog,
		provider:      cfg.Provider,
		fallback:      cfg.Fallback,
		fallbackErr:   fbErr,
		now:           now,
		kindsCacheTTL: cfg.KindsCacheTTL,
		kindsCache:    NewTTLCache[string, []string](256),
	}
}

// CachedListKinds returns active catalog kinds for (scope, system), cached for
// KindsCacheTTL when > 0.
func (o *Orchestrator) CachedListKinds(ctx context.Context, scope, system string, now time.Time) ([]string, error) {
	if o.kindsCacheTTL <= 0 || o.kindsCache == nil {
		return o.catalog.ListKinds(ctx, scope, system)
	}
	key := scope + "\x00" + system
	ks, err := o.kindsCache.GetOrLoad(key, key, scope, o.kindsCacheTTL, now, func() ([]string, error) {
		got, err := o.catalog.ListKinds(ctx, scope, system)
		if err != nil {
			return nil, err
		}
		return slices.Clone(got), nil
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(ks), nil
}

func (o *Orchestrator) resolveKinds(ctx context.Context, scope, system, itemType string, now time.Time) ([]string, error) {
	if itemType != "" {
		return []string{itemType}, nil
	}
	return o.CachedListKinds(ctx, scope, system, now)
}

func (o *Orchestrator) browseItems(ctx context.Context, scope string, q catalog.BrowseQuery) ([]catalog.Item, error) {
	if bs, ok := o.catalog.(browseItemsStore); ok {
		return bs.BrowseItems(ctx, scope, q)
	}
	q.NoCount = true
	q.FacetsRequested = nil
	br, err := o.catalog.Browse(ctx, scope, q)
	if err != nil {
		return nil, err
	}
	return br.Items, nil
}

func (o *Orchestrator) fallbackRankings(ctx context.Context, scope string, q RankingsQuery) (RankingsResult, error) {
	if o.fallback == nil {
		return RankingsResult{}, o.fallbackErr
	}
	return o.fallback.Rankings(ctx, scope, q)
}

func (o *Orchestrator) fallbackRecommend(ctx context.Context, scope string, q RecommendQuery) (RecommendResult, error) {
	if o.fallback == nil {
		return RecommendResult{}, o.fallbackErr
	}
	return o.fallback.Recommend(ctx, scope, q)
}

func (o *Orchestrator) fallbackSearch(ctx context.Context, scope string, q SearchQuery) (SearchResult, error) {
	if o.fallback == nil {
		return SearchResult{}, o.fallbackErr
	}
	return o.fallback.Search(ctx, scope, q)
}

func (o *Orchestrator) fallbackSimilar(ctx context.Context, scope string, q SimilarQuery) (SimilarResult, error) {
	if o.fallback == nil {
		return SimilarResult{}, o.fallbackErr
	}
	return o.fallback.Similar(ctx, scope, q)
}

// Rankings ranks active catalog items by popularity signals within Window,
// [From, To), or AllTime using bounded ListByIDs hydration and DiscoveryStore
// counts/facets (zero full-catalog RAM scan).
func (o *Orchestrator) Rankings(ctx context.Context, scope string, q RankingsQuery) (RankingsResult, error) {
	if o.catalog == nil {
		return RankingsResult{}, fmt.Errorf("%w: catalog store is required", ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return RankingsResult{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	q, err = ValidateRankingsQuery(q)
	if err != nil {
		return RankingsResult{}, err
	}
	if !o.provider.Available() {
		return o.fallbackRankings(ctx, scope, q)
	}

	now := o.now().UTC().Truncate(time.Microsecond)
	models := o.provider.Models()
	base := q.Base()

	kinds, err := o.resolveKinds(ctx, scope, q.System, q.Type, now)
	if err != nil {
		return RankingsResult{}, err
	}
	if len(kinds) == 0 {
		return Result{
			RequestID:   newRequestID(),
			Items:       []RankedItem{},
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyFacetCounts(q.FacetsRequested),
			Model:       models.Popularity,
			GeneratedAt: now,
		}, nil
	}

	var (
		popData  PopularityData
		actorSig ActorSignals
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var perr error
		popData, perr = o.provider.Popularity(gctx, PopularityRequest{
			Scope:    scope,
			System:   q.System,
			Type:     q.Type,
			Kinds:    kinds,
			Language: q.Language,
			Window:   q.Window,
			AllTime:  q.AllTime,
			From:     q.From,
			To:       q.To,
			Now:      now,
		})
		return perr
	})
	if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") {
		g.Go(func() error {
			var aerr error
			actorSig, aerr = o.provider.ActorSignals(gctx, ActorRequest{
				Scope:         scope,
				UserID:        q.UserID,
				AnonymousID:   q.AnonymousID,
				System:        q.System,
				Type:          q.Type,
				NeedAffinity:  false,
				ExcludeSeen:   q.ExcludeSeen,
				ExcludeHidden: q.ExcludeHidden,
				Now:           now,
			})
			return aerr
		})
	}
	if err := g.Wait(); err != nil {
		if errors.Is(err, ErrSignalUnavailable) {
			return o.fallbackRankings(ctx, scope, q)
		}
		return RankingsResult{}, err
	}

	mergedExcl := clampBrowseExcludeIDs(q.ExcludeIDs, actorSig.ExcludeIDs)
	excludeSet := toSet(q.ExcludeIDs)

	// Filter warm popularity entries and sort descending for bounded chunk hydration.
	warmPop := make([]PopularityEntry, 0, len(popData.Entries))
	for _, e := range popData.Entries {
		if e.Opens == 0 && e.Score <= 0 {
			continue
		}
		if _, ex := excludeSet[e.ID]; ex {
			continue
		}
		warmPop = append(warmPop, e)
	}

	if len(warmPop) == 0 {
		if popData.RequireWarm {
			return o.fallbackRankings(ctx, scope, q)
		}
		br, berr := o.catalog.Browse(ctx, scope, base.browseQuery(mergedExcl, SortNewest, "", q.Limit, q.Offset, q.FacetsRequested, false))
		if berr != nil {
			return RankingsResult{}, berr
		}
		cands := make([]scoredCandidate, len(br.Items))
		for i, it := range br.Items {
			cands[i] = scoredCandidate{item: it, score: 0, reason: "recent"}
		}
		ranked := toRankedItems(cands, q.Limit)
		return Result{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       br.Total,
			HasMore:     q.Offset+len(ranked) < br.Total,
			FacetCounts: br.FacetCounts,
			Model:       models.Popularity,
			GeneratedAt: now,
		}, nil
	}

	sort.Slice(warmPop, func(i, j int) bool {
		if warmPop[i].Score != warmPop[j].Score {
			return warmPop[i].Score > warmPop[j].Score
		}
		if warmPop[i].Opens != warmPop[j].Opens {
			return warmPop[i].Opens > warmPop[j].Opens
		}
		return warmPop[i].ID < warmPop[j].ID
	})

	lookupPop := popData.Lookup
	if lookupPop == nil {
		lookupPop = defaultPopularityLookup(warmPop)
	}
	hydrateTarget := popData.HydrateTarget
	if hydrateTarget <= 0 {
		if popData.AdjustScore != nil {
			hydrateTarget = max((q.Offset+q.Limit)*4, 1000)
		} else {
			hydrateTarget = q.Offset + q.Limit + 200
		}
	}

	var (
		total       int
		facetCounts map[string][]FacetCount
		warmCands   []scoredCandidate
		warmIDs     []string
	)
	g2, g2ctx := errgroup.WithContext(ctx)
	g2.Go(func() error {
		var cerr error
		total, facetCounts, cerr = o.catalog.CountAndFacets(g2ctx, scope, base.browseQuery(mergedExcl, "", "", 0, 0, q.FacetsRequested, false))
		return cerr
	})
	g2.Go(func() error {
		lf := base.listFilter(true, 0)
		seenHydrated := make(map[itemKey]struct{}, min(len(warmPop), hydrateTarget))
		warmCands = make([]scoredCandidate, 0, min(len(warmPop), hydrateTarget))
		warmIDs = make([]string, 0, min(len(warmPop), hydrateTarget))
		popReason := popData.Reason
		if popReason == "" {
			popReason = windowReason(q.Window)
		}

		for start := 0; start < len(warmPop); start += catalog.MaxListByIDs {
			end := min(start+catalog.MaxListByIDs, len(warmPop))
			chunkIDs := make([]string, 0, end-start)
			for _, e := range warmPop[start:end] {
				chunkIDs = append(chunkIDs, e.ID)
			}
			items, lerr := o.catalog.ListByIDs(g2ctx, scope, chunkIDs, lf)
			if lerr != nil {
				return lerr
			}
			for _, it := range items {
				ik := keyForItem(it)
				if _, dup := seenHydrated[ik]; dup {
					continue
				}
				if _, ex := excludeSet[it.ID]; ex {
					continue
				}
				if actorSig.IsExcluded != nil && actorSig.IsExcluded(it) {
					continue
				}
				sc, opens, ok := lookupPop(it)
				if !ok || (opens == 0 && sc <= 0) {
					continue
				}
				if popData.AdjustScore != nil {
					sc = popData.AdjustScore(it, sc)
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
		return nil
	})
	if err := g2.Wait(); err != nil {
		return RankingsResult{}, err
	}

	if total == 0 {
		if len(warmCands) == 0 && popData.RequireWarm {
			return o.fallbackRankings(ctx, scope, q)
		}
		return Result{
			RequestID:   newRequestID(),
			Items:       []RankedItem{},
			Total:       0,
			HasMore:     false,
			FacetCounts: facetCounts,
			Model:       models.Popularity,
			GeneratedAt: now,
		}, nil
	}
	if len(warmCands) == 0 && popData.RequireWarm {
		return o.fallbackRankings(ctx, scope, q)
	}

	sortCandidates(warmCands)

	var pageCands []scoredCandidate
	if q.Offset < len(warmCands) {
		end := min(q.Offset+q.Limit, len(warmCands))
		pageCands = append(pageCands, warmCands[q.Offset:end]...)
	}
	if len(pageCands) < q.Limit && q.Offset+len(pageCands) < total {
		need := q.Limit - len(pageCands)
		bfOffset := max(q.Offset-len(warmCands), 0)
		bfExcl := clampBrowseExcludeIDs(q.ExcludeIDs, warmIDs, mergedExcl)
		bfItems, berr := o.browseItems(ctx, scope, base.browseQuery(bfExcl, SortNewest, "", need, bfOffset, nil, true))
		if berr != nil {
			return RankingsResult{}, berr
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
	return Result{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       models.Popularity,
		GeneratedAt: now,
	}, nil
}

// Recommend scores bounded indexed candidates using personal tag/creator
// affinity plus a popularity prior, using single-round-trip UNION ALL candidate
// gathering when supported and falling back cleanly to popularity on cold start.
func (o *Orchestrator) Recommend(ctx context.Context, scope string, q RecommendQuery) (RecommendResult, error) {
	if o.catalog == nil {
		return RecommendResult{}, fmt.Errorf("%w: catalog store is required", ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return RecommendResult{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	q, err = ValidateRecommendQuery(q)
	if err != nil {
		return RecommendResult{}, err
	}
	if !o.provider.Available() {
		return o.fallbackRecommend(ctx, scope, q)
	}

	now := o.now().UTC().Truncate(time.Microsecond)
	models := o.provider.Models()
	priorWin := o.provider.PriorWindow()

	if q.UserID == "" && q.AnonymousID == "" {
		return o.coldStartRecommend(ctx, scope, q, now)
	}

	// Fetch actor signals and popularity prior in parallel.
	var (
		actorSig ActorSignals
		popData  PopularityData
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var aerr error
		actorSig, aerr = o.provider.ActorSignals(gctx, ActorRequest{
			Scope:           scope,
			UserID:          q.UserID,
			AnonymousID:     q.AnonymousID,
			System:          q.System,
			Type:            q.Type,
			NeedAffinity:    true,
			ExcludeSeen:     q.ExcludeSeen,
			ExcludeHidden:   q.ExcludeHidden,
			ExcludeNegative: true,
			Now:             now,
		})
		return aerr
	})
	g.Go(func() error {
		kinds, kerr := o.resolveKinds(gctx, scope, q.System, q.Type, now)
		if kerr != nil || len(kinds) == 0 {
			return nil
		}
		if pd, perr := o.provider.Popularity(gctx, PopularityRequest{
			Scope:    scope,
			System:   q.System,
			Type:     q.Type,
			Kinds:    kinds,
			Language: q.Language,
			Window:   priorWin,
			Now:      now,
			ForPrior: true,
		}); perr == nil {
			popData = pd
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		if errors.Is(err, ErrSignalUnavailable) {
			return o.fallbackRecommend(ctx, scope, q)
		}
		return RecommendResult{}, err
	}

	if !actorSig.HasHistory {
		return o.coldStartRecommend(ctx, scope, q, now)
	}

	base := q.Base()
	mergedExcl := clampBrowseExcludeIDs(q.ExcludeIDs, actorSig.ExcludeIDs)

	// Prepare top popularity IDs for candidate branch.
	var topPopIDs []string
	if len(popData.Entries) > 0 {
		sortedPop := slices.Clone(popData.Entries)
		sort.Slice(sortedPop, func(i, j int) bool {
			if sortedPop[i].Score != sortedPop[j].Score {
				return sortedPop[i].Score > sortedPop[j].Score
			}
			return sortedPop[i].ID < sortedPop[j].ID
		})
		popCap := min(max(q.Offset+q.Limit+200, 300), catalog.MaxListByIDs)
		if len(sortedPop) > popCap {
			sortedPop = sortedPop[:popCap]
		}
		topPopIDs = make([]string, len(sortedPop))
		for i, e := range sortedPop {
			topPopIDs[i] = e.ID
		}
	}

	// Run CountAndFacets and single-RTT GatherCandidates (UNION ALL) in parallel.
	var (
		total       int
		facetCounts map[string][]FacetCount
		candidates  []catalog.Item
	)
	g2, g2ctx := errgroup.WithContext(ctx)
	g2.Go(func() error {
		var cerr error
		total, facetCounts, cerr = o.catalog.CountAndFacets(g2ctx, scope, base.browseQuery(mergedExcl, "", "", 0, 0, q.FacetsRequested, false))
		return cerr
	})
	g2.Go(func() error {
		var gerr error
		candidates, gerr = o.gatherRecommendCandidates(g2ctx, scope, base, actorSig, topPopIDs, mergedExcl)
		return gerr
	})
	if err := g2.Wait(); err != nil {
		return RecommendResult{}, err
	}
	if total == 0 {
		return Result{
			RequestID:   newRequestID(),
			Items:       []RankedItem{},
			Total:       0,
			HasMore:     false,
			FacetCounts: facetCounts,
			Model:       models.Affinity,
			GeneratedAt: now,
		}, nil
	}

	lookupPop := popData.Lookup
	if lookupPop == nil {
		lookupPop = defaultPopularityLookup(popData.Entries)
	}
	excludeSet := toSet(q.ExcludeIDs)
	priorReason := windowReason(priorWin)

	cands := make([]scoredCandidate, 0, len(candidates))
	scoredIDs := make([]string, 0, len(candidates))
	for _, it := range candidates {
		if !it.Active {
			continue
		}
		if _, ex := excludeSet[it.ID]; ex {
			continue
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(it) {
			continue
		}
		if actorSig.IsExcluded != nil && actorSig.IsExcluded(it) {
			continue
		}
		tagScore, creatorScore := scoreAffinity(it, actorSig.Tags, actorSig.Creators)
		pop, opens, _ := lookupPop(it)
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
			reason = priorReason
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

	var pageCands []scoredCandidate
	if q.Offset < len(cands) {
		end := min(q.Offset+q.Limit, len(cands))
		pageCands = append(pageCands, cands[q.Offset:end]...)
	}
	if len(pageCands) < q.Limit && q.Offset+len(pageCands) < total {
		need := q.Limit - len(pageCands)
		bfOffset := max(q.Offset-len(cands), 0)
		bfExcl := clampBrowseExcludeIDs(q.ExcludeIDs, scoredIDs, mergedExcl)
		if bfItems, berr := o.browseItems(ctx, scope, base.browseQuery(bfExcl, SortNewest, "", need, bfOffset, nil, true)); berr == nil {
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
	return Result{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       models.Affinity,
		GeneratedAt: now,
	}, nil
}

func (o *Orchestrator) coldStartRecommend(ctx context.Context, scope string, q RecommendQuery, now time.Time) (RecommendResult, error) {
	models := o.provider.Models()
	rkQ := RankingsQuery{Window: o.provider.PriorWindow()}
	rkQ.setBase(q.Base())
	popRes, err := o.Rankings(ctx, scope, rkQ)
	if err == nil && (o.fallback == nil || (popRes.Model == models.Popularity && (len(popRes.Items) > 0 || popRes.Total > 0 || q.ExcludeSeen || q.ExcludeHidden))) {
		return Result{
			RequestID:   popRes.RequestID,
			Items:       popRes.Items,
			Total:       popRes.Total,
			HasMore:     popRes.HasMore,
			FacetCounts: popRes.FacetCounts,
			Model:       models.Affinity,
			GeneratedAt: now,
		}, nil
	}
	return o.fallbackRecommend(ctx, scope, q)
}

func (o *Orchestrator) gatherRecommendCandidates(
	ctx context.Context,
	scope string,
	base BaseQuery,
	actorSig ActorSignals,
	topPopIDs []string,
	mergedExcl []string,
) ([]catalog.Item, error) {
	topCreators := topPositiveKeys(actorSig.Creators, 10)
	topTags := topPositiveKeys(actorSig.Tags, 10)
	newestCap := min(max(base.Offset+base.Limit, 200), catalog.MaxListLimit)

	branches := make([]catalog.CandidateBranch, 0, 4)
	if len(topCreators) > 0 {
		branches = append(branches, catalog.CandidateBranch{
			Creators: topCreators,
			Limit:    200,
		})
	}
	if len(topTags) > 0 {
		branches = append(branches, catalog.CandidateBranch{
			ExtraFilter: &catalog.Filter{TagIn: topTags},
			Limit:       300,
		})
	}
	if len(topPopIDs) > 0 {
		branches = append(branches, catalog.CandidateBranch{
			IDs: topPopIDs,
		})
	}
	branches = append(branches, catalog.CandidateBranch{
		ExcludeIDs: mergedExcl,
		Limit:      newestCap,
	})

	if cg, ok := o.catalog.(catalog.CandidateGatherer); ok {
		return cg.GatherCandidates(ctx, scope, catalog.CandidateQuery{
			System:             base.System,
			Type:               base.Type,
			Tags:               base.Tags,
			Creators:           base.Creators,
			Language:           base.Language,
			AllowedAccessTiers: base.AllowedAccessTiers,
			Country:            base.Country,
			ExcludeIDs:         mergedExcl,
			Filter:             base.Filter,
			Branches:           branches,
		})
	}

	// Fallback for catalog.Store implementations that do not implement CandidateGatherer (e.g. MemoryStore).
	seen := make(map[itemKey]struct{})
	var out []catalog.Item
	add := func(items []catalog.Item) {
		for _, it := range items {
			k := keyForItem(it)
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			out = append(out, it)
		}
	}

	if len(topCreators) > 0 {
		var extraFilter *catalog.Filter
		creatorsArg := base.Creators
		if len(base.Creators) == 0 {
			creatorsArg = topCreators
		} else {
			extraFilter = &catalog.Filter{CreatorIn: topCreators}
		}
		if merged, err := composeSimilarFilter(base.Filter, extraFilter); err == nil {
			lf := base.listFilter(true, 200)
			lf.Creators = creatorsArg
			lf.Filter = merged
			if page, lerr := o.catalog.List(ctx, scope, lf); lerr == nil {
				add(page.Items)
			}
		}
	}
	if len(topTags) > 0 {
		if merged, err := composeSimilarFilter(base.Filter, &catalog.Filter{TagIn: topTags}); err == nil {
			lf := base.listFilter(true, 300)
			lf.Filter = merged
			if page, lerr := o.catalog.List(ctx, scope, lf); lerr == nil {
				add(page.Items)
			}
		}
	}
	if len(topPopIDs) > 0 {
		if hydrated, herr := o.catalog.ListByIDs(ctx, scope, topPopIDs, base.listFilter(true, 0)); herr == nil {
			add(hydrated)
		}
	}
	if newestItems, berr := o.browseItems(ctx, scope, base.browseQuery(mergedExcl, SortNewest, "", newestCap, 0, nil, true)); berr == nil {
		add(newestItems)
	}
	return out, nil
}

// Search scores matching active catalog items (using store-native LexicalSearcher
// fused via RRF with personal affinity and popularity when available) or browses
// filtered active catalog items when Query is empty.
func (o *Orchestrator) Search(ctx context.Context, scope string, q SearchQuery) (SearchResult, error) {
	if o.catalog == nil {
		return SearchResult{}, fmt.Errorf("%w: catalog store is required", ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return SearchResult{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	q, err = ValidateSearchQuery(q)
	if err != nil {
		return SearchResult{}, err
	}
	if !o.provider.Available() {
		return o.fallbackSearch(ctx, scope, q)
	}

	now := o.now().UTC().Truncate(time.Microsecond)
	models := o.provider.Models()
	base := q.Base()

	// Empty-query browse mode.
	if q.Query == "" {
		if popWin, allTime, isPop := popularitySortWindow(q.Sort); isPop {
			rkQ := RankingsQuery{Window: popWin, AllTime: allTime}
			rkQ.setBase(base)
			rkRes, rerr := o.Rankings(ctx, scope, rkQ)
			if rerr != nil {
				return SearchResult{}, rerr
			}
			return Result{
				RequestID:   rkRes.RequestID,
				Items:       rkRes.Items,
				Total:       rkRes.Total,
				HasMore:     rkRes.HasMore,
				FacetCounts: rkRes.FacetCounts,
				Model:       models.Search,
				GeneratedAt: now,
			}, nil
		}

		var actorSig ActorSignals
		if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") {
			actorSig, err = o.provider.ActorSignals(ctx, ActorRequest{
				Scope:         scope,
				UserID:        q.UserID,
				AnonymousID:   q.AnonymousID,
				System:        q.System,
				Type:          q.Type,
				NeedAffinity:  false,
				ExcludeSeen:   q.ExcludeSeen,
				ExcludeHidden: q.ExcludeHidden,
				Now:           now,
			})
			if err != nil {
				if errors.Is(err, ErrSignalUnavailable) {
					return o.fallbackSearch(ctx, scope, q)
				}
				return SearchResult{}, err
			}
		}

		mergedExcl := clampBrowseExcludeIDs(q.ExcludeIDs, actorSig.ExcludeIDs)
		br, berr := o.catalog.Browse(ctx, scope, base.browseQuery(mergedExcl, q.Sort, q.RandomSeed, q.Limit, q.Offset, q.FacetsRequested, false))
		if berr != nil {
			return SearchResult{}, berr
		}
		reason := sortReason(q.Sort)
		cands := make([]scoredCandidate, len(br.Items))
		for i, it := range br.Items {
			cands[i] = scoredCandidate{item: it, score: 1.0, reason: reason}
		}
		ranked := toRankedItems(cands, q.Limit)
		return Result{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       br.Total,
			HasMore:     q.Offset+len(ranked) < br.Total,
			FacetCounts: br.FacetCounts,
			Model:       models.Search,
			GeneratedAt: now,
		}, nil
	}

	excludeSet := toSet(q.ExcludeIDs)

	// Store-native indexed multi-language lexical/fuzzy search.
	// Prefer LexicalPageSearcher for exact SQL totals, SQL-pushed sorting/offset
	// pagination past MaxListLimit, and SQL facet counts.
	if lps, ok := o.catalog.(catalog.LexicalPageSearcher); ok {
		return o.searchLexicalPage(ctx, lps, scope, q, excludeSet, now)
	}
	if ls, ok := o.catalog.(catalog.LexicalSearcher); ok {
		return o.searchLexical(ctx, ls, scope, q, excludeSet, now)
	}

	// Non-LexicalSearcher fallback (e.g. MemoryStore in unit tests): bounded Browse + keyword scoring.
	br, err := o.catalog.Browse(ctx, scope, base.browseQuery(q.ExcludeIDs, SortNewest, "", catalog.MaxListLimit, 0, nil, true))
	if err != nil {
		return SearchResult{}, err
	}
	items := br.Items

	popWin, popAllTime, isPopSort := popularitySortWindow(q.Sort)
	var (
		actorSig ActorSignals
		popData  PopularityData
	)
	g, gctx := errgroup.WithContext(ctx)
	if q.UserID != "" || q.AnonymousID != "" {
		g.Go(func() error {
			var aerr error
			actorSig, aerr = o.provider.ActorSignals(gctx, ActorRequest{
				Scope:         scope,
				UserID:        q.UserID,
				AnonymousID:   q.AnonymousID,
				System:        q.System,
				Type:          q.Type,
				NeedAffinity:  true,
				ExcludeSeen:   q.ExcludeSeen,
				ExcludeHidden: q.ExcludeHidden,
				Now:           now,
			})
			return aerr
		})
	}
	if isPopSort {
		g.Go(func() error {
			kinds, kerr := o.resolveKinds(gctx, scope, q.System, q.Type, now)
			if kerr != nil || len(kinds) == 0 {
				return nil
			}
			if pd, perr := o.provider.Popularity(gctx, PopularityRequest{
				Scope:    scope,
				System:   q.System,
				Type:     q.Type,
				Kinds:    kinds,
				Language: q.Language,
				Window:   popWin,
				AllTime:  popAllTime,
				Now:      now,
				ForPrior: true,
			}); perr == nil {
				popData = pd
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		if errors.Is(err, ErrSignalUnavailable) {
			return o.fallbackSearch(ctx, scope, q)
		}
		return SearchResult{}, err
	}

	lookupPop := popData.Lookup
	if lookupPop == nil {
		lookupPop = defaultPopularityLookup(popData.Entries)
	}

	queryLower := strings.ToLower(q.Query)
	tokens := tokenize(q.Query)
	if len(tokens) == 0 {
		tokens = []string{queryLower}
	}

	cands := make([]scoredCandidate, 0)
	for _, it := range items {
		if _, excluded := excludeSet[it.ID]; excluded {
			continue
		}
		if (q.ExcludeSeen || q.ExcludeHidden) && actorSig.IsExcluded != nil && actorSig.IsExcluded(it) {
			continue
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(it) {
			continue
		}
		kwScore := keywordScore(it, queryLower, tokens)
		if kwScore <= 0 {
			continue
		}
		reason := "keyword_match"
		var score float64
		var opens uint64
		if isPopSort {
			score, opens, _ = lookupPop(it)
		} else {
			tagScore, creatorScore := scoreAffinity(it, actorSig.Tags, actorSig.Creators)
			combinedAff := tagScore + creatorScore
			var boost float64
			if combinedAff > 0 {
				boost = 0.35 * math.Log1p(combinedAff)
				if o.fallback != nil {
					reason = "keyword_affinity"
				}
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
	var facetCounts map[string][]FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
	}
	return Result{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       models.Search,
		GeneratedAt: now,
	}, nil
}

// lexicalScoringCandidateLimit is the fixed candidate pool bound fetched for
// relevance and popularity-scored keyword searches so ranking and totals never
// shift or reshuffle as callers paginate across offsets.
const lexicalScoringCandidateLimit = catalog.MaxListLimit

func isSQLSortableSearchSort(sortMode string) bool {
	switch sortMode {
	case SortNewest, SortOldest, SortTitle, SortRandom:
		return true
	default:
		_, _, ok := ParseNumericSort(sortMode)
		return ok
	}
}

func (o *Orchestrator) searchLexicalPage(
	ctx context.Context,
	lps catalog.LexicalPageSearcher,
	scope string,
	q SearchQuery,
	excludeSet map[string]struct{},
	now time.Time,
) (SearchResult, error) {
	models := o.provider.Models()
	hasActor := q.UserID != "" || q.AnonymousID != ""
	needExcl := (q.ExcludeSeen || q.ExcludeHidden) && hasActor

	// SQL-sortable modes push ORDER BY, LIMIT, OFFSET, COUNT(*), and facets
	// directly into the catalog store over the full unified lexical match set.
	if isSQLSortableSearchSort(q.Sort) {
		var actorSig ActorSignals
		if needExcl {
			var err error
			actorSig, err = o.provider.ActorSignals(ctx, ActorRequest{
				Scope:         scope,
				UserID:        q.UserID,
				AnonymousID:   q.AnonymousID,
				System:        q.System,
				Type:          q.Type,
				NeedAffinity:  false,
				ExcludeSeen:   q.ExcludeSeen,
				ExcludeHidden: q.ExcludeHidden,
				Now:           now,
			})
			if err != nil {
				if errors.Is(err, ErrSignalUnavailable) {
					return o.fallbackSearch(ctx, scope, q)
				}
				return SearchResult{}, err
			}
		}

		mergedExcl := clampBrowseExcludeIDs(q.ExcludeIDs, actorSig.ExcludeIDs)
		pageRes, err := lps.SearchLexicalPage(ctx, scope, catalog.LexicalSearchQuery{
			Query:              q.Query,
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
		if err != nil {
			return SearchResult{}, err
		}

		cands := make([]scoredCandidate, 0, len(pageRes.Hits))
		for _, h := range pageRes.Hits {
			if _, excluded := excludeSet[h.Item.ID]; excluded {
				continue
			}
			if needExcl && actorSig.IsExcluded != nil && actorSig.IsExcluded(h.Item) {
				continue
			}
			if !matchesAccessAndCountry(h.Item, q.AllowedAccessTiers, q.Country) {
				continue
			}
			if q.Filter != nil && !q.Filter.Matches(h.Item) {
				continue
			}
			reason := h.Reason
			if reason == "" {
				reason = sortReason(q.Sort)
			}
			score := h.Score
			if score <= 0 {
				score = 1.0
			}
			cands = append(cands, scoredCandidate{
				item:   h.Item,
				score:  score,
				reason: reason,
			})
		}
		ranked := toRankedItems(cands, q.Limit)
		total := pageRes.Total
		if total < len(ranked) {
			total = len(ranked)
		}
		facetCounts := pageRes.FacetCounts
		if len(q.FacetsRequested) > 0 && facetCounts == nil {
			facetCounts = emptyFacetCounts(q.FacetsRequested)
		}
		return Result{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       total,
			HasMore:     q.Offset+len(ranked) < total,
			FacetCounts: facetCounts,
			Model:       models.Search,
			GeneratedAt: now,
		}, nil
	}

	// Relevance and popularity-scored modes: decouple candidate pool size from
	// q.Offset so scoring is 100% deterministic across pages, preserve exact SQL
	// Total and FacetCounts, and tail-backfill past the scored pool up to MaxOffset.
	popWin, popAllTime, isPopSort := popularitySortWindow(q.Sort)
	if !isPopSort {
		popWin = o.provider.PriorWindow()
	}

	var actorSig ActorSignals
	if needExcl {
		var err error
		actorSig, err = o.provider.ActorSignals(ctx, ActorRequest{
			Scope:         scope,
			UserID:        q.UserID,
			AnonymousID:   q.AnonymousID,
			System:        q.System,
			Type:          q.Type,
			NeedAffinity:  !isPopSort,
			ExcludeSeen:   q.ExcludeSeen,
			ExcludeHidden: q.ExcludeHidden,
			Now:           now,
		})
		if err != nil {
			if errors.Is(err, ErrSignalUnavailable) {
				return o.fallbackSearch(ctx, scope, q)
			}
			return SearchResult{}, err
		}
	}

	mergedExcl := clampBrowseExcludeIDs(q.ExcludeIDs, actorSig.ExcludeIDs)
	pageRes, err := lps.SearchLexicalPage(ctx, scope, catalog.LexicalSearchQuery{
		Query:              q.Query,
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		ExcludeIDs:         mergedExcl,
		Filter:             q.Filter,
		Sort:               SortRelevance,
		Limit:              lexicalScoringCandidateLimit,
		Offset:             0,
		FacetsRequested:    q.FacetsRequested,
	})
	if err != nil {
		return SearchResult{}, err
	}

	filteredHits := make([]catalog.LexicalSearchHit, 0, len(pageRes.Hits))
	for _, h := range pageRes.Hits {
		if _, excluded := excludeSet[h.Item.ID]; excluded {
			continue
		}
		if needExcl && actorSig.IsExcluded != nil && actorSig.IsExcluded(h.Item) {
			continue
		}
		if !matchesAccessAndCountry(h.Item, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(h.Item) {
			continue
		}
		filteredHits = append(filteredHits, h)
	}
	dropped := len(pageRes.Hits) - len(filteredHits)
	exactTotal := pageRes.Total
	if dropped > 0 && exactTotal >= dropped {
		exactTotal -= dropped
	}
	if exactTotal < len(filteredHits) {
		exactTotal = len(filteredHits)
	}

	if len(filteredHits) == 0 {
		return Result{
			RequestID:   newRequestID(),
			Items:       []RankedItem{},
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyFacetCounts(q.FacetsRequested),
			Model:       models.Search,
			GeneratedAt: now,
		}, nil
	}

	var popData PopularityData
	g, gctx := errgroup.WithContext(ctx)
	if !needExcl && hasActor && !isPopSort {
		g.Go(func() error {
			var aerr error
			actorSig, aerr = o.provider.ActorSignals(gctx, ActorRequest{
				Scope:         scope,
				UserID:        q.UserID,
				AnonymousID:   q.AnonymousID,
				System:        q.System,
				Type:          q.Type,
				NeedAffinity:  true,
				ExcludeSeen:   false,
				ExcludeHidden: false,
				Now:           now,
			})
			return aerr
		})
	}
	g.Go(func() error {
		kinds := distinctItemKinds(filteredHits)
		if len(kinds) == 0 {
			return nil
		}
		pd, perr := o.provider.Popularity(gctx, PopularityRequest{
			Scope:    scope,
			System:   q.System,
			Type:     q.Type,
			Kinds:    kinds,
			Language: q.Language,
			Window:   popWin,
			AllTime:  popAllTime,
			Now:      now,
			ForPrior: true,
		})
		if perr != nil {
			if errors.Is(perr, ErrSignalUnavailable) {
				return perr
			}
			return nil
		}
		popData = pd
		return nil
	})
	if err := g.Wait(); err != nil {
		if errors.Is(err, ErrSignalUnavailable) {
			return o.fallbackSearch(ctx, scope, q)
		}
		return SearchResult{}, err
	}

	cands := o.scoreLexicalHits(filteredHits, actorSig, popData, isPopSort)
	sortCandidates(cands)

	var pageCands []scoredCandidate
	if q.Offset < len(cands) {
		end := min(q.Offset+q.Limit, len(cands))
		pageCands = append(pageCands, cands[q.Offset:end]...)
	}

	// Tail-backfill past the fixed scored candidate pool so pages >42
	// (offset >= 1000 up to MaxOffset) continue seamlessly with zero duplicates.
	if len(pageCands) < q.Limit && q.Offset+len(pageCands) < exactTotal {
		need := q.Limit - len(pageCands)
		bfOffset := max(q.Offset-len(cands), 0)
		scoredIDs := make([]string, len(cands))
		for i, c := range cands {
			scoredIDs[i] = c.item.ID
		}
		bfExcl := clampBrowseExcludeIDs(mergedExcl, scoredIDs)
		tailRes, terr := lps.SearchLexicalPage(ctx, scope, catalog.LexicalSearchQuery{
			Query:              q.Query,
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         bfExcl,
			Filter:             q.Filter,
			Sort:               SortNewest,
			Limit:              need,
			Offset:             bfOffset,
			NoCount:            true,
		})
		if terr != nil {
			return SearchResult{}, terr
		}
		for _, h := range tailRes.Hits {
			if _, excluded := excludeSet[h.Item.ID]; excluded {
				continue
			}
			if needExcl && actorSig.IsExcluded != nil && actorSig.IsExcluded(h.Item) {
				continue
			}
			score := 0.01
			reason := "lexical_match"
			if isPopSort {
				score = 0
				reason = "recent"
			}
			pageCands = append(pageCands, scoredCandidate{
				item:   h.Item,
				score:  score,
				reason: reason,
			})
		}
	}

	ranked := toRankedItems(pageCands, q.Limit)
	facetCounts := pageRes.FacetCounts
	if len(q.FacetsRequested) > 0 && facetCounts == nil {
		facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
	}
	return Result{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       exactTotal,
		HasMore:     q.Offset+len(ranked) < exactTotal,
		FacetCounts: facetCounts,
		Model:       models.Search,
		GeneratedAt: now,
	}, nil
}

func (o *Orchestrator) scoreLexicalHits(
	filteredHits []catalog.LexicalSearchHit,
	actorSig ActorSignals,
	popData PopularityData,
	isPopSort bool,
) []scoredCandidate {
	lookupPop := popData.Lookup
	if lookupPop == nil {
		lookupPop = defaultPopularityLookup(popData.Entries)
	}

	type hitSig struct {
		aff   float64
		pop   float64
		opens uint64
	}
	sigs := make([]hitSig, len(filteredHits))
	var affOrder, popOrder []int
	for i, h := range filteredHits {
		ts, cs := scoreAffinity(h.Item, actorSig.Tags, actorSig.Creators)
		sigs[i].aff = ts + cs
		sigs[i].pop, sigs[i].opens, _ = lookupPop(h.Item)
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
	for r, idx := range affOrder {
		affRank[idx] = r + 1
	}
	popRank := make(map[int]int, len(popOrder))
	for r, idx := range popOrder {
		popRank[idx] = r + 1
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
			if r, ok := affRank[i]; ok {
				score += 0.05 * (rrfK / (rrfK + float64(r)))
				if o.fallback != nil && (reason == "keyword_match" || reason == "lexical_match") {
					reason = "keyword_affinity"
				}
			} else if sigs[i].aff < 0 {
				score -= 0.04 * math.Min(1.0, math.Log1p(-sigs[i].aff))
			}
			if r, ok := popRank[i]; ok {
				score += 0.02 * (rrfK / (rrfK + float64(r)))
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
	return cands
}

func (o *Orchestrator) searchLexical(
	ctx context.Context,
	ls catalog.LexicalSearcher,
	scope string,
	q SearchQuery,
	excludeSet map[string]struct{},
	now time.Time,
) (SearchResult, error) {
	models := o.provider.Models()
	// Decouple candidate pool size from q.Offset so total and ordering remain
	// deterministic across pages even on legacy LexicalSearcher implementations.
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
		Limit:              lexicalScoringCandidateLimit,
	})
	if err != nil {
		return SearchResult{}, err
	}

	filteredHits := make([]catalog.LexicalSearchHit, 0, len(hits))
	for _, h := range hits {
		if _, excluded := excludeSet[h.Item.ID]; excluded {
			continue
		}
		if !matchesAccessAndCountry(h.Item, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(h.Item) {
			continue
		}
		filteredHits = append(filteredHits, h)
	}
	if len(filteredHits) == 0 {
		return Result{
			RequestID:   newRequestID(),
			Items:       []RankedItem{},
			Total:       0,
			HasMore:     false,
			FacetCounts: emptyFacetCounts(q.FacetsRequested),
			Model:       models.Search,
			GeneratedAt: now,
		}, nil
	}

	popWin, popAllTime, isPopSort := popularitySortWindow(q.Sort)
	if !isPopSort {
		popWin = o.provider.PriorWindow()
	}

	var (
		actorSig ActorSignals
		popData  PopularityData
	)
	g, gctx := errgroup.WithContext(ctx)
	if q.UserID != "" || q.AnonymousID != "" {
		g.Go(func() error {
			var aerr error
			actorSig, aerr = o.provider.ActorSignals(gctx, ActorRequest{
				Scope:         scope,
				UserID:        q.UserID,
				AnonymousID:   q.AnonymousID,
				System:        q.System,
				Type:          q.Type,
				NeedAffinity:  true,
				ExcludeSeen:   q.ExcludeSeen,
				ExcludeHidden: q.ExcludeHidden,
				Now:           now,
			})
			return aerr
		})
	}
	g.Go(func() error {
		kinds := distinctItemKinds(filteredHits)
		if len(kinds) == 0 {
			return nil
		}
		pd, perr := o.provider.Popularity(gctx, PopularityRequest{
			Scope:    scope,
			System:   q.System,
			Type:     q.Type,
			Kinds:    kinds,
			Language: q.Language,
			Window:   popWin,
			AllTime:  popAllTime,
			Now:      now,
			ForPrior: true,
		})
		if perr != nil {
			if errors.Is(perr, ErrSignalUnavailable) {
				return perr
			}
			return nil
		}
		popData = pd
		return nil
	})
	if err := g.Wait(); err != nil {
		if errors.Is(err, ErrSignalUnavailable) {
			return o.fallbackSearch(ctx, scope, q)
		}
		return SearchResult{}, err
	}

	if (q.ExcludeSeen || q.ExcludeHidden) && actorSig.IsExcluded != nil {
		kept := filteredHits[:0]
		for _, h := range filteredHits {
			if actorSig.IsExcluded(h.Item) {
				continue
			}
			kept = append(kept, h)
		}
		filteredHits = kept
		if len(filteredHits) == 0 {
			return Result{
				RequestID:   newRequestID(),
				Items:       []RankedItem{},
				Total:       0,
				HasMore:     false,
				FacetCounts: emptyFacetCounts(q.FacetsRequested),
				Model:       models.Search,
				GeneratedAt: now,
			}, nil
		}
	}

	cands := o.scoreLexicalHits(filteredHits, actorSig, popData, isPopSort)
	sortCandidatesByMode(cands, q.Sort, q.RandomSeed)
	total := len(cands)
	ranked := toRankedPage(cands, q.Offset, q.Limit)
	var facetCounts map[string][]FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
	}
	return Result{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       models.Search,
		GeneratedAt: now,
	}, nil
}

// Similar returns active catalog items similar to the seed item identified by
// (q.System, q.Type, q.ID), blending optional co-engagement with cosine
// creator/tag/facet overlap, language bonus, and popularity prior using
// single-round-trip UNION ALL candidate gathering when supported.
func (o *Orchestrator) Similar(ctx context.Context, scope string, q SimilarQuery) (SimilarResult, error) {
	if o.catalog == nil {
		return SimilarResult{}, fmt.Errorf("%w: catalog store is required", ErrInvalid)
	}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return SimilarResult{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	q, err = ValidateSimilarQuery(q)
	if err != nil {
		return SimilarResult{}, err
	}

	seedSys := q.System
	if seedSys == "" {
		seedSys = catalog.DefaultSystem
	}
	seedType := q.Type
	if seedType == "" {
		seedType = catalog.DefaultType
	}
	seed, err := o.catalog.Get(ctx, scope, seedSys, seedType, q.ID)
	if err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			return SimilarResult{}, fmt.Errorf("%w: %v", ErrNotFound, err)
		}
		return SimilarResult{}, err
	}
	if !o.provider.Available() {
		return o.fallbackSimilar(ctx, scope, q)
	}

	now := o.now().UTC().Truncate(time.Microsecond)
	models := o.provider.Models()
	priorWin := o.provider.PriorWindow()

	var (
		coData   CoEngagementData
		actorSig ActorSignals
		popData  PopularityData
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var cerr error
		coData, cerr = o.provider.CoEngagement(gctx, scope, seed, now)
		return cerr
	})
	if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") {
		g.Go(func() error {
			var aerr error
			actorSig, aerr = o.provider.ActorSignals(gctx, ActorRequest{
				Scope:         scope,
				UserID:        q.UserID,
				AnonymousID:   q.AnonymousID,
				System:        q.System,
				NeedAffinity:  false,
				ExcludeSeen:   q.ExcludeSeen,
				ExcludeHidden: q.ExcludeHidden,
				Now:           now,
			})
			return aerr
		})
	}
	g.Go(func() error {
		kinds, kerr := o.resolveKinds(gctx, scope, q.System, "", now)
		if kerr != nil || len(kinds) == 0 {
			return nil
		}
		if pd, perr := o.provider.Popularity(gctx, PopularityRequest{
			Scope:    scope,
			System:   q.System,
			Kinds:    kinds,
			Language: q.Language,
			Window:   priorWin,
			Now:      now,
			ForPrior: true,
		}); perr == nil {
			popData = pd
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		if errors.Is(err, ErrSignalUnavailable) {
			return o.fallbackSimilar(ctx, scope, q)
		}
		return SimilarResult{}, err
	}

	coIDs := make([]string, 0, len(coData.Items))
	for _, row := range coData.Items {
		if row.ID != "" {
			coIDs = append(coIDs, row.ID)
		}
	}

	candidateItemsList, err := gatherSimilarCandidatesWithCoIDs(ctx, o.catalog, scope, seed, q, coIDs)
	if err != nil {
		return SimilarResult{}, err
	}

	lookupPop := popData.Lookup
	if lookupPop == nil {
		lookupPop = defaultPopularityLookup(popData.Entries)
	}
	excludeSet := toSet(q.ExcludeIDs)
	seedKey := keyForItem(seed)

	const minCoReaders = 2
	cands := make([]scoredCandidate, 0, len(candidateItemsList))
	for _, it := range candidateItemsList {
		if !it.Active {
			continue
		}
		k := keyForItem(it)
		if k == seedKey {
			continue
		}
		if _, excluded := excludeSet[it.ID]; excluded {
			continue
		}
		if (q.ExcludeSeen || q.ExcludeHidden) && actorSig.IsExcluded != nil && actorSig.IsExcluded(it) {
			continue
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(it) {
			continue
		}
		pop, opens, _ := lookupPop(it)
		metaScore, metaReason := ScoreContentSimilarity(seed, it, pop)

		var coReaders uint64
		if coData.Lookup != nil {
			coReaders = coData.Lookup(it)
		}

		var score float64
		var reason string
		if coReaders >= minCoReaders {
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
	pageItems := toRankedPage(cands, q.Offset, q.Limit)
	var facetCounts map[string][]FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
	}
	return Result{
		RequestID:   newRequestID(),
		Items:       pageItems,
		Total:       total,
		HasMore:     q.Offset+len(pageItems) < total,
		FacetCounts: facetCounts,
		Model:       models.Similar,
		GeneratedAt: now,
	}, nil
}

// --- Shared scoring, sorting, filtering, and utility helpers ---

type itemKey struct {
	system   string
	itemType string
	id       string
}

func keyForItem(it catalog.Item) itemKey {
	return itemKey{system: it.System, itemType: it.Type, id: it.ID}
}

func defaultPopularityLookup(entries []PopularityEntry) func(catalog.Item) (float64, uint64, bool) {
	if len(entries) == 0 {
		return func(catalog.Item) (float64, uint64, bool) { return 0, 0, false }
	}
	byFull := make(map[itemKey]PopularityEntry, len(entries))
	byKindID := make(map[[2]string]PopularityEntry, len(entries))
	for _, e := range entries {
		if e.System != "" {
			byFull[itemKey{system: e.System, itemType: e.Type, id: e.ID}] = e
		} else {
			byKindID[[2]string{e.Type, e.ID}] = e
		}
	}
	return func(it catalog.Item) (float64, uint64, bool) {
		if e, ok := byFull[keyForItem(it)]; ok {
			return e.Score, e.Opens, true
		}
		if e, ok := byKindID[[2]string{it.Type, it.ID}]; ok {
			return e.Score, e.Opens, true
		}
		return 0, 0, false
	}
}

func distinctItemKinds(hits []catalog.LexicalSearchHit) []string {
	seen := make(map[string]struct{}, 4)
	out := make([]string, 0, 4)
	for _, h := range hits {
		if h.Item.Type == "" {
			continue
		}
		if _, dup := seen[h.Item.Type]; dup {
			continue
		}
		seen[h.Item.Type] = struct{}{}
		out = append(out, h.Item.Type)
	}
	return out
}

func scoreAffinity(item catalog.Item, tags, creators map[string]float64) (tagScore, creatorScore float64) {
	if len(item.Tags) > 0 && len(tags) > 0 {
		var sum float64
		for _, t := range item.Tags {
			sum += tags[t]
		}
		tagScore = sum / math.Sqrt(float64(len(item.Tags)))
	}
	if len(item.Creators) > 0 && len(creators) > 0 {
		var sum float64
		for _, c := range item.Creators {
			sum += creators[c]
		}
		creatorScore = 1.5 * sum / math.Sqrt(float64(len(item.Creators)))
	}
	return tagScore, creatorScore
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

// WindowReason formats a window duration as a popularity reason label
// (e.g. "popular_7d", "popular_24h" -> "popular_1d").
func WindowReason(w time.Duration) string {
	return windowReason(w)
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

func roundScore(s float64) float64 {
	return math.Round(s*1e6) / 1e6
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
		return comparePublishedDescTieBreak(cands[i].item, cands[j].item)
	})
}

func toRankedItems(cands []scoredCandidate, limit int) []RankedItem {
	if len(cands) > limit {
		cands = cands[:limit]
	}
	out := make([]RankedItem, len(cands))
	for i, c := range cands {
		var card map[string]any
		if len(c.item.Card) > 0 {
			card = catalog.CloneMap(c.item.Card)
		}
		out[i] = RankedItem{
			System: c.item.System,
			Type:   c.item.Type,
			ID:     c.item.ID,
			Score:  roundScore(c.score),
			Reason: c.reason,
			Card:   card,
		}
	}
	return out
}

func emptyFacetCounts(requested []string) map[string][]FacetCount {
	if len(requested) == 0 {
		return nil
	}
	out := make(map[string][]FacetCount, len(requested))
	for _, k := range requested {
		out[k] = []FacetCount{}
	}
	return out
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

func matchesAccessAndCountry(it catalog.Item, allowedTiers []string, country string) bool {
	if len(allowedTiers) > 0 && len(it.AccessTiers) > 0 {
		overlap := false
		for _, tier := range it.AccessTiers {
			if slices.Contains(allowedTiers, tier) {
				overlap = true
				break
			}
		}
		if !overlap {
			return false
		}
	}
	if country != "" && slices.Contains(it.BlockedCountries, country) {
		return false
	}
	return true
}
