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
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
)

const (
	// Baseline model identifiers returned in result envelopes.
	ModelBaselinePopularity = "baseline-popularity-v1"
	ModelBaselineAffinity   = "baseline-affinity-v1"
	ModelBaselineSearch     = "baseline-search-v1"

	defaultHalfLife       = 7 * 24 * time.Hour
	maxUserHistoryEvents  = 200
	maxLookupExtraItems   = 30
	maxScopeRankingEvents = 5000
)

// BehaviorReader is the minimal behavioral read interface consumed by Baseline.
// Both behavior.Store and *behavior/postgres.Store implement BehaviorReader.
type BehaviorReader interface {
	ListByUser(ctx context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error)
	ListByVisitor(ctx context.Context, scope, visitorToken string, opts behavior.ListOptions) ([]behavior.Event, error)
	ListSubjectEvents(ctx context.Context, scope string, opts behavior.ListOptions) ([]behavior.Event, error)
}

// BaselineOption configures NewBaseline.
type BaselineOption func(*Baseline)

// WithNow overrides the clock used for age decay and GeneratedAt timestamps.
func WithNow(now func() time.Time) BaselineOption {
	return func(b *Baseline) {
		if now != nil {
			b.now = now
		}
	}
}

// WithHalfLife overrides the exponential age-decay half-life (default 7 days).
func WithHalfLife(d time.Duration) BaselineOption {
	return func(b *Baseline) {
		if d > 0 {
			b.halfLife = d
		}
	}
}

// WithSignalWeights merges custom behavioral kind weights on top of the defaults.
func WithSignalWeights(weights map[behavior.Kind]float64) BaselineOption {
	return func(b *Baseline) {
		if b.customWeights == nil {
			b.customWeights = make(map[behavior.Kind]float64, len(weights))
		}
		for k, w := range weights {
			b.weights[k] = w
			b.customWeights[k] = w
		}
	}
}

// WithEventSchema configures a declarative *behavior.Schema used by Baseline
// to derive per-event recommendation weights, SignFromValue polarity, and
// Exclude (hide/unhide) rules.
func WithEventSchema(schema *behavior.Schema) BaselineOption {
	return func(b *Baseline) {
		if schema != nil {
			b.schema = schema
		}
	}
}

// Baseline is User Intelligence's deterministic default implementation of Engine
// built directly on top of catalog.Store and BehaviorReader.
type Baseline struct {
	catalog       catalog.Store
	behavior      BehaviorReader
	now           func() time.Time
	halfLife      time.Duration
	weights       map[behavior.Kind]float64
	customWeights map[behavior.Kind]float64
	schema        *behavior.Schema
}

// Compile-time check that *Baseline implements Engine.
var _ Engine = (*Baseline)(nil)

func defaultSignalWeights() map[behavior.Kind]float64 {
	return map[behavior.Kind]float64{
		// High-intent conversion signals.
		behavior.KindCheckoutCompleted: 5.0,
		behavior.Kind("purchase"):      5.0,
		behavior.Kind("subscribe"):     5.0,
		behavior.Kind("purchased"):     5.0,
		behavior.Kind("subscribed"):    5.0,
		// Explicit positive preference signals.
		behavior.KindContentFavorited: 3.0,
		behavior.KindContentReacted:   3.0,
		behavior.Kind("favorite"):     3.0,
		behavior.Kind("like"):         3.0,
		behavior.Kind("bookmark"):     3.0,
		// Strong consumption signals.
		behavior.KindContentCompleted: 2.0,
		behavior.Kind("complete"):     2.0,
		behavior.KindContentProgress:  1.5,
		behavior.KindCheckoutStarted:  1.5,
		// Light engagement signals.
		behavior.KindContentViewed: 1.0,
		behavior.KindPageViewed:    1.0,
		behavior.KindCTAClicked:    1.0,
		behavior.Kind("open"):      1.0,
		behavior.Kind("view"):      1.0,
		behavior.Kind("play"):      1.0,
		// Negative / non-boosting signals.
		behavior.KindContentReported: 0.0,
		behavior.KindContentHidden:   0.0,
		behavior.Kind("hide"):        0.0,
	}
}

func (b *Baseline) isHideEvent(k behavior.Kind) (bool, string) {
	if b != nil && b.schema != nil {
		if rule, ok := b.schema.Resolve(k); ok {
			if rule.Exclude {
				valKey := "value"
				if rule.PropertyMap != nil && rule.PropertyMap.Value != "" {
					valKey = rule.PropertyMap.Value
				}
				return true, valKey
			}
		}
	}
	return k == behavior.KindContentHidden || k == behavior.Kind("hide"), "value"
}

func eventNumericValue(ev behavior.Event, valKey string) (float64, bool) {
	if ev.Value != nil {
		return *ev.Value, true
	}
	if len(ev.Properties) == 0 {
		return 0, false
	}
	raw, ok := ev.Properties[valKey]
	if !ok || raw == nil {
		return 0, false
	}
	switch n := raw.(type) {
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, false
		}
		return n, true
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint64:
		return float64(n), true
	default:
		return 0, false
	}
}

func (b *Baseline) computeExclusions(events []behavior.Event) (seenKeys, hiddenKeys map[itemKey]struct{}) {
	seenKeys = make(map[itemKey]struct{})
	hiddenKeys = make(map[itemKey]struct{})
	if len(events) == 0 {
		return seenKeys, hiddenKeys
	}
	ordered := slices.Clone(events)
	sort.SliceStable(ordered, func(i, j int) bool {
		if !ordered[i].OccurredAt.Equal(ordered[j].OccurredAt) {
			return ordered[i].OccurredAt.Before(ordered[j].OccurredAt)
		}
		return ordered[i].ID < ordered[j].ID
	})
	for _, ev := range ordered {
		if ev.Subject == nil {
			continue
		}
		k := keyForSubject(ev.Subject)
		if isHide, valKey := b.isHideEvent(ev.Event); isHide {
			if v, ok := eventNumericValue(ev, valKey); ok && v == 0 {
				delete(hiddenKeys, k)
			} else {
				hiddenKeys[k] = struct{}{}
			}
			continue
		}
		seenKeys[k] = struct{}{}
	}
	return seenKeys, hiddenKeys
}

// NewBaseline constructs a deterministic Baseline Engine over catalogStore and
// behaviorStore. behaviorStore may be nil, in which case Baseline degrades
// cleanly to catalog recency and keyword matching.
func NewBaseline(catalogStore catalog.Store, behaviorStore BehaviorReader, opts ...BaselineOption) *Baseline {
	b := &Baseline{
		catalog:  catalogStore,
		behavior: behaviorStore,
		now:      time.Now,
		halfLife: defaultHalfLife,
		weights:  defaultSignalWeights(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	return b
}

type itemKey struct {
	system   string
	itemType string
	id       string
}

func keyForItem(it catalog.Item) itemKey {
	return itemKey{system: it.System, itemType: it.Type, id: it.ID}
}

func keyForSubject(sub *behavior.Subject) itemKey {
	return itemKey{system: sub.System, itemType: sub.Type, id: sub.ID}
}

func (b *Baseline) weightForEvent(ev behavior.Event, now time.Time) float64 {
	var w float64
	if cw, ok := b.customWeights[ev.Event]; ok {
		w = cw
	} else if b.schema != nil {
		rule, ok := b.schema.Resolve(ev.Event)
		if !ok || rule.Exclude {
			return 0
		}
		w = rule.Weight
		if w == 0 {
			switch rule.Signal {
			case behavior.SignalView:
				w = 1.0
			case behavior.SignalProgress:
				w = 1.5
			case behavior.SignalPositive:
				w = 3.0
			case behavior.SignalNegative:
				w = -3.0
			case behavior.SignalConversion:
				w = 5.0
			default:
				if dw, hasDefault := b.weights[ev.Event]; hasDefault {
					w = dw
				} else {
					w = 0
				}
			}
		}
		if rule.SignFromValue {
			valKey := "value"
			if rule.PropertyMap != nil && rule.PropertyMap.Value != "" {
				valKey = rule.PropertyMap.Value
			}
			mag := math.Abs(w)
			if v, hasVal := eventNumericValue(ev, valKey); hasVal {
				switch {
				case v > 0:
					w = mag
				case v < 0:
					w = -mag
				default:
					return 0
				}
			} else {
				w = mag
			}
		}
	} else {
		var ok bool
		w, ok = b.weights[ev.Event]
		if !ok {
			w = 0.5
		}
		if w <= 0 {
			return 0
		}
	}
	if w == 0 {
		return 0
	}
	age := now.Sub(ev.OccurredAt)
	if age <= 0 {
		return w
	}
	decay := math.Exp(-math.Ln2 * age.Hours() / b.halfLife.Hours())
	return w * decay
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
	reason string
}

func sortCandidates(cands []scoredCandidate) {
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].score != cands[j].score {
			return cands[i].score > cands[j].score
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

func (b *Baseline) loadPopularityScoresRange(ctx context.Context, scope, system, kind string, since, before time.Time, decay bool, now time.Time) (map[itemKey]float64, error) {
	scores := make(map[itemKey]float64)
	if b.behavior == nil {
		return scores, nil
	}
	events, err := b.behavior.ListSubjectEvents(ctx, scope, behavior.ListOptions{
		SubjectSystem: system,
		SubjectType:   kind,
		Since:         since,
		Before:        before,
		Limit:         maxScopeRankingEvents,
	})
	if err != nil {
		return nil, err
	}
	for _, ev := range events {
		if ev.Subject == nil {
			continue
		}
		refNow := now
		if !decay {
			refNow = ev.OccurredAt
		}
		if w := b.weightForEvent(ev, refNow); w != 0 {
			scores[keyForSubject(ev.Subject)] += w
		}
	}
	for k, sc := range scores {
		if sc < 0 {
			scores[k] = 0
		}
	}
	return scores, nil
}

func (b *Baseline) loadPopularityScores(ctx context.Context, scope, system, kind string, window time.Duration, now time.Time) (map[itemKey]float64, error) {
	return b.loadPopularityScoresRange(ctx, scope, system, kind, now.Add(-window), time.Time{}, true, now)
}

// Rankings ranks active catalog items by weighted behavioral signals within
// q.Window, an explicit calendar range [q.From, q.To), or AllTime, falling
// back deterministically to newest active catalog items when signals are sparse.
func (b *Baseline) Rankings(ctx context.Context, scope string, q RankingsQuery) (RankingsResult, error) {
	if b.catalog == nil {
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

	now := b.now().UTC().Truncate(time.Microsecond)

	var (
		popScores map[itemKey]float64
		popReason string
	)
	switch {
	case q.AllTime:
		popReason = "popular_all_time"
		popScores, err = b.loadPopularityScoresRange(ctx, scope, q.System, q.Type, time.Time{}, time.Time{}, false, now)
	case q.From != nil:
		popReason = "popular_range"
		var before time.Time
		if q.To != nil {
			before = *q.To
		}
		popScores, err = b.loadPopularityScoresRange(ctx, scope, q.System, q.Type, *q.From, before, false, now)
	default:
		popReason = windowReason(q.Window)
		popScores, err = b.loadPopularityScores(ctx, scope, q.System, q.Type, q.Window, now)
	}
	if err != nil {
		return RankingsResult{}, err
	}

	var seenKeys, hiddenKeys map[itemKey]struct{}
	if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") && b.behavior != nil {
		seenKeys, hiddenKeys, err = b.loadActorExclusions(ctx, scope, q.UserID, q.AnonymousID, q.System, q.Type)
		if err != nil {
			return RankingsResult{}, err
		}
	}

	var mergedExcl []string
	if q.ExcludeSeen || q.ExcludeHidden {
		var extra []map[itemKey]struct{}
		if q.ExcludeSeen {
			extra = append(extra, seenKeys)
		}
		if q.ExcludeHidden {
			extra = append(extra, hiddenKeys)
		}
		mergedExcl = clampBrowseExcludeIDs(mergeExcludeIDs(q.ExcludeIDs, extra...))
	} else {
		mergedExcl = clampBrowseExcludeIDs(q.ExcludeIDs)
	}

	// Fast SQL-backed path when catalog supports DiscoveryStore and no behavioral
	// popularity scores exist (avoids scanning catalog into RAM).
	if ds, ok := b.catalog.(catalog.DiscoveryStore); ok && len(popScores) == 0 {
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
			Sort:               SortNewest,
			Limit:              q.Limit,
			Offset:             q.Offset,
			FacetsRequested:    q.FacetsRequested,
		})
		if berr != nil {
			return RankingsResult{}, berr
		}
		cands := make([]scoredCandidate, len(br.Items))
		for i, it := range br.Items {
			cands[i] = scoredCandidate{item: it, score: 0, reason: "recent"}
		}
		ranked := toRankedItems(cands, q.Limit)
		return RankingsResult{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       br.Total,
			HasMore:     q.Offset+len(ranked) < br.Total,
			FacetCounts: br.FacetCounts,
			Model:       ModelBaselinePopularity,
			GeneratedAt: now,
		}, nil
	}

	// Bounded ID-hydration path when both DiscoveryStore and IDLookupStore exist.
	if ds, hasDS := b.catalog.(catalog.DiscoveryStore); hasDS {
		if idStore, hasID := b.catalog.(catalog.IDLookupStore); hasID {
			total, facetCounts, cerr := ds.CountAndFacets(ctx, scope, catalog.BrowseQuery{
				System:             q.System,
				Type:               q.Type,
				Tags:               q.Tags,
				Creators:           q.Creators,
				Language:           q.Language,
				AllowedAccessTiers: q.AllowedAccessTiers,
				Country:            q.Country,
				ExcludeIDs:         mergedExcl,
				Filter:             q.Filter,
				FacetsRequested:    q.FacetsRequested,
			})
			if cerr != nil {
				return RankingsResult{}, cerr
			}
			if total == 0 {
				return RankingsResult{
					RequestID:   newRequestID(),
					Items:       []RankedItem{},
					Total:       0,
					HasMore:     false,
					FacetCounts: facetCounts,
					Model:       ModelBaselinePopularity,
					GeneratedAt: now,
				}, nil
			}

			excludeIDs := make(map[string]struct{}, len(q.ExcludeIDs))
			for _, id := range q.ExcludeIDs {
				excludeIDs[id] = struct{}{}
			}
			var popIDs []string
			seenPopID := make(map[string]struct{}, len(popScores))
			for k, sc := range popScores {
				if sc <= 0 {
					continue
				}
				if _, ex := excludeIDs[k.id]; ex {
					continue
				}
				if q.ExcludeSeen {
					if _, s := seenKeys[k]; s {
						continue
					}
				}
				if q.ExcludeHidden {
					if _, h := hiddenKeys[k]; h {
						continue
					}
				}
				if _, dup := seenPopID[k.id]; dup {
					continue
				}
				seenPopID[k.id] = struct{}{}
				popIDs = append(popIDs, k.id)
			}

			var warmCands []scoredCandidate
			warmIDs := make([]string, 0, len(popIDs))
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
			for start := 0; start < len(popIDs); start += catalog.MaxListByIDs {
				end := start + catalog.MaxListByIDs
				if end > len(popIDs) {
					end = len(popIDs)
				}
				chunk, lerr := idStore.ListByIDs(ctx, scope, popIDs[start:end], lf)
				if lerr != nil {
					return RankingsResult{}, lerr
				}
				for _, it := range chunk {
					k := keyForItem(it)
					sc := popScores[k]
					if sc <= 0 {
						continue
					}
					if q.ExcludeSeen {
						if _, s := seenKeys[k]; s {
							continue
						}
					}
					if q.ExcludeHidden {
						if _, h := hiddenKeys[k]; h {
							continue
						}
					}
					warmIDs = append(warmIDs, it.ID)
					warmCands = append(warmCands, scoredCandidate{
						item:   it,
						score:  sc,
						reason: popReason,
					})
				}
			}
			sortCandidates(warmCands)

			var pageCands []scoredCandidate
			if q.Offset < len(warmCands) {
				end := q.Offset + q.Limit
				if end > len(warmCands) {
					end = len(warmCands)
				}
				pageCands = append(pageCands, warmCands[q.Offset:end]...)
			}
			if len(pageCands) < q.Limit && q.Offset+len(pageCands) < total {
				need := q.Limit - len(pageCands)
				bfOffset := 0
				if q.Offset > len(warmCands) {
					bfOffset = q.Offset - len(warmCands)
				}
				bfExcl := clampBrowseExcludeIDs(q.ExcludeIDs, warmIDs, mergedExcl)
				br, berr := ds.Browse(ctx, scope, catalog.BrowseQuery{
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
				if berr != nil {
					return RankingsResult{}, berr
				}
				for _, it := range br.Items {
					pageCands = append(pageCands, scoredCandidate{
						item:   it,
						score:  0,
						reason: "recent",
					})
				}
			}
			ranked := toRankedItems(pageCands, q.Limit)
			return RankingsResult{
				RequestID:   newRequestID(),
				Items:       ranked,
				Total:       total,
				HasMore:     q.Offset+len(ranked) < total,
				FacetCounts: facetCounts,
				Model:       ModelBaselinePopularity,
				GeneratedAt: now,
			}, nil
		}
	}

	page, err := b.catalog.List(ctx, scope, catalog.ListFilter{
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
		return RankingsResult{}, err
	}
	items := page.Items

	excludeIDs := make(map[string]struct{}, len(q.ExcludeIDs))
	for _, id := range q.ExcludeIDs {
		excludeIDs[id] = struct{}{}
	}

	cands := make([]scoredCandidate, 0, len(items))
	for _, it := range items {
		k := keyForItem(it)
		if _, excluded := excludeIDs[it.ID]; excluded {
			continue
		}
		if q.ExcludeSeen {
			if _, seen := seenKeys[k]; seen {
				continue
			}
		}
		if q.ExcludeHidden {
			if _, hidden := hiddenKeys[k]; hidden {
				continue
			}
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(it) {
			continue
		}
		sc := popScores[k]
		reason := popReason
		if sc == 0 {
			reason = "recent"
		}
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  sc,
			reason: reason,
		})
	}
	sortCandidates(cands)
	total := len(cands)
	ranked := toRankedPage(cands, q.Offset, q.Limit)
	var facetCounts map[string][]FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
	}
	return RankingsResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       ModelBaselinePopularity,
		GeneratedAt: now,
	}, nil
}

type actorAffinity struct {
	tags       map[string]float64
	creators   map[string]float64
	seenIDs    map[string]struct{}
	seenKeys   map[itemKey]struct{}
	hiddenKeys map[itemKey]struct{}
}

func (b *Baseline) loadActorExclusions(ctx context.Context, scope, userID, visitorToken, system, kind string) (seenKeys, hiddenKeys map[itemKey]struct{}, err error) {
	if b.behavior == nil || (userID == "" && visitorToken == "") {
		return nil, nil, nil
	}
	opts := behavior.ListOptions{
		SubjectSystem: system,
		SubjectType:   kind,
		Limit:         behavior.MaxListLimit,
	}
	var events []behavior.Event
	if userID != "" {
		events, err = b.behavior.ListByUser(ctx, scope, userID, opts)
	} else {
		events, err = b.behavior.ListByVisitor(ctx, scope, visitorToken, opts)
	}
	if err != nil {
		return nil, nil, err
	}
	seenKeys, hiddenKeys = b.computeExclusions(events)
	return seenKeys, hiddenKeys, nil
}

func (b *Baseline) buildActorAffinity(
	ctx context.Context,
	scope, userID, visitorToken, system, kind string,
	catalogIndex map[itemKey]catalog.Item,
	now time.Time,
) (actorAffinity, error) {
	aff := actorAffinity{
		tags:       make(map[string]float64),
		creators:   make(map[string]float64),
		seenIDs:    make(map[string]struct{}),
		seenKeys:   make(map[itemKey]struct{}),
		hiddenKeys: make(map[itemKey]struct{}),
	}
	if b.behavior == nil || (userID == "" && visitorToken == "") {
		return aff, nil
	}

	opts := behavior.ListOptions{
		SubjectSystem: system,
		SubjectType:   kind,
		Limit:         maxUserHistoryEvents,
	}
	var (
		events []behavior.Event
		err    error
	)
	if userID != "" {
		events, err = b.behavior.ListByUser(ctx, scope, userID, opts)
	} else {
		events, err = b.behavior.ListByVisitor(ctx, scope, visitorToken, opts)
	}
	if err != nil {
		return actorAffinity{}, err
	}

	aff.seenKeys, aff.hiddenKeys = b.computeExclusions(events)
	for k := range aff.seenKeys {
		aff.seenIDs[k.id] = struct{}{}
	}

	extraCache := make(map[itemKey]catalog.Item)
	extraMiss := make(map[itemKey]struct{})
	extraLookups := 0

	for _, ev := range events {
		if ev.Subject == nil {
			continue
		}
		k := keyForSubject(ev.Subject)

		w := b.weightForEvent(ev, now)
		if w == 0 {
			continue
		}
		item, ok := catalogIndex[k]
		if !ok {
			if cached, found := extraCache[k]; found {
				item, ok = cached, true
			} else if _, missed := extraMiss[k]; !missed && extraLookups < maxLookupExtraItems {
				extraLookups++
				fetched, gerr := b.catalog.Get(ctx, scope, k.system, k.itemType, k.id)
				if gerr == nil {
					extraCache[k] = fetched
					item, ok = fetched, true
				} else if errors.Is(gerr, catalog.ErrNotFound) {
					extraMiss[k] = struct{}{}
				} else {
					return actorAffinity{}, gerr
				}
			}
		}
		if !ok {
			continue
		}
		for _, tag := range item.Tags {
			aff.tags[tag] += w
		}
		for _, creator := range item.Creators {
			aff.creators[creator] += w
		}
	}
	return aff, nil
}

func scoreAffinity(item catalog.Item, aff actorAffinity) (tagScore, creatorScore float64) {
	if len(item.Tags) > 0 && len(aff.tags) > 0 {
		var sum float64
		for _, t := range item.Tags {
			sum += aff.tags[t]
		}
		tagScore = sum / math.Sqrt(float64(len(item.Tags)))
	}
	if len(item.Creators) > 0 && len(aff.creators) > 0 {
		var sum float64
		for _, c := range item.Creators {
			sum += aff.creators[c]
		}
		creatorScore = 1.5 * sum / math.Sqrt(float64(len(item.Creators)))
	}
	return tagScore, creatorScore
}

// Recommend scores candidate active catalog items using the user's or visitor's
// tag and creator affinity plus a popularity prior, honoring ExcludeIDs and
// ExcludeSeen, and falling back to popularity on cold start.
func (b *Baseline) Recommend(ctx context.Context, scope string, q RecommendQuery) (RecommendResult, error) {
	if b.catalog == nil {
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

	now := b.now().UTC().Truncate(time.Microsecond)
	page, err := b.catalog.List(ctx, scope, catalog.ListFilter{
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
		return RecommendResult{}, err
	}
	items := page.Items

	index := make(map[itemKey]catalog.Item, len(items))
	for _, it := range items {
		index[keyForItem(it)] = it
	}

	aff, err := b.buildActorAffinity(ctx, scope, q.UserID, q.AnonymousID, q.System, q.Type, index, now)
	if err != nil {
		return RecommendResult{}, err
	}
	popScores, err := b.loadPopularityScores(ctx, scope, q.System, q.Type, DefaultRankingsWindow, now)
	if err != nil {
		return RecommendResult{}, err
	}

	excludeIDs := make(map[string]struct{}, len(q.ExcludeIDs))
	for _, id := range q.ExcludeIDs {
		excludeIDs[id] = struct{}{}
	}

	cands := make([]scoredCandidate, 0, len(items))
	for _, it := range items {
		k := keyForItem(it)
		if _, excluded := excludeIDs[it.ID]; excluded {
			continue
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(it) {
			continue
		}
		if q.ExcludeSeen {
			if _, seen := aff.seenKeys[k]; seen {
				continue
			}
		}
		if q.ExcludeHidden {
			if _, hidden := aff.hiddenKeys[k]; hidden {
				continue
			}
		}

		tagScore, creatorScore := scoreAffinity(it, aff)
		pop := popScores[k]
		popPrior := 0.25 * math.Log1p(pop)
		total := tagScore + creatorScore + popPrior

		reason := "recent"
		switch {
		case creatorScore > 0 && creatorScore >= tagScore:
			reason = "creator_affinity"
		case tagScore > 0:
			reason = "tag_affinity"
		case pop > 0:
			reason = windowReason(DefaultRankingsWindow)
		}
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  total,
			reason: reason,
		})
	}
	sortCandidates(cands)
	total := len(cands)
	var facetCounts map[string][]FacetCount
	if ds, ok := b.catalog.(catalog.DiscoveryStore); ok {
		var extra []map[itemKey]struct{}
		if q.ExcludeSeen {
			extra = append(extra, aff.seenKeys)
		}
		if q.ExcludeHidden {
			extra = append(extra, aff.hiddenKeys)
		}
		mergedExcl := clampBrowseExcludeIDs(mergeExcludeIDs(q.ExcludeIDs, extra...))
		if sqlTotal, sqlFacets, cerr := ds.CountAndFacets(ctx, scope, catalog.BrowseQuery{
			System:             q.System,
			Type:               q.Type,
			Tags:               q.Tags,
			Creators:           q.Creators,
			Language:           q.Language,
			AllowedAccessTiers: q.AllowedAccessTiers,
			Country:            q.Country,
			ExcludeIDs:         mergedExcl,
			Filter:             q.Filter,
			FacetsRequested:    q.FacetsRequested,
		}); cerr == nil {
			total = sqlTotal
			facetCounts = sqlFacets
		}
	} else if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
	}
	ranked := toRankedPage(cands, q.Offset, q.Limit)
	return RecommendResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       ModelBaselineAffinity,
		GeneratedAt: now,
	}, nil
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

// Search scores active catalog items by keyword, tag, and creator relevance,
// or browses filtered active catalog items when Query is empty, supporting
// explicit sort orders, offset pagination, exact totals, and facet counts.
func (b *Baseline) Search(ctx context.Context, scope string, q SearchQuery) (SearchResult, error) {
	if b.catalog == nil {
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

	now := b.now().UTC().Truncate(time.Microsecond)
	excludeIDs := make(map[string]struct{}, len(q.ExcludeIDs))
	for _, id := range q.ExcludeIDs {
		excludeIDs[id] = struct{}{}
	}

	// Empty-query browse mode.
	if q.Query == "" {
		if popWin, allTime, isPop := popularitySortWindow(q.Sort); isPop {
			rkRes, rerr := b.Rankings(ctx, scope, RankingsQuery{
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
				return SearchResult{}, rerr
			}
			return SearchResult{
				RequestID:   rkRes.RequestID,
				Items:       rkRes.Items,
				Total:       rkRes.Total,
				HasMore:     rkRes.HasMore,
				FacetCounts: rkRes.FacetCounts,
				Model:       ModelBaselineSearch,
				GeneratedAt: now,
			}, nil
		}

		var seenKeys, hiddenKeys map[itemKey]struct{}
		if (q.ExcludeSeen || q.ExcludeHidden) && (q.UserID != "" || q.AnonymousID != "") && b.behavior != nil {
			seenKeys, hiddenKeys, err = b.loadActorExclusions(ctx, scope, q.UserID, q.AnonymousID, q.System, q.Type)
			if err != nil {
				return SearchResult{}, err
			}
		}

		if ds, ok := b.catalog.(catalog.DiscoveryStore); ok {
			var extra []map[itemKey]struct{}
			if q.ExcludeSeen {
				extra = append(extra, seenKeys)
			}
			if q.ExcludeHidden {
				extra = append(extra, hiddenKeys)
			}
			mergedExcl := clampBrowseExcludeIDs(mergeExcludeIDs(q.ExcludeIDs, extra...))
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
				return SearchResult{}, berr
			}
			reason := sortReason(q.Sort)
			cands := make([]scoredCandidate, len(br.Items))
			for i, it := range br.Items {
				cands[i] = scoredCandidate{item: it, score: 1.0, reason: reason}
			}
			ranked := toRankedItems(cands, q.Limit)
			return SearchResult{
				RequestID:   newRequestID(),
				Items:       ranked,
				Total:       br.Total,
				HasMore:     q.Offset+len(ranked) < br.Total,
				FacetCounts: br.FacetCounts,
				Model:       ModelBaselineSearch,
				GeneratedAt: now,
			}, nil
		}

		page, err := b.catalog.List(ctx, scope, catalog.ListFilter{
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
			return SearchResult{}, err
		}
		reason := sortReason(q.Sort)
		cands := make([]scoredCandidate, 0, len(page.Items))
		for _, it := range page.Items {
			k := keyForItem(it)
			if _, excluded := excludeIDs[it.ID]; excluded {
				continue
			}
			if q.ExcludeSeen {
				if _, seen := seenKeys[k]; seen {
					continue
				}
			}
			if q.ExcludeHidden {
				if _, hidden := hiddenKeys[k]; hidden {
					continue
				}
			}
			if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
				continue
			}
			if q.Filter != nil && !q.Filter.Matches(it) {
				continue
			}
			cands = append(cands, scoredCandidate{item: it, score: 1.0, reason: reason})
		}
		sortCandidatesByMode(cands, q.Sort, q.RandomSeed)
		total := len(cands)
		ranked := toRankedPage(cands, q.Offset, q.Limit)
		var facetCounts map[string][]FacetCount
		if len(q.FacetsRequested) > 0 {
			facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
		}
		return SearchResult{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       total,
			HasMore:     q.Offset+len(ranked) < total,
			FacetCounts: facetCounts,
			Model:       ModelBaselineSearch,
			GeneratedAt: now,
		}, nil
	}

	// Prefer store-native indexed multi-language lexical/fuzzy search when
	// available (e.g. *catalog/postgres.Store), preserving its tier scoring and
	// fusing with popularity and personal affinity via RRF.
	if ls, ok := b.catalog.(catalog.LexicalSearcher); ok {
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
			return SearchResult{}, err
		}

		index := make(map[itemKey]catalog.Item, len(hits))
		filteredHits := make([]catalog.LexicalSearchHit, 0, len(hits))
		for _, h := range hits {
			if _, excluded := excludeIDs[h.Item.ID]; excluded {
				continue
			}
			if !matchesAccessAndCountry(h.Item, q.AllowedAccessTiers, q.Country) {
				continue
			}
			if q.Filter != nil && !q.Filter.Matches(h.Item) {
				continue
			}
			index[keyForItem(h.Item)] = h.Item
			filteredHits = append(filteredHits, h)
		}

		aff, err := b.buildActorAffinity(ctx, scope, q.UserID, q.AnonymousID, q.System, q.Type, index, now)
		if err != nil {
			return SearchResult{}, err
		}
		if q.ExcludeSeen || q.ExcludeHidden {
			kept := filteredHits[:0]
			for _, h := range filteredHits {
				k := keyForItem(h.Item)
				if q.ExcludeSeen {
					if _, seen := aff.seenKeys[k]; seen {
						continue
					}
				}
				if q.ExcludeHidden {
					if _, hidden := aff.hiddenKeys[k]; hidden {
						continue
					}
				}
				kept = append(kept, h)
			}
			filteredHits = kept
		}

		popWin, popAllTime, isPopSort := popularitySortWindow(q.Sort)
		var popScores map[itemKey]float64
		if isPopSort && popAllTime {
			popScores, err = b.loadPopularityScoresRange(ctx, scope, q.System, q.Type, time.Time{}, time.Time{}, false, now)
		} else if isPopSort {
			popScores, err = b.loadPopularityScores(ctx, scope, q.System, q.Type, popWin, now)
		} else {
			popScores, err = b.loadPopularityScores(ctx, scope, q.System, q.Type, DefaultRankingsWindow, now)
		}
		if err != nil {
			return SearchResult{}, err
		}

		type hitSignals struct {
			aff float64
			pop float64
		}
		sigs := make([]hitSignals, len(filteredHits))
		var affOrder, popOrder []int
		for i, h := range filteredHits {
			ts, cs := scoreAffinity(h.Item, aff)
			sigs[i].aff = ts + cs
			sigs[i].pop = popScores[keyForItem(h.Item)]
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
			if isPopSort {
				score = sigs[i].pop
			} else {
				if r, ok := affRank[i]; ok {
					score += 0.05 * (rrfK / (rrfK + float64(r)))
				}
				if r, ok := popRank[i]; ok {
					score += 0.02 * (rrfK / (rrfK + float64(r)))
				}
			}
			reason := h.Reason
			if reason == "" {
				reason = "keyword_match"
			}
			cands = append(cands, scoredCandidate{
				item:   h.Item,
				score:  score,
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
		return SearchResult{
			RequestID:   newRequestID(),
			Items:       ranked,
			Total:       total,
			HasMore:     q.Offset+len(ranked) < total,
			FacetCounts: facetCounts,
			Model:       ModelBaselineSearch,
			GeneratedAt: now,
		}, nil
	}

	page, err := b.catalog.List(ctx, scope, catalog.ListFilter{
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
		return SearchResult{}, err
	}
	items := page.Items

	index := make(map[itemKey]catalog.Item, len(items))
	for _, it := range items {
		index[keyForItem(it)] = it
	}
	aff, err := b.buildActorAffinity(ctx, scope, q.UserID, q.AnonymousID, q.System, q.Type, index, now)
	if err != nil {
		return SearchResult{}, err
	}

	popWin, popAllTime, isPopSort := popularitySortWindow(q.Sort)
	var popScores map[itemKey]float64
	if isPopSort {
		if popAllTime {
			popScores, err = b.loadPopularityScoresRange(ctx, scope, q.System, q.Type, time.Time{}, time.Time{}, false, now)
		} else {
			popScores, err = b.loadPopularityScores(ctx, scope, q.System, q.Type, popWin, now)
		}
		if err != nil {
			return SearchResult{}, err
		}
	}

	queryLower := strings.ToLower(q.Query)
	tokens := tokenize(q.Query)
	if len(tokens) == 0 {
		tokens = []string{queryLower}
	}

	cands := make([]scoredCandidate, 0)
	for _, it := range items {
		k := keyForItem(it)
		if _, excluded := excludeIDs[it.ID]; excluded {
			continue
		}
		if q.ExcludeSeen {
			if _, seen := aff.seenKeys[k]; seen {
				continue
			}
		}
		if q.ExcludeHidden {
			if _, hidden := aff.hiddenKeys[k]; hidden {
				continue
			}
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		if q.Filter != nil && !q.Filter.Matches(it) {
			continue
		}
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
		if kwScore <= 0 {
			continue
		}

		score := kwScore
		if isPopSort {
			score = popScores[k]
		} else {
			tagScore, creatorScore := scoreAffinity(it, aff)
			boost := 0.35 * math.Log1p(tagScore+creatorScore)
			score = kwScore + boost
		}
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  score,
			reason: "keyword_match",
		})
	}
	sortCandidatesByMode(cands, q.Sort, q.RandomSeed)
	total := len(cands)
	ranked := toRankedPage(cands, q.Offset, q.Limit)
	var facetCounts map[string][]FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = catalog.ComputeFacetCounts(candidateItems(cands), q.FacetsRequested)
	}
	return SearchResult{
		RequestID:   newRequestID(),
		Items:       ranked,
		Total:       total,
		HasMore:     q.Offset+len(ranked) < total,
		FacetCounts: facetCounts,
		Model:       ModelBaselineSearch,
		GeneratedAt: now,
	}, nil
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
