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
		for k, w := range weights {
			b.weights[k] = w
		}
	}
}

// Baseline is User Intelligence's deterministic default implementation of Engine
// built directly on top of catalog.Store and BehaviorReader.
type Baseline struct {
	catalog  catalog.Store
	behavior BehaviorReader
	now      func() time.Time
	halfLife time.Duration
	weights  map[behavior.Kind]float64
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
	}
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
	w, ok := b.weights[ev.Event]
	if !ok {
		w = 0.5
	}
	if w <= 0 {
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
		out[i] = RankedItem{
			System: c.item.System,
			Type:   c.item.Type,
			ID:     c.item.ID,
			Score:  roundScore(c.score),
			Reason: c.reason,
		}
	}
	return out
}

func (b *Baseline) loadPopularityScores(ctx context.Context, scope, system, kind string, window time.Duration, now time.Time) (map[itemKey]float64, error) {
	scores := make(map[itemKey]float64)
	if b.behavior == nil {
		return scores, nil
	}
	events, err := b.behavior.ListSubjectEvents(ctx, scope, behavior.ListOptions{
		SubjectSystem: system,
		SubjectType:   kind,
		Since:         now.Add(-window),
		Limit:         maxScopeRankingEvents,
	})
	if err != nil {
		return nil, err
	}
	for _, ev := range events {
		if ev.Subject == nil {
			continue
		}
		if w := b.weightForEvent(ev, now); w > 0 {
			scores[keyForSubject(ev.Subject)] += w
		}
	}
	return scores, nil
}

// Rankings ranks active catalog items by weighted, age-decayed behavioral signals
// within q.Window, falling back deterministically to newest active catalog items
// when behavioral signals are sparse.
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
	page, err := b.catalog.List(ctx, scope, catalog.ListFilter{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		ActiveOnly:         true,
		Limit:              catalog.MaxListLimit,
	})
	if err != nil {
		return RankingsResult{}, err
	}
	items := page.Items

	popScores, err := b.loadPopularityScores(ctx, scope, q.System, q.Type, q.Window, now)
	if err != nil {
		return RankingsResult{}, err
	}

	excludeIDs := make(map[string]struct{}, len(q.ExcludeIDs))
	for _, id := range q.ExcludeIDs {
		excludeIDs[id] = struct{}{}
	}

	popReason := windowReason(q.Window)
	cands := make([]scoredCandidate, 0, len(items))
	for _, it := range items {
		if _, excluded := excludeIDs[it.ID]; excluded {
			continue
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		sc := popScores[keyForItem(it)]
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
	return RankingsResult{
		RequestID:   newRequestID(),
		Items:       toRankedItems(cands, q.Limit),
		Model:       ModelBaselinePopularity,
		GeneratedAt: now,
	}, nil
}

type actorAffinity struct {
	tags     map[string]float64
	creators map[string]float64
	seenIDs  map[string]struct{}
	seenKeys map[itemKey]struct{}
}

func (b *Baseline) buildActorAffinity(
	ctx context.Context,
	scope, userID, visitorToken, system, kind string,
	catalogIndex map[itemKey]catalog.Item,
	now time.Time,
) (actorAffinity, error) {
	aff := actorAffinity{
		tags:     make(map[string]float64),
		creators: make(map[string]float64),
		seenIDs:  make(map[string]struct{}),
		seenKeys: make(map[itemKey]struct{}),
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

	extraCache := make(map[itemKey]catalog.Item)
	extraMiss := make(map[itemKey]struct{})
	extraLookups := 0

	for _, ev := range events {
		if ev.Subject == nil {
			continue
		}
		k := keyForSubject(ev.Subject)
		aff.seenIDs[ev.Subject.ID] = struct{}{}
		aff.seenKeys[k] = struct{}{}

		w := b.weightForEvent(ev, now)
		if w <= 0 {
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
		if q.ExcludeSeen {
			if _, seen := aff.seenKeys[k]; seen {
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
	return RecommendResult{
		RequestID:   newRequestID(),
		Items:       toRankedItems(cands, q.Limit),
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
// boosted by the caller's personal affinity when UserID or VisitorToken is set.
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
	page, err := b.catalog.List(ctx, scope, catalog.ListFilter{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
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

	queryLower := strings.ToLower(q.Query)
	tokens := tokenize(q.Query)
	if len(tokens) == 0 {
		tokens = []string{queryLower}
	}

	excludeIDs := make(map[string]struct{}, len(q.ExcludeIDs))
	for _, id := range q.ExcludeIDs {
		excludeIDs[id] = struct{}{}
	}

	cands := make([]scoredCandidate, 0)
	for _, it := range items {
		if _, excluded := excludeIDs[it.ID]; excluded {
			continue
		}
		if !matchesAccessAndCountry(it, q.AllowedAccessTiers, q.Country) {
			continue
		}
		titleLower := strings.ToLower(it.Title)
		descLower := strings.ToLower(it.Description)

		var kwScore float64
		if strings.Contains(titleLower, queryLower) {
			kwScore += 6.0
		}
		for _, tok := range tokens {
			if strings.Contains(titleLower, tok) {
				kwScore += 3.0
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

		tagScore, creatorScore := scoreAffinity(it, aff)
		boost := 0.35 * math.Log1p(tagScore+creatorScore)
		cands = append(cands, scoredCandidate{
			item:   it,
			score:  kwScore + boost,
			reason: "keyword_match",
		})
	}
	sortCandidates(cands)
	return SearchResult{
		RequestID:   newRequestID(),
		Items:       toRankedItems(cands, q.Limit),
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
