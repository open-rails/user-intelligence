package recommend

import (
	"context"
	"math"
	"slices"
	"sort"
	"time"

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
// built on top of catalog.Store, BehaviorReader, and the shared Orchestrator.
type Baseline struct {
	*Orchestrator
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
	b.Orchestrator = NewOrchestrator(OrchestratorConfig{
		Catalog:  b.catalog,
		Provider: &baselineProvider{b: b},
		Now:      b.now,
	})
	return b
}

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

func keyForSubject(sub *behavior.Subject) itemKey {
	return itemKey{system: sub.System, itemType: sub.Type, id: sub.ID}
}

func (b *Baseline) isHideEvent(k behavior.Kind) (bool, string) {
	if b != nil && b.schema != nil {
		if rule, ok := b.schema.Resolve(k); ok && rule.Exclude {
			valKey := "value"
			if rule.PropertyMap != nil && rule.PropertyMap.Value != "" {
				valKey = rule.PropertyMap.Value
			}
			return true, valKey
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

type baselineProvider struct {
	b *Baseline
}

func (p *baselineProvider) Available() bool { return true }

func (p *baselineProvider) Models() ModelNames {
	return ModelNames{
		Popularity: ModelBaselinePopularity,
		Affinity:   ModelBaselineAffinity,
		Search:     ModelBaselineSearch,
		Similar:    ModelBaselineSimilar,
	}
}

func (p *baselineProvider) PriorWindow() time.Duration {
	return DefaultRankingsWindow
}

func (p *baselineProvider) Popularity(ctx context.Context, req PopularityRequest) (PopularityData, error) {
	var (
		since  time.Time
		before time.Time
		decay  bool
		reason string
	)
	switch {
	case req.AllTime:
		reason = "popular_all_time"
	case req.From != nil:
		reason = "popular_range"
		since = *req.From
		if req.To != nil {
			before = *req.To
		}
	default:
		reason = windowReason(req.Window)
		since = req.Now.Add(-req.Window)
		decay = true
	}

	if p.b.behavior == nil {
		return PopularityData{Reason: reason}, nil
	}

	events, err := p.b.behavior.ListSubjectEvents(ctx, req.Scope, behavior.ListOptions{
		SubjectSystem: req.System,
		SubjectType:   req.Type,
		Since:         since,
		Before:        before,
		Limit:         maxScopeRankingEvents,
	})
	if err != nil {
		return PopularityData{}, err
	}

	scores := make(map[itemKey]float64)
	for _, ev := range events {
		if ev.Subject == nil {
			continue
		}
		refNow := req.Now
		if !decay {
			refNow = ev.OccurredAt
		}
		if w := p.b.weightForEvent(ev, refNow); w != 0 {
			scores[keyForSubject(ev.Subject)] += w
		}
	}

	entries := make([]PopularityEntry, 0, len(scores))
	for k, sc := range scores {
		if sc <= 0 {
			delete(scores, k)
			continue
		}
		entries = append(entries, PopularityEntry{
			System: k.system,
			Type:   k.itemType,
			ID:     k.id,
			Score:  sc,
		})
	}
	return PopularityData{
		Entries: entries,
		Reason:  reason,
		Lookup: func(it catalog.Item) (float64, uint64, bool) {
			sc, ok := scores[keyForItem(it)]
			return sc, 0, ok
		},
	}, nil
}

func (p *baselineProvider) ActorSignals(ctx context.Context, req ActorRequest) (ActorSignals, error) {
	if p.b.behavior == nil || (req.UserID == "" && req.AnonymousID == "") {
		return ActorSignals{}, nil
	}
	limit := maxUserHistoryEvents
	if req.ExcludeSeen || req.ExcludeHidden {
		limit = behavior.MaxListLimit
	}
	opts := behavior.ListOptions{
		SubjectSystem: req.System,
		SubjectType:   req.Type,
		Limit:         limit,
	}
	var (
		events []behavior.Event
		err    error
	)
	if req.UserID != "" {
		events, err = p.b.behavior.ListByUser(ctx, req.Scope, req.UserID, opts)
	} else {
		events, err = p.b.behavior.ListByVisitor(ctx, req.Scope, req.AnonymousID, opts)
	}
	if err != nil {
		return ActorSignals{}, err
	}

	seenKeys, hiddenKeys := p.b.computeExclusions(events)
	var extra []map[itemKey]struct{}
	if req.ExcludeSeen {
		extra = append(extra, seenKeys)
	}
	if req.ExcludeHidden {
		extra = append(extra, hiddenKeys)
	}
	exclIDs := mergeExcludeIDs(nil, extra...)

	sig := ActorSignals{
		ExcludeIDs: exclIDs,
		IsExcluded: func(it catalog.Item) bool {
			k := keyForItem(it)
			if req.ExcludeSeen {
				if _, seen := seenKeys[k]; seen {
					return true
				}
			}
			if req.ExcludeHidden {
				if _, hidden := hiddenKeys[k]; hidden {
					return true
				}
			}
			return false
		},
	}

	if !req.NeedAffinity || len(events) == 0 {
		return sig, nil
	}

	affEvents := events
	if len(affEvents) > maxUserHistoryEvents {
		affEvents = affEvents[:maxUserHistoryEvents]
	}

	// Collect unique subject IDs to hydrate in one batch via ListByIDs.
	idSet := make(map[string]struct{}, len(affEvents))
	ids := make([]string, 0, len(affEvents))
	for _, ev := range affEvents {
		if ev.Subject == nil || ev.Subject.ID == "" {
			continue
		}
		if p.b.weightForEvent(ev, req.Now) == 0 {
			continue
		}
		if _, dup := idSet[ev.Subject.ID]; dup {
			continue
		}
		idSet[ev.Subject.ID] = struct{}{}
		ids = append(ids, ev.Subject.ID)
		if len(ids) >= catalog.MaxListByIDs {
			break
		}
	}

	byKey := make(map[itemKey]catalog.Item, len(ids))
	if len(ids) > 0 && p.b.catalog != nil {
		items, lerr := p.b.catalog.ListByIDs(ctx, req.Scope, ids, catalog.ListFilter{
			System:     req.System,
			Type:       req.Type,
			ActiveOnly: false,
		})
		if lerr != nil {
			return ActorSignals{}, lerr
		}
		for _, it := range items {
			byKey[keyForItem(it)] = it
		}
	}

	tags := make(map[string]float64)
	creators := make(map[string]float64)
	for _, ev := range affEvents {
		if ev.Subject == nil {
			continue
		}
		w := p.b.weightForEvent(ev, req.Now)
		if w == 0 {
			continue
		}
		item, ok := byKey[keyForSubject(ev.Subject)]
		if !ok {
			continue
		}
		for _, tag := range item.Tags {
			tags[tag] += w
		}
		for _, creator := range item.Creators {
			creators[creator] += w
		}
	}
	sig.Tags = tags
	sig.Creators = creators
	sig.HasHistory = len(tags) > 0 || len(creators) > 0
	return sig, nil
}

func (p *baselineProvider) CoEngagement(_ context.Context, _ string, _ catalog.Item, _ time.Time) (CoEngagementData, error) {
	return CoEngagementData{}, nil
}
