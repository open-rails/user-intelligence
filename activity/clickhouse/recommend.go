package clickhouse

import (
	"context"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/recommend"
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

// WithRecommenderCacheTTL overrides the singleflight cache TTL for ListKinds,
// Popularity, and CoEngagement queries (default 2m). Pass <= 0 to disable caching.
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

// Recommender implements recommend.Engine over ClickHouse activity/rollups and
// catalog.Store by embedding recommend.Orchestrator with a ClickHouse
// SignalProvider, falling back transparently to a fallback recommend.Engine
// (recommend.Baseline by default) whenever ClickHouse is unavailable or cold.
type Recommender struct {
	*recommend.Orchestrator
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

	popCache *recommend.TTLCache[string, []activity.ContentPopularity]
	coCache  *recommend.TTLCache[string, []CoEngagedContent]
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
		popCache:       recommend.NewTTLCache[string, []activity.ContentPopularity](maxCacheEntries),
		coCache:        recommend.NewTTLCache[string, []CoEngagedContent](maxCacheEntries),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	if r.fallback == nil && r.catalog != nil {
		r.fallback = recommend.NewBaseline(r.catalog, nil, recommend.WithNow(r.now))
	}
	r.Orchestrator = recommend.NewOrchestrator(recommend.OrchestratorConfig{
		Catalog:       r.catalog,
		Provider:      &clickhouseSignalProvider{r: r},
		Fallback:      r.fallback,
		FallbackErr:   ErrDown,
		Now:           r.now,
		KindsCacheTTL: r.cacheTTL,
	})
	return r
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

func (r *Recommender) cachedListKinds(ctx context.Context, _ catalog.IDLookupStore, scope, system string, now time.Time) ([]string, error) {
	return r.Orchestrator.CachedListKinds(ctx, scope, system, now)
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
	if r.cacheTTL <= 0 || r.popCache == nil {
		return ch.Popularity(ctx, scope, q)
	}
	key := popularityCacheKey(scope, q)
	return r.popCache.GetOrLoad(key, key, scope, r.cacheTTL, now, func() ([]activity.ContentPopularity, error) {
		return ch.Popularity(ctx, scope, q)
	})
}

func (r *Recommender) windowBounds(window time.Duration, now time.Time) (from, until time.Time, trending bool) {
	today := utcDay(now)
	until = today.AddDate(0, 0, 1)
	days := max(int(math.Ceil(window.Hours()/24)), 1)
	from = today.AddDate(0, 0, -(days - 1))
	trending = window <= r.trendingMax
	return from, until, trending
}

func (r *Recommender) popularityBounds(req recommend.PopularityRequest) (from, until time.Time, allTime, trending bool, popReason string) {
	switch {
	case req.AllTime:
		return time.Time{}, time.Time{}, true, false, "popular_all_time"
	case req.From != nil:
		fromDay := utcDay(*req.From)
		var untilDay time.Time
		if req.To != nil {
			toUTC := req.To.UTC()
			untilDay = utcDay(toUTC)
			if !toUTC.Equal(untilDay) || !untilDay.After(fromDay) {
				untilDay = untilDay.AddDate(0, 0, 1)
			}
		} else {
			untilDay = utcDay(req.Now).AddDate(0, 0, 1)
		}
		return fromDay, untilDay, false, false, "popular_range"
	default:
		f, u, tr := r.windowBounds(req.Window, req.Now)
		return f, u, false, tr, recommend.WindowReason(req.Window)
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
	if len(ids) == 0 {
		return map[uuid.UUID]catalog.Item{}, nil
	}
	items, err := idStore.ListByIDs(ctx, scope, ids, catalog.ListFilter{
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

// --- recommend.SignalProvider implementation for ClickHouse ---

type clickhouseSignalProvider struct {
	r *Recommender
}

func (p *clickhouseSignalProvider) Available() bool {
	return p.r.activeStore() != nil
}

func (p *clickhouseSignalProvider) Models() recommend.ModelNames {
	return recommend.ModelNames{
		Popularity: ModelPopularity,
		Affinity:   ModelAffinity,
		Search:     ModelSearch,
		Similar:    ModelSimilar,
	}
}

func (p *clickhouseSignalProvider) PriorWindow() time.Duration {
	return defaultPriorWindow
}

func (p *clickhouseSignalProvider) Popularity(ctx context.Context, req recommend.PopularityRequest) (recommend.PopularityData, error) {
	ch := p.r.activeStore()
	if ch == nil {
		return recommend.PopularityData{}, recommend.ErrSignalUnavailable
	}
	valTable, err := p.r.loadValues(ctx, req.Scope)
	if err != nil {
		p.r.log.Warn("user-intelligence: load outcome values failed; falling back", "scope", req.Scope, "err", err)
		return recommend.PopularityData{}, recommend.ErrSignalUnavailable
	}
	quality := qualityForKinds(req.Kinds, valTable, p.r.segment)
	if len(quality) == 0 {
		return recommend.PopularityData{RequireWarm: !req.ForPrior}, nil
	}

	from, until, allTime, trending, popReason := p.r.popularityBounds(req)
	var gated []activity.GatedDays
	if p.r.gatedDays != nil {
		g, gerr := p.r.gatedDays(ctx, req.Scope, req.Language, from, until)
		if gerr != nil {
			if !req.ForPrior {
				p.r.log.Warn("user-intelligence: load gated days failed; falling back", "scope", req.Scope, "err", gerr)
				return recommend.PopularityData{}, recommend.ErrSignalUnavailable
			}
		} else {
			gated = g
		}
	}

	popQ := activity.PopularityQuery{
		Domain:   p.r.domain,
		Language: req.Language,
		AllTime:  allTime,
		Quality:  quality,
		Strong:   defaultStrongThreshold,
		Gated:    gated,
	}
	if !allTime {
		popQ.Windows = []time.Time{from}
		popQ.Until = until
	}
	popRows, err := p.r.cachedPopularity(ctx, ch, req.Scope, popQ, req.Now)
	if err != nil {
		if req.ForPrior {
			return recommend.PopularityData{}, nil
		}
		p.r.log.Warn("user-intelligence: ClickHouse popularity query failed; falling back", "scope", req.Scope, "err", err)
		return recommend.PopularityData{}, recommend.ErrSignalUnavailable
	}

	popByContent := indexPopularity(popRows)
	entries := make([]recommend.PopularityEntry, 0, len(popRows))
	for _, row := range popRows {
		if len(row.Score) == 0 {
			continue
		}
		var opens uint64
		if len(row.Opens) > 0 {
			opens = row.Opens[0]
		}
		entries = append(entries, recommend.PopularityEntry{
			Type:  row.ContentKind,
			ID:    row.ContentID,
			Score: row.Score[0],
			Opens: opens,
		})
	}

	var adjust func(it catalog.Item, raw float64) float64
	if trending && !req.ForPrior {
		adjust = func(it catalog.Item, raw float64) float64 {
			var liveFrom time.Time
			if it.PublishedAt != nil {
				liveFrom = *it.PublishedAt
			}
			return TrendingScore(raw, liveFrom, from, req.Now)
		}
	}

	return recommend.PopularityData{
		Entries:     entries,
		Reason:      popReason,
		RequireWarm: !req.ForPrior,
		AdjustScore: adjust,
		Lookup: func(it catalog.Item) (float64, uint64, bool) {
			cid := activity.ContentUUID(req.Scope, it.Type, it.ID).String()
			row, ok := popByContent[contentKey{kind: it.Type, id: cid}]
			if !ok || len(row.Score) == 0 {
				return 0, 0, false
			}
			var opens uint64
			if len(row.Opens) > 0 {
				opens = row.Opens[0]
			}
			return row.Score[0], opens, true
		},
	}, nil
}

func (p *clickhouseSignalProvider) ActorSignals(ctx context.Context, req recommend.ActorRequest) (recommend.ActorSignals, error) {
	ch := p.r.activeStore()
	if ch == nil {
		return recommend.ActorSignals{}, recommend.ErrSignalUnavailable
	}
	subjects, links, err := p.r.resolveActorSubjects(ctx, req.Scope, req.UserID, req.AnonymousID)
	if err != nil {
		p.r.log.Warn("user-intelligence: resolve actor links failed; falling back", "scope", req.Scope, "err", err)
		return recommend.ActorSignals{}, recommend.ErrSignalUnavailable
	}
	if len(subjects) == 0 {
		return recommend.ActorSignals{}, nil
	}

	from := utcDay(req.Now.Add(-p.r.affinityWindow))
	to := utcDay(req.Now).AddDate(0, 0, 1)

	if !req.NeedAffinity {
		exclSeen, exclHidden, err := ch.SubjectExclusions(ctx, req.Scope, subjects, links, from, to, req.ExcludeSeen, req.ExcludeHidden, MaxExcludedContentIDs)
		if err != nil {
			p.r.log.Warn("user-intelligence: ClickHouse exclusions query failed; falling back", "scope", req.Scope, "err", err)
			return recommend.ActorSignals{}, recommend.ErrSignalUnavailable
		}
		return recommend.ActorSignals{
			ExcludeIDs: mergeUUIDExclusions(nil, req.ExcludeSeen, exclSeen, req.ExcludeHidden, exclHidden),
			IsExcluded: makeUUIDExcluder(req.Scope, req.ExcludeSeen, exclSeen, req.ExcludeHidden, exclHidden, nil),
		}, nil
	}

	outcomes, exclSeen, exclHidden, err := p.r.loadOutcomesWithExclusions(ctx, ch, req.Scope, subjects, links, from, to, req.ExcludeSeen, req.ExcludeHidden)
	if err != nil {
		p.r.log.Warn("user-intelligence: ClickHouse outcomes query failed; falling back", "scope", req.Scope, "err", err)
		return recommend.ActorSignals{}, recommend.ErrSignalUnavailable
	}

	exclIDs := mergeUUIDExclusions(nil, req.ExcludeSeen, exclSeen, req.ExcludeHidden, exclHidden)
	if len(outcomes) == 0 {
		return recommend.ActorSignals{
			HasHistory: false,
			ExcludeIDs: exclIDs,
			IsExcluded: makeUUIDExcluder(req.Scope, req.ExcludeSeen, exclSeen, req.ExcludeHidden, exclHidden, nil),
		}, nil
	}

	valTable, err := p.r.loadValues(ctx, req.Scope)
	if err != nil {
		p.r.log.Warn("user-intelligence: load outcome values failed; falling back", "scope", req.Scope, "err", err)
		return recommend.ActorSignals{}, recommend.ErrSignalUnavailable
	}

	byUUID, err := p.r.hydrateOutcomeItems(ctx, p.r.catalog, req.Scope, req.System, req.Type, outcomes)
	if err != nil {
		return recommend.ActorSignals{}, err
	}
	aff := buildClickHouseAffinity(outcomes, byUUID, valTable, p.r.segment)

	var negSet map[uuid.UUID]struct{}
	if req.ExcludeNegative {
		negSet = aff.negative
		exclIDs = appendUUIDSet(exclIDs, aff.negative)
	}
	return recommend.ActorSignals{
		HasHistory: true,
		Tags:       aff.tags,
		Creators:   aff.creators,
		ExcludeIDs: exclIDs,
		IsExcluded: makeUUIDExcluder(req.Scope, req.ExcludeSeen, exclSeen, req.ExcludeHidden, exclHidden, negSet),
	}, nil
}

func (p *clickhouseSignalProvider) CoEngagement(ctx context.Context, scope string, seed catalog.Item, now time.Time) (recommend.CoEngagementData, error) {
	ch := p.r.activeStore()
	if ch == nil {
		return recommend.CoEngagementData{}, recommend.ErrSignalUnavailable
	}
	from := utcDay(now.Add(-p.r.affinityWindow))
	to := utcDay(now).AddDate(0, 0, 1)
	seedUUID := activity.ContentUUID(scope, seed.Type, seed.ID)

	coRows, err := p.r.cachedCoEngagement(ctx, ch, scope, seedUUID, from, to, now)
	if err != nil {
		p.r.log.Warn("user-intelligence: ClickHouse co-engagement query failed; falling back", "scope", scope, "err", err)
		return recommend.CoEngagementData{}, recommend.ErrSignalUnavailable
	}
	coReadersByKey := make(map[contentKey]uint64, len(coRows))
	items := make([]recommend.CoEngagedItem, len(coRows))
	for i, row := range coRows {
		coReadersByKey[contentKey{kind: row.ContentKind, id: row.ContentID}] = row.CoReaders
		items[i] = recommend.CoEngagedItem{
			Type:      row.ContentKind,
			ID:        row.ContentID,
			CoReaders: row.CoReaders,
		}
	}
	return recommend.CoEngagementData{
		Items: items,
		Lookup: func(it catalog.Item) uint64 {
			cid := activity.ContentUUID(scope, it.Type, it.ID).String()
			return coReadersByKey[contentKey{kind: it.Type, id: cid}]
		},
	}, nil
}

// --- ClickHouse-specific affinity & key helpers ---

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

func makeUUIDExcluder(scope string, includeSeen bool, seen map[uuid.UUID]struct{}, includeHidden bool, hidden map[uuid.UUID]struct{}, negative map[uuid.UUID]struct{}) func(catalog.Item) bool {
	if (!includeSeen || len(seen) == 0) && (!includeHidden || len(hidden) == 0) && len(negative) == 0 {
		return nil
	}
	return func(it catalog.Item) bool {
		cid := activity.ContentUUID(scope, it.Type, it.ID)
		if len(negative) > 0 {
			if _, neg := negative[cid]; neg {
				return true
			}
		}
		if includeSeen && len(seen) > 0 {
			if _, s := seen[cid]; s {
				return true
			}
		}
		if includeHidden && len(hidden) > 0 {
			if _, h := hidden[cid]; h {
				return true
			}
		}
		return false
	}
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
