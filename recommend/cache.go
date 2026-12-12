package recommend

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"golang.org/x/sync/singleflight"
)

// Default discovery cache TTLs and entry cap applied when CacheConfig fields
// are left at zero.
const (
	DefaultRankingsCacheTTL  = 45 * time.Second
	DefaultRecommendCacheTTL = 45 * time.Second
	DefaultSearchCacheTTL    = 30 * time.Second
	DefaultSimilarCacheTTL   = 45 * time.Second
	DefaultCacheMaxEntries   = 2048

	singleflightCallTimeout = 30 * time.Second
)

// CacheConfig configures bounded short-TTL singleflight caching for
// non-personalized discovery responses wrapped by NewCached.
//
// Zero TTL values default to DefaultRankingsCacheTTL (45s),
// DefaultRecommendCacheTTL (45s), DefaultSearchCacheTTL (30s), and
// DefaultSimilarCacheTTL (45s). Negative TTL values disable caching for that
// endpoint; Disabled turns off all caching and singleflight coalescing.
// MaxEntries defaults to DefaultCacheMaxEntries (2048) when <= 0.
type CacheConfig struct {
	Disabled     bool
	RankingsTTL  time.Duration
	RecommendTTL time.Duration
	SearchTTL    time.Duration
	SimilarTTL   time.Duration
	MaxEntries   int
	Now          func() time.Time
}

// CachedEngine wraps a recommend.Engine with a bounded LRU+TTL cache and
// singleflight stampede protection for strictly non-personalized discovery
// queries. Personalized requests (non-empty UserID, personalized AnonymousID,
// ExcludeIDs, ExcludeSeen, or ExcludeHidden) and errors always bypass the cache.
type CachedEngine struct {
	next         Engine
	disabled     bool
	rankingsTTL  time.Duration
	recommendTTL time.Duration
	searchTTL    time.Duration
	similarTTL   time.Duration
	now          func() time.Time

	cache    *discoveryLRU
	sf       singleflight.Group
	invalGen atomic.Uint64
}

// Compile-time check that *CachedEngine implements Engine.
var _ Engine = (*CachedEngine)(nil)

// NewCached wraps next with a bounded short-TTL singleflight discovery cache.
func NewCached(next Engine, cfg CacheConfig) *CachedEngine {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	rankingsTTL := resolveCacheTTL(cfg.RankingsTTL, DefaultRankingsCacheTTL)
	recommendTTL := resolveCacheTTL(cfg.RecommendTTL, DefaultRecommendCacheTTL)
	searchTTL := resolveCacheTTL(cfg.SearchTTL, DefaultSearchCacheTTL)
	similarTTL := resolveCacheTTL(cfg.SimilarTTL, DefaultSimilarCacheTTL)
	maxEntries := cfg.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultCacheMaxEntries
	}
	disabled := cfg.Disabled || (rankingsTTL <= 0 && recommendTTL <= 0 && searchTTL <= 0 && similarTTL <= 0)
	return &CachedEngine{
		next:         next,
		disabled:     disabled,
		rankingsTTL:  rankingsTTL,
		recommendTTL: recommendTTL,
		searchTTL:    searchTTL,
		similarTTL:   similarTTL,
		now:          now,
		cache:        newDiscoveryLRU(maxEntries),
	}
}

func resolveCacheTTL(v, def time.Duration) time.Duration {
	if v == 0 {
		return def
	}
	if v < 0 {
		return 0
	}
	return v
}

// Unwrap returns the underlying recommend.Engine.
func (c *CachedEngine) Unwrap() Engine {
	if c == nil {
		return nil
	}
	return c.next
}

// Len returns the number of entries currently stored in the cache.
func (c *CachedEngine) Len() int {
	if c == nil || c.cache == nil {
		return 0
	}
	return c.cache.len()
}

// InvalidateScope evicts all cached discovery entries for scope and prevents
// concurrent in-flight reads started before invalidation from repopulating
// stale snapshots.
func (c *CachedEngine) InvalidateScope(scope string) {
	if c == nil || c.cache == nil {
		return
	}
	c.invalGen.Add(1)
	if norm, err := catalog.ValidateScope(scope); err == nil {
		c.cache.invalidateScope(norm)
	}
}

// Clear evicts all cached discovery entries across all scopes.
func (c *CachedEngine) Clear() {
	if c == nil || c.cache == nil {
		return
	}
	c.invalGen.Add(1)
	c.cache.clear()
}

// Rankings serves anonymous/global rankings through the bounded singleflight
// cache and bypasses it for any personalized or exclusion-filtered query.
func (c *CachedEngine) Rankings(ctx context.Context, scope string, q RankingsQuery) (RankingsResult, error) {
	if c.next == nil {
		return RankingsResult{}, fmt.Errorf("%w: underlying recommend engine is required", ErrInvalid)
	}
	if c.disabled || c.rankingsTTL <= 0 || !rankingsQueryCacheableRaw(q) {
		return c.next.Rankings(ctx, scope, q)
	}
	normScope, err := catalog.ValidateScope(scope)
	if err != nil {
		return c.next.Rankings(ctx, scope, q)
	}
	normQ, err := ValidateRankingsQuery(q)
	if err != nil {
		return c.next.Rankings(ctx, scope, q)
	}
	// Rankings without ExcludeSeen/ExcludeHidden never personalizes on AnonymousID;
	// strip it before calling next so shared entries can never depend on any visitor.
	fetchQ := normQ
	fetchQ.AnonymousID = ""

	key, ok := buildRankingsCacheKey(normScope, fetchQ)
	if !ok {
		return c.next.Rankings(ctx, scope, q)
	}
	return doCached(
		ctx,
		c,
		normScope,
		key,
		c.rankingsTTL,
		func(callCtx context.Context) (RankingsResult, error) {
			return c.next.Rankings(callCtx, normScope, fetchQ)
		},
		cloneRankingsResult,
		func(res *RankingsResult, _ time.Time) {
			res.RequestID = newRequestID()
		},
	)
}

// Recommend serves cold-start unpersonalized recommendations (both UserID and
// AnonymousID empty, no exclusions) through the bounded singleflight cache and
// bypasses it whenever any actor identity or exclusion is present.
func (c *CachedEngine) Recommend(ctx context.Context, scope string, q RecommendQuery) (RecommendResult, error) {
	if c.next == nil {
		return RecommendResult{}, fmt.Errorf("%w: underlying recommend engine is required", ErrInvalid)
	}
	if c.disabled || c.recommendTTL <= 0 || !recommendQueryCacheableRaw(q) {
		return c.next.Recommend(ctx, scope, q)
	}
	normScope, err := catalog.ValidateScope(scope)
	if err != nil {
		return c.next.Recommend(ctx, scope, q)
	}
	normQ, err := ValidateRecommendQuery(q)
	if err != nil {
		return c.next.Recommend(ctx, scope, q)
	}
	key, ok := buildRecommendCacheKey(normScope, normQ)
	if !ok {
		return c.next.Recommend(ctx, scope, q)
	}
	return doCached(
		ctx,
		c,
		normScope,
		key,
		c.recommendTTL,
		func(callCtx context.Context) (RecommendResult, error) {
			return c.next.Recommend(callCtx, normScope, normQ)
		},
		cloneRecommendResult,
		func(res *RecommendResult, _ time.Time) {
			res.RequestID = newRequestID()
		},
	)
}

// Search serves anonymous/global search and empty-query browse through the
// bounded singleflight cache, minting a fresh RequestID and current GeneratedAt
// on every cache hit or coalesced return so downstream search analytics and
// click attribution stay 100% accurate.
func (c *CachedEngine) Search(ctx context.Context, scope string, q SearchQuery) (SearchResult, error) {
	if c.next == nil {
		return SearchResult{}, fmt.Errorf("%w: underlying recommend engine is required", ErrInvalid)
	}
	if c.disabled || c.searchTTL <= 0 || !searchQueryCacheableRaw(q) {
		return c.next.Search(ctx, scope, q)
	}
	normScope, err := catalog.ValidateScope(scope)
	if err != nil {
		return c.next.Search(ctx, scope, q)
	}
	normQ, err := ValidateSearchQuery(q)
	if err != nil {
		return c.next.Search(ctx, scope, q)
	}
	if normQ.Sort == SortRandom && normQ.RandomSeed == "" {
		return c.next.Search(ctx, scope, q)
	}
	fetchQ := normQ
	// Empty-query browse without ExcludeSeen/ExcludeHidden is non-personalized;
	// strip AnonymousID before calling next so shared entries never depend on a visitor.
	// Non-empty queries with AnonymousID already bypassed above.
	fetchQ.AnonymousID = ""
	fetchQ.Surface = ""

	key, ok := buildSearchCacheKey(normScope, fetchQ)
	if !ok {
		return c.next.Search(ctx, scope, q)
	}
	return doCached(
		ctx,
		c,
		normScope,
		key,
		c.searchTTL,
		func(callCtx context.Context) (SearchResult, error) {
			return c.next.Search(callCtx, normScope, fetchQ)
		},
		cloneSearchResult,
		func(res *SearchResult, now time.Time) {
			res.RequestID = newRequestID()
			res.GeneratedAt = now.UTC().Truncate(time.Microsecond)
		},
	)
}

// Similar serves anonymous/global item-to-item similarity through the bounded
// singleflight cache and bypasses it for any personalized or exclusion-filtered
// request.
func (c *CachedEngine) Similar(ctx context.Context, scope string, q SimilarQuery) (SimilarResult, error) {
	if c.next == nil {
		return SimilarResult{}, fmt.Errorf("%w: underlying recommend engine is required", ErrInvalid)
	}
	if c.disabled || c.similarTTL <= 0 || !similarQueryCacheableRaw(q) {
		return c.next.Similar(ctx, scope, q)
	}
	normScope, err := catalog.ValidateScope(scope)
	if err != nil {
		return c.next.Similar(ctx, scope, q)
	}
	normQ, err := ValidateSimilarQuery(q)
	if err != nil {
		return c.next.Similar(ctx, scope, q)
	}
	fetchQ := normQ
	fetchQ.AnonymousID = ""

	key, ok := buildSimilarCacheKey(normScope, fetchQ)
	if !ok {
		return c.next.Similar(ctx, scope, q)
	}
	return doCached(
		ctx,
		c,
		normScope,
		key,
		c.similarTTL,
		func(callCtx context.Context) (SimilarResult, error) {
			return c.next.Similar(callCtx, normScope, fetchQ)
		},
		cloneSimilarResult,
		func(res *SimilarResult, _ time.Time) {
			res.RequestID = newRequestID()
		},
	)
}

func rankingsQueryCacheableRaw(q RankingsQuery) bool {
	return strings.TrimSpace(q.UserID) == "" &&
		len(q.ExcludeIDs) == 0 &&
		!q.ExcludeSeen &&
		!q.ExcludeHidden
}

func recommendQueryCacheableRaw(q RecommendQuery) bool {
	return strings.TrimSpace(q.UserID) == "" &&
		strings.TrimSpace(q.AnonymousID) == "" &&
		len(q.ExcludeIDs) == 0 &&
		!q.ExcludeSeen &&
		!q.ExcludeHidden
}

func searchQueryCacheableRaw(q SearchQuery) bool {
	if strings.TrimSpace(q.UserID) != "" || len(q.ExcludeIDs) > 0 || q.ExcludeSeen || q.ExcludeHidden {
		return false
	}
	// Non-empty keyword search applies personal affinity boosting for AnonymousID.
	if strings.TrimSpace(q.Query) != "" && strings.TrimSpace(q.AnonymousID) != "" {
		return false
	}
	return true
}

func similarQueryCacheableRaw(q SimilarQuery) bool {
	return strings.TrimSpace(q.UserID) == "" &&
		len(q.ExcludeIDs) == 0 &&
		!q.ExcludeSeen &&
		!q.ExcludeHidden
}

type sfOutcome[T any] struct {
	val       T
	fromCache bool
}

func doCached[T any](
	ctx context.Context,
	c *CachedEngine,
	scope string,
	key [32]byte,
	ttl time.Duration,
	fetch func(context.Context) (T, error),
	clone func(T) T,
	refresh func(*T, time.Time),
) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	now := c.now()
	if raw, ok := c.cache.get(key, now); ok {
		out := clone(raw.(T))
		refresh(&out, now)
		return out, nil
	}

	sfKey := string(key[:])
	startGen := c.invalGen.Load()
	ch := c.sf.DoChan(sfKey, func() (any, error) {
		if raw, ok := c.cache.get(key, c.now()); ok {
			return sfOutcome[T]{val: raw.(T), fromCache: true}, nil
		}
		callCtx, cancel := singleflightContext(ctx)
		defer cancel()
		res, err := fetch(callCtx)
		if err != nil {
			return nil, err
		}
		stored := clone(res)
		if c.invalGen.Load() == startGen {
			c.cache.set(key, scope, stored, c.now().Add(ttl))
		}
		return sfOutcome[T]{val: stored, fromCache: false}, nil
	})

	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return zero, r.Err
		}
		outcome := r.Val.(sfOutcome[T])
		out := clone(outcome.val)
		if outcome.fromCache || r.Shared {
			refresh(&out, c.now())
		}
		return out, nil
	}
}

func singleflightContext(parent context.Context) (context.Context, context.CancelFunc) {
	timeout := singleflightCallTimeout
	if deadline, ok := parent.Deadline(); ok {
		if rem := time.Until(deadline); rem > timeout {
			timeout = rem
		}
	}
	return context.WithTimeout(context.WithoutCancel(parent), timeout)
}

func sortedCopy(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	cp := slices.Clone(in)
	slices.Sort(cp)
	return cp
}

func hashCacheKey(payload any) ([32]byte, bool) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return [32]byte{}, false
	}
	return sha256.Sum256(raw), true
}

func buildRankingsCacheKey(scope string, q RankingsQuery) ([32]byte, bool) {
	var fromStr, toStr string
	if q.From != nil {
		fromStr = q.From.UTC().Format(time.RFC3339Nano)
	}
	if q.To != nil {
		toStr = q.To.UTC().Format(time.RFC3339Nano)
	}
	return hashCacheKey(struct {
		Endpoint           string          `json:"e"`
		Scope              string          `json:"s"`
		System             string          `json:"sys,omitempty"`
		Type               string          `json:"t,omitempty"`
		Window             time.Duration   `json:"w,omitempty"`
		AllTime            bool            `json:"at,omitempty"`
		From               string          `json:"fr,omitempty"`
		To                 string          `json:"to,omitempty"`
		Tags               []string        `json:"tg,omitempty"`
		Creators           []string        `json:"cr,omitempty"`
		Language           string          `json:"lg,omitempty"`
		AllowedAccessTiers []string        `json:"tier,omitempty"`
		Country            string          `json:"cc,omitempty"`
		Filter             *catalog.Filter `json:"flt,omitempty"`
		Limit              int             `json:"lim"`
		Offset             int             `json:"off,omitempty"`
		FacetsRequested    []string        `json:"fac,omitempty"`
	}{
		Endpoint:           "rankings",
		Scope:              scope,
		System:             q.System,
		Type:               q.Type,
		Window:             q.Window,
		AllTime:            q.AllTime,
		From:               fromStr,
		To:                 toStr,
		Tags:               sortedCopy(q.Tags),
		Creators:           sortedCopy(q.Creators),
		Language:           q.Language,
		AllowedAccessTiers: sortedCopy(q.AllowedAccessTiers),
		Country:            q.Country,
		Filter:             q.Filter,
		Limit:              q.Limit,
		Offset:             q.Offset,
		FacetsRequested:    sortedCopy(q.FacetsRequested),
	})
}

func buildRecommendCacheKey(scope string, q RecommendQuery) ([32]byte, bool) {
	return hashCacheKey(struct {
		Endpoint           string          `json:"e"`
		Scope              string          `json:"s"`
		System             string          `json:"sys,omitempty"`
		Type               string          `json:"t,omitempty"`
		Tags               []string        `json:"tg,omitempty"`
		Creators           []string        `json:"cr,omitempty"`
		Language           string          `json:"lg,omitempty"`
		AllowedAccessTiers []string        `json:"tier,omitempty"`
		Country            string          `json:"cc,omitempty"`
		Filter             *catalog.Filter `json:"flt,omitempty"`
		Limit              int             `json:"lim"`
		Offset             int             `json:"off,omitempty"`
		FacetsRequested    []string        `json:"fac,omitempty"`
	}{
		Endpoint:           "recommend_cold",
		Scope:              scope,
		System:             q.System,
		Type:               q.Type,
		Tags:               sortedCopy(q.Tags),
		Creators:           sortedCopy(q.Creators),
		Language:           q.Language,
		AllowedAccessTiers: sortedCopy(q.AllowedAccessTiers),
		Country:            q.Country,
		Filter:             q.Filter,
		Limit:              q.Limit,
		Offset:             q.Offset,
		FacetsRequested:    sortedCopy(q.FacetsRequested),
	})
}

func buildSearchCacheKey(scope string, q SearchQuery) ([32]byte, bool) {
	return hashCacheKey(struct {
		Endpoint           string          `json:"e"`
		Scope              string          `json:"s"`
		Query              string          `json:"q,omitempty"`
		System             string          `json:"sys,omitempty"`
		Type               string          `json:"t,omitempty"`
		Sort               string          `json:"sort,omitempty"`
		RandomSeed         string          `json:"seed,omitempty"`
		Tags               []string        `json:"tg,omitempty"`
		Creators           []string        `json:"cr,omitempty"`
		Language           string          `json:"lg,omitempty"`
		AllowedAccessTiers []string        `json:"tier,omitempty"`
		Country            string          `json:"cc,omitempty"`
		Filter             *catalog.Filter `json:"flt,omitempty"`
		Limit              int             `json:"lim"`
		Offset             int             `json:"off,omitempty"`
		FacetsRequested    []string        `json:"fac,omitempty"`
	}{
		Endpoint:           "search",
		Scope:              scope,
		Query:              q.Query,
		System:             q.System,
		Type:               q.Type,
		Sort:               q.Sort,
		RandomSeed:         q.RandomSeed,
		Tags:               sortedCopy(q.Tags),
		Creators:           sortedCopy(q.Creators),
		Language:           q.Language,
		AllowedAccessTiers: sortedCopy(q.AllowedAccessTiers),
		Country:            q.Country,
		Filter:             q.Filter,
		Limit:              q.Limit,
		Offset:             q.Offset,
		FacetsRequested:    sortedCopy(q.FacetsRequested),
	})
}

func buildSimilarCacheKey(scope string, q SimilarQuery) ([32]byte, bool) {
	return hashCacheKey(struct {
		Endpoint           string          `json:"e"`
		Scope              string          `json:"s"`
		System             string          `json:"sys,omitempty"`
		Type               string          `json:"t,omitempty"`
		ID                 string          `json:"id"`
		Tags               []string        `json:"tg,omitempty"`
		Creators           []string        `json:"cr,omitempty"`
		Language           string          `json:"lg,omitempty"`
		AllowedAccessTiers []string        `json:"tier,omitempty"`
		Country            string          `json:"cc,omitempty"`
		Filter             *catalog.Filter `json:"flt,omitempty"`
		Limit              int             `json:"lim"`
		Offset             int             `json:"off,omitempty"`
		FacetsRequested    []string        `json:"fac,omitempty"`
	}{
		Endpoint:           "similar",
		Scope:              scope,
		System:             q.System,
		Type:               q.Type,
		ID:                 q.ID,
		Tags:               sortedCopy(q.Tags),
		Creators:           sortedCopy(q.Creators),
		Language:           q.Language,
		AllowedAccessTiers: sortedCopy(q.AllowedAccessTiers),
		Country:            q.Country,
		Filter:             q.Filter,
		Limit:              q.Limit,
		Offset:             q.Offset,
		FacetsRequested:    sortedCopy(q.FacetsRequested),
	})
}

func cloneRankedItems(in []RankedItem) []RankedItem {
	if in == nil {
		return nil
	}
	out := make([]RankedItem, len(in))
	for i, it := range in {
		if it.Card != nil {
			it.Card = catalog.CloneMap(it.Card)
		}
		out[i] = it
	}
	return out
}

func cloneFacetCounts(in map[string][]FacetCount) map[string][]FacetCount {
	if in == nil {
		return nil
	}
	out := make(map[string][]FacetCount, len(in))
	for k, buckets := range in {
		out[k] = slices.Clone(buckets)
	}
	return out
}

func cloneRankingsResult(in RankingsResult) RankingsResult {
	in.Items = cloneRankedItems(in.Items)
	in.FacetCounts = cloneFacetCounts(in.FacetCounts)
	return in
}

func cloneRecommendResult(in RecommendResult) RecommendResult {
	in.Items = cloneRankedItems(in.Items)
	in.FacetCounts = cloneFacetCounts(in.FacetCounts)
	return in
}

func cloneSearchResult(in SearchResult) SearchResult {
	in.Items = cloneRankedItems(in.Items)
	in.FacetCounts = cloneFacetCounts(in.FacetCounts)
	return in
}

func cloneSimilarResult(in SimilarResult) SimilarResult {
	in.Items = cloneRankedItems(in.Items)
	in.FacetCounts = cloneFacetCounts(in.FacetCounts)
	return in
}

type discoveryCacheEntry struct {
	key       [32]byte
	scope     string
	val       any
	expiresAt time.Time
}

// discoveryLRU is a bounded thread-safe LRU + TTL cache. Locks are only ever
// held for O(1) map/list operations and bounded scope eviction, never during IO.
type discoveryLRU struct {
	mu         sync.Mutex
	maxEntries int
	order      *list.List
	items      map[[32]byte]*list.Element
}

func newDiscoveryLRU(maxEntries int) *discoveryLRU {
	if maxEntries <= 0 {
		maxEntries = DefaultCacheMaxEntries
	}
	return &discoveryLRU{
		maxEntries: maxEntries,
		order:      list.New(),
		items:      make(map[[32]byte]*list.Element),
	}
}

func (l *discoveryLRU) get(key [32]byte, now time.Time) (any, bool) {
	l.mu.Lock()
	el, ok := l.items[key]
	if !ok {
		l.mu.Unlock()
		return nil, false
	}
	ent := el.Value.(*discoveryCacheEntry)
	if !now.Before(ent.expiresAt) {
		l.order.Remove(el)
		delete(l.items, key)
		l.mu.Unlock()
		return nil, false
	}
	l.order.MoveToFront(el)
	val := ent.val
	l.mu.Unlock()
	return val, true
}

func (l *discoveryLRU) set(key [32]byte, scope string, val any, expiresAt time.Time) {
	l.mu.Lock()
	if el, ok := l.items[key]; ok {
		ent := el.Value.(*discoveryCacheEntry)
		ent.scope = scope
		ent.val = val
		ent.expiresAt = expiresAt
		l.order.MoveToFront(el)
		l.mu.Unlock()
		return
	}
	for l.order.Len() >= l.maxEntries {
		tail := l.order.Back()
		if tail == nil {
			break
		}
		l.order.Remove(tail)
		delete(l.items, tail.Value.(*discoveryCacheEntry).key)
	}
	el := l.order.PushFront(&discoveryCacheEntry{
		key:       key,
		scope:     scope,
		val:       val,
		expiresAt: expiresAt,
	})
	l.items[key] = el
	l.mu.Unlock()
}

func (l *discoveryLRU) invalidateScope(scope string) {
	l.mu.Lock()
	for el := l.order.Front(); el != nil; {
		next := el.Next()
		ent := el.Value.(*discoveryCacheEntry)
		if ent.scope == scope {
			l.order.Remove(el)
			delete(l.items, ent.key)
		}
		el = next
	}
	l.mu.Unlock()
}

func (l *discoveryLRU) clear() {
	l.mu.Lock()
	l.order.Init()
	clear(l.items)
	l.mu.Unlock()
}

func (l *discoveryLRU) len() int {
	l.mu.Lock()
	n := len(l.items)
	l.mu.Unlock()
	return n
}
