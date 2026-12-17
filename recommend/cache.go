package recommend

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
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
// singleflight stampede protection for public (non-personalized) discovery
// queries. Signed-in requests on Rankings, Similar, and empty-query browse
// Search share the cache whenever ExcludeIDs is empty and !ExcludeSeen &&
// !ExcludeHidden (with UserID and AnonymousID stripped before calling next).
// Personalized queries (Recommend with actor identity, non-empty keyword Search
// with actor identity, ExcludeIDs, ExcludeSeen, ExcludeHidden, unseeded random
// sort) and errors always bypass the cache.
type CachedEngine struct {
	next         Engine
	disabled     bool
	rankingsTTL  time.Duration
	recommendTTL time.Duration
	searchTTL    time.Duration
	similarTTL   time.Duration
	now          func() time.Time

	cache    *TTLCache[[32]byte, Result]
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
		cache:        NewTTLCache[[32]byte, Result](maxEntries),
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
	return c.cache.Len()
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
		c.cache.InvalidateScope(norm)
	}
}

// Clear evicts all cached discovery entries across all scopes.
func (c *CachedEngine) Clear() {
	if c == nil || c.cache == nil {
		return
	}
	c.invalGen.Add(1)
	c.cache.Clear()
}

// Rankings serves public rankings (including signed-in requests without
// seen/hidden/explicit exclusions) through the bounded singleflight cache.
func (c *CachedEngine) Rankings(ctx context.Context, scope string, q RankingsQuery) (RankingsResult, error) {
	if c.next == nil {
		return RankingsResult{}, fmt.Errorf("%w: underlying recommend engine is required", ErrInvalid)
	}
	if c.disabled || c.rankingsTTL <= 0 || !publicQueryCacheable(q.ExcludeIDs, q.ExcludeSeen, q.ExcludeHidden) {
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
	// Rankings without ExcludeSeen/ExcludeHidden never personalizes on actor
	// identity; strip both UserID and AnonymousID before calling next.
	fetchQ := normQ
	fetchQ.UserID = ""
	fetchQ.AnonymousID = ""

	var fromStr, toStr string
	if fetchQ.From != nil {
		fromStr = fetchQ.From.UTC().Format(time.RFC3339Nano)
	}
	if fetchQ.To != nil {
		toStr = fetchQ.To.UTC().Format(time.RFC3339Nano)
	}
	key, ok := buildDiscoveryCacheKey(discoveryCacheKey{
		Endpoint: "rankings",
		Scope:    normScope,
		Window:   fetchQ.Window,
		AllTime:  fetchQ.AllTime,
		From:     fromStr,
		To:       toStr,
	}, fetchQ.Base())
	if !ok {
		return c.next.Rankings(ctx, scope, q)
	}
	return c.doCached(ctx, normScope, key, c.rankingsTTL, func(callCtx context.Context) (Result, error) {
		return c.next.Rankings(callCtx, normScope, fetchQ)
	}, false)
}

// Recommend serves cold-start unpersonalized recommendations (both UserID and
// AnonymousID empty, no exclusions) through the bounded singleflight cache and
// bypasses it whenever any actor identity or exclusion is present.
func (c *CachedEngine) Recommend(ctx context.Context, scope string, q RecommendQuery) (RecommendResult, error) {
	if c.next == nil {
		return RecommendResult{}, fmt.Errorf("%w: underlying recommend engine is required", ErrInvalid)
	}
	if c.disabled || c.recommendTTL <= 0 ||
		strings.TrimSpace(q.UserID) != "" ||
		strings.TrimSpace(q.AnonymousID) != "" ||
		!publicQueryCacheable(q.ExcludeIDs, q.ExcludeSeen, q.ExcludeHidden) {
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
	key, ok := buildDiscoveryCacheKey(discoveryCacheKey{
		Endpoint: "recommend_cold",
		Scope:    normScope,
	}, normQ.Base())
	if !ok {
		return c.next.Recommend(ctx, scope, q)
	}
	return c.doCached(ctx, normScope, key, c.recommendTTL, func(callCtx context.Context) (Result, error) {
		return c.next.Recommend(callCtx, normScope, normQ)
	}, false)
}

// Search serves public keyword search and empty-query browse (including
// signed-in browse without seen/hidden/explicit exclusions) through the bounded
// singleflight cache, minting a fresh RequestID and current GeneratedAt on
// every cache hit or coalesced return so downstream search analytics and click
// attribution stay 100% accurate.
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
	// strip UserID and AnonymousID before calling next. Non-empty queries with
	// UserID or AnonymousID already bypassed above.
	fetchQ.UserID = ""
	fetchQ.AnonymousID = ""
	fetchQ.Surface = ""

	key, ok := buildDiscoveryCacheKey(discoveryCacheKey{
		Endpoint:   "search",
		Scope:      normScope,
		Query:      fetchQ.Query,
		Sort:       fetchQ.Sort,
		RandomSeed: fetchQ.RandomSeed,
	}, fetchQ.Base())
	if !ok {
		return c.next.Search(ctx, scope, q)
	}
	return c.doCached(ctx, normScope, key, c.searchTTL, func(callCtx context.Context) (Result, error) {
		return c.next.Search(callCtx, normScope, fetchQ)
	}, true)
}

// Similar serves public item-to-item similarity (including signed-in requests
// without seen/hidden/explicit exclusions) through the bounded singleflight
// cache.
func (c *CachedEngine) Similar(ctx context.Context, scope string, q SimilarQuery) (SimilarResult, error) {
	if c.next == nil {
		return SimilarResult{}, fmt.Errorf("%w: underlying recommend engine is required", ErrInvalid)
	}
	if c.disabled || c.similarTTL <= 0 || !publicQueryCacheable(q.ExcludeIDs, q.ExcludeSeen, q.ExcludeHidden) {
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
	fetchQ.UserID = ""
	fetchQ.AnonymousID = ""

	key, ok := buildDiscoveryCacheKey(discoveryCacheKey{
		Endpoint: "similar",
		Scope:    normScope,
		ID:       fetchQ.ID,
	}, fetchQ.Base())
	if !ok {
		return c.next.Similar(ctx, scope, q)
	}
	return c.doCached(ctx, normScope, key, c.similarTTL, func(callCtx context.Context) (Result, error) {
		return c.next.Similar(callCtx, normScope, fetchQ)
	}, false)
}

func publicQueryCacheable(excludeIDs []string, excludeSeen, excludeHidden bool) bool {
	return len(excludeIDs) == 0 && !excludeSeen && !excludeHidden
}

func searchQueryCacheableRaw(q SearchQuery) bool {
	if !publicQueryCacheable(q.ExcludeIDs, q.ExcludeSeen, q.ExcludeHidden) {
		return false
	}
	// Non-empty keyword search applies personal affinity boosting for UserID or AnonymousID.
	if strings.TrimSpace(q.Query) != "" && (strings.TrimSpace(q.UserID) != "" || strings.TrimSpace(q.AnonymousID) != "") {
		return false
	}
	return true
}

type sfOutcome struct {
	val       Result
	fromCache bool
}

func (c *CachedEngine) doCached(
	ctx context.Context,
	scope string,
	key [32]byte,
	ttl time.Duration,
	fetch func(context.Context) (Result, error),
	refreshGeneratedAt bool,
) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	now := c.now()
	if val, ok := c.cache.Get(key, now); ok {
		return refreshResult(cloneResult(val), now, refreshGeneratedAt), nil
	}

	sfKey := string(key[:])
	startGen := c.invalGen.Load()
	ch := c.sf.DoChan(sfKey, func() (any, error) {
		if val, ok := c.cache.Get(key, c.now()); ok {
			return sfOutcome{val: val, fromCache: true}, nil
		}
		callCtx, cancel := singleflightContext(ctx)
		defer cancel()
		res, err := fetch(callCtx)
		if err != nil {
			return nil, err
		}
		stored := cloneResult(res)
		if c.invalGen.Load() == startGen {
			c.cache.Set(key, scope, stored, c.now().Add(ttl))
		}
		return sfOutcome{val: stored, fromCache: false}, nil
	})

	select {
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return Result{}, r.Err
		}
		outcome := r.Val.(sfOutcome)
		out := cloneResult(outcome.val)
		if outcome.fromCache || r.Shared {
			out = refreshResult(out, c.now(), refreshGeneratedAt)
		}
		return out, nil
	}
}

func refreshResult(res Result, now time.Time, refreshGeneratedAt bool) Result {
	res.RequestID = newRequestID()
	if refreshGeneratedAt {
		res.GeneratedAt = now.UTC().Truncate(time.Microsecond)
	}
	return res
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

type discoveryCacheKey struct {
	Endpoint           string          `json:"e"`
	Scope              string          `json:"s"`
	System             string          `json:"sys,omitempty"`
	Type               string          `json:"t,omitempty"`
	ID                 string          `json:"id,omitempty"`
	Query              string          `json:"q,omitempty"`
	Sort               string          `json:"sort,omitempty"`
	RandomSeed         string          `json:"seed,omitempty"`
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
}

func buildDiscoveryCacheKey(k discoveryCacheKey, b BaseQuery) ([32]byte, bool) {
	k.System = b.System
	k.Type = b.Type
	k.Tags = sortedCopy(b.Tags)
	k.Creators = sortedCopy(b.Creators)
	k.Language = b.Language
	k.AllowedAccessTiers = sortedCopy(b.AllowedAccessTiers)
	k.Country = b.Country
	k.Filter = b.Filter
	k.Limit = b.Limit
	k.Offset = b.Offset
	k.FacetsRequested = sortedCopy(b.FacetsRequested)
	raw, err := json.Marshal(k)
	if err != nil {
		return [32]byte{}, false
	}
	return sha256.Sum256(raw), true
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

func cloneResult(in Result) Result {
	in.Items = cloneRankedItems(in.Items)
	in.FacetCounts = cloneFacetCounts(in.FacetCounts)
	return in
}
