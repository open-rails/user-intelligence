package contentkit

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/recommend"
)

// DefaultRankingsCacheTTL is the default freshness window for LazyRankingsCache entries.
const DefaultRankingsCacheTTL = 5 * time.Minute

// RankingsSource fetches ranked active catalog IDs from User Intelligence.
// *client.Client satisfies RankingsSource directly.
type RankingsSource interface {
	Rankings(ctx context.Context, q recommend.RankingsQuery) (recommend.RankingsResult, error)
}

var _ RankingsSource = (*client.Client)(nil)

// SnapshotWriter persists ordered ranked content IDs into a host-app store
// (such as Redis or ContentKit's PutRankingSnapshot) whenever a cache key refreshes.
type SnapshotWriter func(ctx context.Context, key string, ids []string) error

// LazyRankingsCacheConfig configures NewLazyRankingsCache.
type LazyRankingsCacheConfig struct {
	// Source queries User Intelligence on cache miss or TTL expiry. Required.
	Source RankingsSource
	// TTL is the per-key freshness duration. <= 0 defaults to DefaultRankingsCacheTTL (5m).
	TTL time.Duration
	// MaxStale is the optional grace window after TTL expiry during which a stale
	// cached result is served if refreshing from Source fails. <= 0 disables stale fallback.
	MaxStale time.Duration
	// SnapshotWriter, when non-nil, is invoked lazily on refresh with the ordered
	// item IDs from the freshly fetched rankings result (e.g., to populate Redis
	// or ContentKit's PutRankingSnapshot). Errors are reported via OnError and do
	// not fail Get.
	SnapshotWriter SnapshotWriter
	// OnRefresh, when non-nil, is invoked lazily on refresh with the full
	// RankingsResult. Errors are reported via OnError and do not fail Get.
	OnRefresh func(ctx context.Context, key string, result recommend.RankingsResult) error
	// OnError receives non-fatal errors (refresh failures served from stale cache,
	// SnapshotWriter errors, OnRefresh errors). Nil logs via Logger.
	OnError func(ctx context.Context, key string, err error)
	// Logger is used when OnError is nil; nil uses slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

type rankingsCacheKey struct {
	key         string
	fingerprint string
}

type rankingsCacheEntry struct {
	result     recommend.RankingsResult
	expiresAt  time.Time
	staleUntil time.Time
}

type rankingsFlight struct {
	done        chan struct{}
	result      recommend.RankingsResult
	err         error
	servedStale bool
}

// LazyRankingsCache is an app-side lazy pull-through cache over User Intelligence
// rankings. Concurrent misses for the same (key, query) coalesce into a single
// in-flight request to Source so feed traffic never stampedes User Intelligence.
type LazyRankingsCache struct {
	source         RankingsSource
	ttl            time.Duration
	maxStale       time.Duration
	snapshotWriter SnapshotWriter
	onRefresh      func(ctx context.Context, key string, result recommend.RankingsResult) error
	onError        func(ctx context.Context, key string, err error)
	log            *slog.Logger
	now            func() time.Time

	mu        sync.Mutex
	entries   map[rankingsCacheKey]rankingsCacheEntry
	inflight  map[rankingsCacheKey]*rankingsFlight
	globalGen uint64
	keyGen    map[string]uint64
}

// NewLazyRankingsCache validates cfg and creates a concurrency-safe LazyRankingsCache.
func NewLazyRankingsCache(cfg LazyRankingsCacheConfig) (*LazyRankingsCache, error) {
	if cfg.Source == nil {
		return nil, fmt.Errorf("%w: Source is required", ErrInvalidConfig)
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = DefaultRankingsCacheTTL
	}
	maxStale := cfg.MaxStale
	if maxStale < 0 {
		maxStale = 0
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}

	return &LazyRankingsCache{
		source:         cfg.Source,
		ttl:            ttl,
		maxStale:       maxStale,
		snapshotWriter: cfg.SnapshotWriter,
		onRefresh:      cfg.OnRefresh,
		onError:        cfg.OnError,
		log:            log,
		now:            now,
		entries:        make(map[rankingsCacheKey]rankingsCacheEntry),
		inflight:       make(map[rankingsCacheKey]*rankingsFlight),
		keyGen:         make(map[string]uint64),
	}, nil
}

// Get returns cached rankings for (key, q) when fresh. On cache miss or TTL
// expiry, it deduplicates concurrent refreshes via singleflight, calls
// Source.Rankings(ctx, q), updates the in-memory cache, and invokes
// SnapshotWriter / OnRefresh if configured.
//
// If Source.Rankings fails and a cached entry exists within MaxStale, Get
// reports the refresh error via OnError and returns the stale result.
func (c *LazyRankingsCache) Get(ctx context.Context, key string, q recommend.RankingsQuery) (recommend.RankingsResult, error) {
	ck := rankingsCacheKey{
		key:         key,
		fingerprint: rankingsQueryFingerprint(q),
	}

	c.mu.Lock()
	now := c.now()
	entry, hasEntry := c.entries[ck]
	if hasEntry && now.Before(entry.expiresAt) {
		res := cloneRankingsResult(entry.result)
		c.mu.Unlock()
		return res, nil
	}

	if call, waiting := c.inflight[ck]; waiting {
		c.mu.Unlock()
		select {
		case <-call.done:
			if call.err != nil && !call.servedStale {
				return recommend.RankingsResult{}, call.err
			}
			return cloneRankingsResult(call.result), nil
		case <-ctx.Done():
			return recommend.RankingsResult{}, ctx.Err()
		}
	}

	hasStale := hasEntry && c.maxStale > 0 && now.Before(entry.staleUntil)
	staleResult := entry.result
	startGlobalGen := c.globalGen
	startKeyGen := c.keyGen[key]

	call := &rankingsFlight{done: make(chan struct{})}
	c.inflight[ck] = call
	c.mu.Unlock()

	res, err := c.source.Rankings(ctx, q)
	if err != nil {
		c.mu.Lock()
		delete(c.inflight, ck)
		if hasStale && c.now().Before(entry.staleUntil) {
			call.result = cloneRankingsResult(staleResult)
			call.err = err
			call.servedStale = true
			close(call.done)
			c.mu.Unlock()
			c.reportError(ctx, key, err)
			return cloneRankingsResult(staleResult), nil
		}
		call.err = err
		close(call.done)
		c.mu.Unlock()
		return recommend.RankingsResult{}, err
	}

	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}

	if c.snapshotWriter != nil {
		ids := make([]string, len(res.Items))
		for i, item := range res.Items {
			ids[i] = item.ID
		}
		if werr := c.snapshotWriter(ctx, key, ids); werr != nil {
			c.reportError(ctx, key, fmt.Errorf("contentkit: snapshot writer: %w", werr))
		}
	}
	if c.onRefresh != nil {
		if rerr := c.onRefresh(ctx, key, cloneRankingsResult(res)); rerr != nil {
			c.reportError(ctx, key, fmt.Errorf("contentkit: on_refresh: %w", rerr))
		}
	}

	stored := cloneRankingsResult(res)
	c.mu.Lock()
	delete(c.inflight, ck)
	if c.globalGen == startGlobalGen && c.keyGen[key] == startKeyGen {
		expiresAt := c.now().Add(c.ttl)
		c.entries[ck] = rankingsCacheEntry{
			result:     stored,
			expiresAt:  expiresAt,
			staleUntil: expiresAt.Add(c.maxStale),
		}
	}
	call.result = stored
	close(call.done)
	c.mu.Unlock()

	return cloneRankingsResult(stored), nil
}

// Invalidate evicts all cached entries for key.
func (c *LazyRankingsCache) Invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.keyGen[key]++
	for ck := range c.entries {
		if ck.key == key {
			delete(c.entries, ck)
		}
	}
}

// InvalidateAll evicts every entry in the cache.
func (c *LazyRankingsCache) InvalidateAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.globalGen++
	clear(c.entries)
}

func (c *LazyRankingsCache) reportError(ctx context.Context, key string, err error) {
	if c.onError != nil {
		c.onError(ctx, key, err)
		return
	}
	c.log.WarnContext(ctx, "contentkit: lazy rankings cache warning", "key", key, "error", err)
}

func cloneRankingsResult(in recommend.RankingsResult) recommend.RankingsResult {
	out := in
	if in.Items != nil {
		out.Items = make([]recommend.RankedItem, len(in.Items))
		for i, it := range in.Items {
			if len(it.Card) > 0 {
				it.Card = catalog.CloneMap(it.Card)
			}
			out.Items[i] = it
		}
	} else {
		out.Items = []recommend.RankedItem{}
	}
	if in.FacetCounts != nil {
		out.FacetCounts = make(map[string][]recommend.FacetCount, len(in.FacetCounts))
		for k, buckets := range in.FacetCounts {
			out.FacetCounts[k] = slices.Clone(buckets)
		}
	}
	return out
}

func normalizeLowerSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if clean := strings.ToLower(strings.TrimSpace(s)); clean != "" {
			out = append(out, clean)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func normalizeExactSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if clean := strings.TrimSpace(s); clean != "" {
			out = append(out, clean)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func rankingsQueryFingerprint(q recommend.RankingsQuery) string {
	var normFilter *catalog.Filter
	if q.Filter != nil {
		if nf, err := q.Filter.Normalize(); err == nil {
			normFilter = nf
		} else {
			normFilter = q.Filter
		}
	}
	var fromStr, toStr string
	if q.From != nil && !q.From.IsZero() {
		fromStr = q.From.UTC().Format(time.RFC3339Nano)
	}
	if q.To != nil && !q.To.IsZero() {
		toStr = q.To.UTC().Format(time.RFC3339Nano)
	}
	payload := struct {
		System             string          `json:"system,omitempty"`
		Type               string          `json:"type,omitempty"`
		Window             int64           `json:"window,omitempty"`
		AllTime            bool            `json:"all_time,omitempty"`
		From               string          `json:"from,omitempty"`
		To                 string          `json:"to,omitempty"`
		Language           string          `json:"language,omitempty"`
		Limit              int             `json:"limit,omitempty"`
		Offset             int             `json:"offset,omitempty"`
		FacetsRequested    []string        `json:"facets_requested,omitempty"`
		Tags               []string        `json:"tags,omitempty"`
		Creators           []string        `json:"creators,omitempty"`
		AllowedAccessTiers []string        `json:"allowed_access_tiers,omitempty"`
		Country            string          `json:"country,omitempty"`
		ExcludeIDs         []string        `json:"exclude_ids,omitempty"`
		Filter             *catalog.Filter `json:"filter,omitempty"`
	}{
		System:             strings.TrimSpace(q.System),
		Type:               strings.TrimSpace(q.Type),
		Window:             int64(q.Window),
		AllTime:            q.AllTime,
		From:               fromStr,
		To:                 toStr,
		Language:           strings.ToLower(strings.TrimSpace(q.Language)),
		Limit:              q.Limit,
		Offset:             q.Offset,
		FacetsRequested:    normalizeLowerSorted(q.FacetsRequested),
		Tags:               normalizeLowerSorted(q.Tags),
		Creators:           normalizeLowerSorted(q.Creators),
		AllowedAccessTiers: normalizeLowerSorted(q.AllowedAccessTiers),
		Country:            strings.ToUpper(strings.TrimSpace(q.Country)),
		ExcludeIDs:         normalizeExactSorted(q.ExcludeIDs),
		Filter:             normFilter,
	}
	raw, _ := json.Marshal(payload)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}
