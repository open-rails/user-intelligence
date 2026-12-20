package recommend

import (
	"container/list"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

type ttlCacheEntry[K comparable, V any] struct {
	key       K
	scope     string
	val       V
	expiresAt time.Time
}

// TTLCache is a bounded, thread-safe LRU + TTL cache with optional scope-based
// invalidation and singleflight coalescing. Locks are only held for O(1)
// map/list operations and bounded scope eviction, never during I/O.
type TTLCache[K comparable, V any] struct {
	mu         sync.Mutex
	maxEntries int
	order      *list.List
	items      map[K]*list.Element
	sf         singleflight.Group
}

// NewTTLCache constructs a bounded LRU + TTL cache holding up to maxEntries.
func NewTTLCache[K comparable, V any](maxEntries int) *TTLCache[K, V] {
	if maxEntries <= 0 {
		maxEntries = DefaultCacheMaxEntries
	}
	return &TTLCache[K, V]{
		maxEntries: maxEntries,
		order:      list.New(),
		items:      make(map[K]*list.Element),
	}
}

// Get returns the cached value for key if present and unexpired at now.
func (c *TTLCache[K, V]) Get(key K, now time.Time) (V, bool) {
	var zero V
	c.mu.Lock()
	el, ok := c.items[key]
	if !ok {
		c.mu.Unlock()
		return zero, false
	}
	ent := el.Value.(*ttlCacheEntry[K, V])
	if !now.Before(ent.expiresAt) {
		c.order.Remove(el)
		delete(c.items, key)
		c.mu.Unlock()
		return zero, false
	}
	c.order.MoveToFront(el)
	val := ent.val
	c.mu.Unlock()
	return val, true
}

// Set inserts or updates key with an optional scope tag and expiration time.
func (c *TTLCache[K, V]) Set(key K, scope string, val V, expiresAt time.Time) {
	c.mu.Lock()
	if el, ok := c.items[key]; ok {
		ent := el.Value.(*ttlCacheEntry[K, V])
		ent.scope = scope
		ent.val = val
		ent.expiresAt = expiresAt
		c.order.MoveToFront(el)
		c.mu.Unlock()
		return
	}
	for c.order.Len() >= c.maxEntries {
		tail := c.order.Back()
		if tail == nil {
			break
		}
		c.order.Remove(tail)
		delete(c.items, tail.Value.(*ttlCacheEntry[K, V]).key)
	}
	el := c.order.PushFront(&ttlCacheEntry[K, V]{
		key:       key,
		scope:     scope,
		val:       val,
		expiresAt: expiresAt,
	})
	c.items[key] = el
	c.mu.Unlock()
}

// GetOrLoad returns a fresh cached value for key, or coalesces concurrent
// misses via singleflight on sfKey, storing successful results for ttl.
// If ttl <= 0, caching is bypassed and load is called directly.
func (c *TTLCache[K, V]) GetOrLoad(key K, sfKey, scope string, ttl time.Duration, now time.Time, load func() (V, error)) (V, error) {
	if ttl <= 0 {
		return load()
	}
	if v, ok := c.Get(key, now); ok {
		return v, nil
	}
	raw, err, _ := c.sf.Do(sfKey, func() (any, error) {
		if v, ok := c.Get(key, now); ok {
			return v, nil
		}
		v, err := load()
		if err != nil {
			return nil, err
		}
		c.Set(key, scope, v, now.Add(ttl))
		return v, nil
	})
	if err != nil {
		var zero V
		return zero, err
	}
	return raw.(V), nil
}

// InvalidateScope removes all cached entries tagged with scope.
func (c *TTLCache[K, V]) InvalidateScope(scope string) {
	c.mu.Lock()
	for el := c.order.Front(); el != nil; {
		next := el.Next()
		ent := el.Value.(*ttlCacheEntry[K, V])
		if ent.scope == scope {
			c.order.Remove(el)
			delete(c.items, ent.key)
		}
		el = next
	}
	c.mu.Unlock()
}

// Clear removes all cached entries.
func (c *TTLCache[K, V]) Clear() {
	c.mu.Lock()
	c.order.Init()
	clear(c.items)
	c.mu.Unlock()
}

// Len returns the number of entries currently held in the cache.
func (c *TTLCache[K, V]) Len() int {
	c.mu.Lock()
	n := len(c.items)
	c.mu.Unlock()
	return n
}
