package preview

import (
	"container/list"
	"sync"
	"time"
)

type lruEntry[K comparable, V any] struct {
	key       K
	value     V
	expiresAt time.Time
}

// ttlLRU is a concurrency-safe LRU cache with per-entry expiration.
type ttlLRU[K comparable, V any] struct {
	mu       sync.Mutex
	capacity int
	now      func() time.Time
	items    map[K]*list.Element
	order    *list.List
}

func newTTLLRU[K comparable, V any](capacity int, nowFn func() time.Time) *ttlLRU[K, V] {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &ttlLRU[K, V]{
		capacity: capacity,
		now:      nowFn,
		items:    make(map[K]*list.Element, max(capacity, 0)),
		order:    list.New(),
	}
}

// Get returns a non-expired cached value and refreshes its recency.
func (c *ttlLRU[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var zero V
	elem, ok := c.items[key]
	if !ok {
		return zero, false
	}
	entry := elem.Value.(*lruEntry[K, V])
	if !c.now().Before(entry.expiresAt) {
		c.removeElementLocked(elem)
		return zero, false
	}
	c.order.MoveToFront(elem)
	return entry.value, true
}

// Set inserts or updates key with the given TTL, evicting the least-recently used item when full.
func (c *ttlLRU[K, V]) Set(key K, val V, ttl time.Duration) {
	if c.capacity <= 0 || ttl <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	expiresAt := c.now().Add(ttl)
	if elem, ok := c.items[key]; ok {
		entry := elem.Value.(*lruEntry[K, V])
		entry.value = val
		entry.expiresAt = expiresAt
		c.order.MoveToFront(elem)
		return
	}

	for c.order.Len() >= c.capacity {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeElementLocked(back)
	}

	entry := &lruEntry[K, V]{
		key:       key,
		value:     val,
		expiresAt: expiresAt,
	}
	elem := c.order.PushFront(entry)
	c.items[key] = elem
}

// Len returns the current number of stored entries (including unexpired ones).
func (c *ttlLRU[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}

// Clear drops all cached entries.
func (c *ttlLRU[K, V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items = make(map[K]*list.Element, max(c.capacity, 0))
	c.order.Init()
}

func (c *ttlLRU[K, V]) removeElementLocked(elem *list.Element) {
	entry := elem.Value.(*lruEntry[K, V])
	delete(c.items, entry.key)
	c.order.Remove(elem)
}
