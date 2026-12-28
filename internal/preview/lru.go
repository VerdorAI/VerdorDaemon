package preview

import (
	"container/list"
	"sync"
	"time"
)

// ==============================
// 私有带过期时间并发安全 LRU 缓存
// ==============================

type lruEntry[K comparable, V any] struct {
	key       K         // 缓存项对应的检索键
	value     V         // 缓存项保存的值
	expiresAt time.Time // 该缓存项的绝对过期时间点
}

// ttlLRU 是带条目级 TTL 的并发安全泛型 LRU 缓存。
type ttlLRU[K comparable, V any] struct {
	mu       sync.Mutex          // 保护 items 与 order 并发访问的互斥锁
	capacity int                 // 最大可容纳缓存项数量（<=0 时禁用写入）
	now      func() time.Time    // 当前时钟源（默认 time.Now）
	items    map[K]*list.Element // 键到链表节点的 O(1) 查找索引
	order    *list.List          // 维护最近访问顺序的双向链表（队头最新、队尾最旧）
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

// Get 返回未过期的缓存值并将其移至最近使用队头；若条目不存在或已过期则清理并返回零值与 false。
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

// Set 插入或刷新指定 key 的缓存值及 ttl；超出容量上限时从队尾逐出最久未使用的条目。
func (c *ttlLRU[K, V]) Set(key K, val V, ttl time.Duration) {
	if c.capacity <= 0 || ttl <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	expiresAt := now.Add(ttl)
	if elem, ok := c.items[key]; ok {
		entry := elem.Value.(*lruEntry[K, V])
		entry.value = val
		entry.expiresAt = expiresAt
		c.order.MoveToFront(elem)
		c.purgeExpiredTailLocked(now, 8)
		return
	}

	c.purgeExpiredTailLocked(now, 8)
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

// Len 返回当前链表中存储的条目数量（含尚未被惰性淘汰的已过期条目）。
func (c *ttlLRU[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}

// Clear 清空全部缓存条目并重置内部索引结构。
func (c *ttlLRU[K, V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items = make(map[K]*list.Element, max(c.capacity, 0))
	c.order.Init()
}

// DeleteMatching 删除所有满足 match(key) == true 的缓存条目（用于按前缀清除鉴权桶缓存）。
func (c *ttlLRU[K, V]) DeleteMatching(match func(K) bool) {
	if match == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, elem := range c.items {
		if match(k) {
			c.removeElementLocked(elem)
		}
	}
}

func (c *ttlLRU[K, V]) removeElementLocked(elem *list.Element) {
	entry := elem.Value.(*lruEntry[K, V])
	delete(c.items, entry.key)
	c.order.Remove(elem)
}

// purgeExpiredTailLocked 从最久未使用的队尾顺带清理最多 maxScan 个已过期条目，
// 避免大体积 Base64 图片或网页卡片在无人再读时长期滞留堆内存（BUG 0202）。
func (c *ttlLRU[K, V]) purgeExpiredTailLocked(now time.Time, maxScan int) {
	for scanned := 0; scanned < maxScan; scanned++ {
		back := c.order.Back()
		if back == nil {
			return
		}
		entry := back.Value.(*lruEntry[K, V])
		if now.Before(entry.expiresAt) {
			return
		}
		c.removeElementLocked(back)
	}
}
