package computer

import (
	"container/heap"
	"sync"
	"time"
)

// ==============================
// 时钟与可取消定时器抽象（支持 FakeClock 确定性单测）
// ==============================

// Timer 抽象支持停止与重置的定时器句柄。
type Timer interface {
	Stop() bool
	Reset(d time.Duration) bool
}

// Clock 抽象当前时间查询与延迟回调调度，避免超时与看门狗强绑定真实墙钟。
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, f func()) Timer
}

// RealClock 使用标准库 time 包实现生产环境时钟。
type RealClock struct{}

// Now 返回当前系统时间。
func (RealClock) Now() time.Time {
	return time.Now()
}

// AfterFunc 注册在系统时间经过 d 后异步触发的一次性定时器。
func (RealClock) AfterFunc(d time.Duration, f func()) Timer {
	return time.AfterFunc(d, f)
}

// ==============================
// FakeClock 实现（仅供测试按精确时间推进触发）
// ==============================

type fakeTimerItem struct {
	id       uint64
	deadline time.Time
	fn       func()
	active   bool
	index    int
	clock    *FakeClock
}

// Stop 取消尚未触发的虚拟定时器；若当前处于已激活队列中则返回 true。
func (t *fakeTimerItem) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if !t.active {
		return false
	}
	t.active = false
	if t.index >= 0 && t.index < len(t.clock.queue) {
		heap.Remove(&t.clock.queue, t.index)
	}
	return true
}

// Reset 将虚拟定时器重设至当前虚拟时间之后的 d 时刻触发。
func (t *fakeTimerItem) Reset(d time.Duration) bool {
	if d < 0 {
		d = 0
	}
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	wasActive := t.active
	if wasActive && t.index >= 0 && t.index < len(t.clock.queue) {
		heap.Remove(&t.clock.queue, t.index)
	}
	t.deadline = t.clock.now.Add(d)
	t.active = true
	heap.Push(&t.clock.queue, t)
	return wasActive
}

type fakeTimerHeap []*fakeTimerItem

// Len 实现 container/heap.Interface，返回待触发定时器堆长度。
func (h fakeTimerHeap) Len() int { return len(h) }

// Less 实现 container/heap.Interface，按触发截止时刻与注册序号比较先后次序。
func (h fakeTimerHeap) Less(i, j int) bool {
	if h[i].deadline.Equal(h[j].deadline) {
		return h[i].id < h[j].id
	}
	return h[i].deadline.Before(h[j].deadline)
}

// Swap 实现 container/heap.Interface，交换两个定时项并同步更新堆内索引。
func (h fakeTimerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

// Push 实现 container/heap.Interface，向堆尾压入新的定时项并记录其索引。
func (h *fakeTimerHeap) Push(x any) {
	item := x.(*fakeTimerItem)
	item.index = len(*h)
	*h = append(*h, item)
}

// Pop 实现 container/heap.Interface，弹出堆尾定时项并清空其堆引用与索引。
func (h *fakeTimerHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*h = old[:n-1]
	return item
}

// FakeClock 提供可由测试代码显式推进的确定性并发安全时钟。
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	nextID uint64
	queue  fakeTimerHeap
}

// NewFakeClock 以给定起始时刻构建 FakeClock；若传入零值则默认固定基准时间。
func NewFakeClock(start time.Time) *FakeClock {
	if start.IsZero() {
		start = time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	}
	return &FakeClock{now: start}
}

// Now 返回当前虚拟时间。
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// AfterFunc 注册虚拟定时器；回调仅在 Advance 越过到期时间时在无锁状态下执行。
func (c *FakeClock) AfterFunc(d time.Duration, f func()) Timer {
	if d < 0 {
		d = 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	item := &fakeTimerItem{
		id:       c.nextID,
		deadline: c.now.Add(d),
		fn:       f,
		active:   true,
		index:    -1,
		clock:    c,
	}
	heap.Push(&c.queue, item)
	return item
}

// Advance 将虚拟时间推进 d，并严格按到期先后顺序在锁外逐一触发到期定时器。
func (c *FakeClock) Advance(d time.Duration) {
	if d < 0 {
		return
	}
	c.mu.Lock()
	target := c.now.Add(d)
	for {
		if len(c.queue) == 0 {
			break
		}
		next := c.queue[0]
		if next.deadline.After(target) {
			break
		}
		heap.Pop(&c.queue)
		if !next.active {
			continue
		}
		next.active = false
		if next.deadline.After(c.now) {
			c.now = next.deadline
		}
		fn := next.fn
		c.mu.Unlock()
		if fn != nil {
			fn()
		}
		c.mu.Lock()
	}
	if target.After(c.now) {
		c.now = target
	}
	c.mu.Unlock()
}
