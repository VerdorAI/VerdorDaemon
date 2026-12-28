package bgtrack

import (
	"sync"
	"time"
)

// ==============================
// 时钟与定时器抽象接口
// ==============================

// Timer 抽象单次延时定时器句柄，供 [Tracker] 在命令提前结束或关闭时撤销挂起的晋升任务。
type Timer interface {
	// Stop 尝试停止尚未触发的定时器；若成功阻止触发返回 true，已触发或已停止时返回 false。
	Stop() bool
}

// Clock 抽象单调墙钟时间戳与按需单次定时调度能力（design/0081）。
// 生产环境使用 [RealClock]，单元测试注入 [FakeClock] 以零真实 sleep 实现同步确定性时间推进。
type Clock interface {
	// NowUnixMs 返回当前 Unix 毫秒时间戳。
	NowUnixMs() int64

	// AfterFunc 在等待时长 d 后触发一次 fn，并返回可撤销的 [Timer] 句柄。
	AfterFunc(d time.Duration, fn func()) Timer
}

// RealClock 基于 Go 标准库 [time.Now] 与 [time.AfterFunc] 实现生产级 [Clock]。
type RealClock struct{}

// NowUnixMs 返回当前系统墙钟对应的 Unix 毫秒时间戳。
func (RealClock) NowUnixMs() int64 {
	return time.Now().UnixMilli()
}

// AfterFunc 注册基于标准库 [time.AfterFunc] 的单次定时器；当 fn 为 nil 时返回空操作定时器。
func (RealClock) AfterFunc(d time.Duration, fn func()) Timer {
	if fn == nil {
		return noopTimer{}
	}
	if d < 0 {
		d = 0
	}
	return realTimer{t: time.AfterFunc(d, fn)}
}

// FakeClock 是并发安全的确定性模拟时钟，供 `bgtrack` 及各引擎驱动单元测试复用。
//
// 所有通过 [FakeClock.AfterFunc] 注册的回调均在调用 [FakeClock.Advance] 或向前调用
// [FakeClock.SetNowUnixMs] 时按到期时间与注册先后顺序同步触发，且触发回调前必定释放内部互斥锁，
// 允许回调安全读取时钟、注册新定时器或停止其他定时器。
type FakeClock struct {
	mu      sync.Mutex        // 保护当前虚拟时间、自增序号与待触发定时器列表
	nowNs   int64             // 当前虚拟时间（Unix 纳秒精度）
	nextSeq uint64            // 定时器注册单调序号，保证同一到期时刻按 FIFO 顺序触发
	timers  []*fakeClockTimer // 尚未触发且未停止的活跃定时器集合
}

// NewFakeClock 以起始 Unix 毫秒时间戳 startUnixMs 创建 [FakeClock] 实例。
func NewFakeClock(startUnixMs int64) *FakeClock {
	return &FakeClock{
		nowNs: startUnixMs * int64(time.Millisecond),
	}
}

// NowUnixMs 线程安全地返回当前虚拟时间对应的 Unix 毫秒时间戳。
func (c *FakeClock) NowUnixMs() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nowNs / int64(time.Millisecond)
}

// AfterFunc 在虚拟时间轴上注册一个于当前时刻加 d 到期的单次定时器。
// 负值 d 钳位为 0；当 fn 为 nil 时返回空操作定时器且不计入 [FakeClock.PendingTimers]。
func (c *FakeClock) AfterFunc(d time.Duration, fn func()) Timer {
	if c == nil || fn == nil {
		return noopTimer{}
	}
	if d < 0 {
		d = 0
	}
	c.mu.Lock()
	c.nextSeq++
	ft := &fakeClockTimer{
		clock:    c,
		fireAtNs: c.nowNs + d.Nanoseconds(),
		seq:      c.nextSeq,
		fn:       fn,
		active:   true,
	}
	c.timers = append(c.timers, ft)
	c.mu.Unlock()
	return ft
}

// Advance 将虚拟时间向前推进 d，并按时间先后顺序同步触发全部到期定时器。
// 若 d < 0 则忽略；d == 0 时也会触发已到期（fireAt <= now）的定时器。
func (c *FakeClock) Advance(d time.Duration) {
	if c == nil || d < 0 {
		return
	}
	c.mu.Lock()
	targetNs := c.nowNs + d.Nanoseconds()
	c.mu.Unlock()
	c.advanceToLockedLoop(targetNs)
}

// SetNowUnixMs 将虚拟时间直接设定为 ms（Unix 毫秒）。
// 当目标时间晚于或等于当前时间时，会按序同步触发全部到期定时器；
// 当目标时间早于当前时间时，仅回拨时钟而不触发定时器。
func (c *FakeClock) SetNowUnixMs(ms int64) {
	if c == nil {
		return
	}
	targetNs := ms * int64(time.Millisecond)
	c.mu.Lock()
	if targetNs < c.nowNs {
		c.nowNs = targetNs
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	c.advanceToLockedLoop(targetNs)
}

// PendingTimers 线程安全地返回当前仍处于挂起态（未触发且未停止）的定时器总数。
func (c *FakeClock) PendingTimers() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// ==============================
// 私有定时器实现与推进循环
// ==============================

type noopTimer struct{}

// Stop 实现内部 timer 接口，空定时器无资源可释放，恒返回 false。
func (noopTimer) Stop() bool { return false }

type realTimer struct {
	t *time.Timer // 底层标准库定时器
}

// Stop 停止底层标准库定时器并返回是否在触发前成功取消。
func (r realTimer) Stop() bool {
	if r.t == nil {
		return false
	}
	return r.t.Stop()
}

type fakeClockTimer struct {
	clock    *FakeClock // 归属模拟时钟实例
	fireAtNs int64      // 预定触发时刻（Unix 纳秒）
	seq      uint64     // 同触发时刻下的注册次序
	fn       func()     // 到期回调函数
	active   bool       // 是否尚未触发且未被停止
}

// Stop 从模拟时钟队列中摘除该定时项并返回是否处于待触发状态。
func (t *fakeClockTimer) Stop() bool {
	if t == nil || t.clock == nil {
		return false
	}
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if !t.active {
		return false
	}
	t.active = false
	for i, item := range c.timers {
		if item == t {
			c.timers[i] = c.timers[len(c.timers)-1]
			c.timers[len(c.timers)-1] = nil
			c.timers = c.timers[:len(c.timers)-1]
			break
		}
	}
	return true
}

func (c *FakeClock) advanceToLockedLoop(targetNs int64) {
	for {
		c.mu.Lock()
		bestIdx := -1
		for i, item := range c.timers {
			if !item.active || item.fireAtNs > targetNs {
				continue
			}
			if bestIdx == -1 ||
				item.fireAtNs < c.timers[bestIdx].fireAtNs ||
				(item.fireAtNs == c.timers[bestIdx].fireAtNs && item.seq < c.timers[bestIdx].seq) {
				bestIdx = i
			}
		}
		if bestIdx == -1 {
			if targetNs > c.nowNs {
				c.nowNs = targetNs
			}
			c.mu.Unlock()
			return
		}

		due := c.timers[bestIdx]
		due.active = false
		c.timers[bestIdx] = c.timers[len(c.timers)-1]
		c.timers[len(c.timers)-1] = nil
		c.timers = c.timers[:len(c.timers)-1]
		if due.fireAtNs > c.nowNs {
			c.nowNs = due.fireAtNs
		}
		fn := due.fn
		c.mu.Unlock()

		if fn != nil {
			fn()
		}
	}
}
