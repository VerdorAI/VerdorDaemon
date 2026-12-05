package workspace

import (
	"context"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有 Git 状态与 Worktree 异步缓存
// ==============================

const (
	// gitStatusCacheTTL 为活跃监听工作区的 Git 状态新鲜窗口，避免高频 RPC 重复执行 git 子进程。
	gitStatusCacheTTL = 3 * time.Second
	// gitWorktreeCacheTTL 为活跃监听工作区的 Worktree 列表新鲜窗口。
	gitWorktreeCacheTTL = 5 * time.Second
	// gitAsyncWarmTimeout 限制后台异步预热单次 git status 的最长等待时间，防止异常仓库拖挂协程。
	gitAsyncWarmTimeout = 6 * time.Second
	// gitWorktreeDirtyConcurrency 限制并发检查多 Worktree 脏状态的协程数上限。
	gitWorktreeDirtyConcurrency = 4
	// gitWorktreeDirtyTimeout 限制单个 Worktree 脏检查的最长耗时。
	gitWorktreeDirtyTimeout = 3 * time.Second
)

type gitStatusCacheEntry struct {
	resp      *corev1.GetGitStatusResponse
	updatedAt time.Time
	dirty     bool
}

type gitWorktreesCacheEntry struct {
	worktrees []*corev1.WorktreeInfo
	updatedAt time.Time
	dirty     bool
}

type gitStatusFlight struct {
	done     chan struct{}
	startGen uint64
	resp     *corev1.GetGitStatusResponse
	err      error
}

type gitWorktreesFlight struct {
	done     chan struct{}
	startGen uint64
	worktrees []*corev1.WorktreeInfo
	err      error
}

// gitCache 为工作区 Git 状态与 Worktree 列表提供单飞合并、短期快照缓存与后台异步预热能力。
// 仅对存在活跃目录监听的工作区返回 TTL 内的缓存快照，未监听目录仍每次实时计算以防漏感知外部变动。
type gitCache struct {
	mu              sync.Mutex
	closed          bool
	statusGen       map[string]uint64
	worktreeGen     map[string]uint64
	statusEntries   map[string]*gitStatusCacheEntry
	worktreeEntries map[string]*gitWorktreesCacheEntry
	statusFlights   map[string]*gitStatusFlight
	worktreeFlights map[string]*gitWorktreesFlight
	rewarmRequested map[string]func(context.Context) (*corev1.GetGitStatusResponse, error)
	warmCtx         context.Context
	warmCancel      context.CancelFunc
	warmWorkers     sync.WaitGroup
}

func (c *gitCache) ensureWarmCtxLocked() context.Context {
	if c.warmCtx == nil {
		c.warmCtx, c.warmCancel = context.WithCancel(context.Background())
	}
	return c.warmCtx
}

func (c *gitCache) getStatus(
	ctx context.Context,
	root string,
	watched bool,
	compute func(context.Context) (*corev1.GetGitStatusResponse, error),
) (*corev1.GetGitStatusResponse, error) {
	c.mu.Lock()
	curGen := c.statusGen[root]
	if watched {
		if entry := c.statusEntries[root]; entry != nil && !entry.dirty && time.Since(entry.updatedAt) <= gitStatusCacheTTL {
			cloned := cloneGitStatusResponse(entry.resp)
			c.mu.Unlock()
			return cloned, nil
		}
	}
	if flight := c.statusFlights[root]; flight != nil && flight.startGen == curGen {
		c.mu.Unlock()
		return waitGitStatusFlight(ctx, flight)
	}
	flight := &gitStatusFlight{done: make(chan struct{}), startGen: curGen}
	if c.statusFlights == nil {
		c.statusFlights = make(map[string]*gitStatusFlight)
	}
	c.statusFlights[root] = flight
	c.mu.Unlock()

	resp, err := compute(ctx)

	var nextWarm func(context.Context) (*corev1.GetGitStatusResponse, error)
	c.mu.Lock()
	flight.resp = resp
	flight.err = err
	close(flight.done)
	if c.statusFlights[root] == flight {
		delete(c.statusFlights, root)
	}
	if err == nil && resp != nil && !c.closed && c.statusGen[root] == flight.startGen {
		if c.statusEntries == nil {
			c.statusEntries = make(map[string]*gitStatusCacheEntry)
		}
		c.statusEntries[root] = &gitStatusCacheEntry{
			resp:      cloneGitStatusResponse(resp),
			updatedAt: time.Now(),
			dirty:     false,
		}
	}
	if !c.closed && c.rewarmRequested[root] != nil && c.statusFlights[root] == nil {
		nextWarm = c.rewarmRequested[root]
		delete(c.rewarmRequested, root)
	}
	c.mu.Unlock()

	if nextWarm != nil {
		c.spawnWarm(root, nextWarm)
	}

	if err != nil {
		return nil, err
	}
	return cloneGitStatusResponse(resp), nil
}

func (c *gitCache) getWorktrees(
	ctx context.Context,
	root string,
	watched bool,
	compute func(context.Context) ([]*corev1.WorktreeInfo, error),
) ([]*corev1.WorktreeInfo, error) {
	c.mu.Lock()
	curGen := c.worktreeGen[root]
	if watched {
		if entry := c.worktreeEntries[root]; entry != nil && !entry.dirty && time.Since(entry.updatedAt) <= gitWorktreeCacheTTL {
			cloned := cloneWorktreeInfos(entry.worktrees)
			c.mu.Unlock()
			return cloned, nil
		}
	}
	if flight := c.worktreeFlights[root]; flight != nil && flight.startGen == curGen {
		c.mu.Unlock()
		return waitGitWorktreesFlight(ctx, flight)
	}
	flight := &gitWorktreesFlight{done: make(chan struct{}), startGen: curGen}
	if c.worktreeFlights == nil {
		c.worktreeFlights = make(map[string]*gitWorktreesFlight)
	}
	c.worktreeFlights[root] = flight
	c.mu.Unlock()

	wts, err := compute(ctx)

	c.mu.Lock()
	flight.worktrees = wts
	flight.err = err
	close(flight.done)
	if c.worktreeFlights[root] == flight {
		delete(c.worktreeFlights, root)
	}
	if err == nil && !c.closed && c.worktreeGen[root] == flight.startGen {
		if c.worktreeEntries == nil {
			c.worktreeEntries = make(map[string]*gitWorktreesCacheEntry)
		}
		c.worktreeEntries[root] = &gitWorktreesCacheEntry{
			worktrees: cloneWorktreeInfos(wts),
			updatedAt: time.Now(),
			dirty:     false,
		}
	}
	c.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return cloneWorktreeInfos(wts), nil
}

// invalidate 递增指定工作区缓存代次并标记快照失效，确保并发计算中的旧结果不会回填脏缓存。
func (c *gitCache) invalidate(root string) {
	if root == "" {
		return
	}
	c.mu.Lock()
	c.invalidateLocked(root)
	c.mu.Unlock()
}

func (c *gitCache) invalidateLocked(root string) {
	if c.statusGen == nil {
		c.statusGen = make(map[string]uint64)
	}
	if c.worktreeGen == nil {
		c.worktreeGen = make(map[string]uint64)
	}
	c.statusGen[root]++
	c.worktreeGen[root]++
	if entry := c.statusEntries[root]; entry != nil {
		entry.dirty = true
	}
	if entry := c.worktreeEntries[root]; entry != nil {
		entry.dirty = true
	}
}

// triggerWarmAsync 失效指定工作区缓存并在后台异步预热最新 Git 状态快照（非阻塞、自动合并去重）。
func (c *gitCache) triggerWarmAsync(root string, compute func(context.Context) (*corev1.GetGitStatusResponse, error)) {
	if root == "" || compute == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.invalidateLocked(root)
	if c.statusFlights[root] != nil {
		if c.rewarmRequested == nil {
			c.rewarmRequested = make(map[string]func(context.Context) (*corev1.GetGitStatusResponse, error))
		}
		c.rewarmRequested[root] = compute
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	c.spawnWarm(root, compute)
}

func (c *gitCache) spawnWarm(root string, compute func(context.Context) (*corev1.GetGitStatusResponse, error)) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	baseCtx := c.ensureWarmCtxLocked()
	c.warmWorkers.Add(1)
	c.mu.Unlock()

	go func() {
		defer c.warmWorkers.Done()
		warmCtx, cancel := context.WithTimeout(baseCtx, gitAsyncWarmTimeout)
		defer cancel()
		_, _ = c.getStatus(warmCtx, root, false, compute)
	}()
}

// close 取消全部后台异步预热协程并清空缓存条目。
func (c *gitCache) close() {
	c.mu.Lock()
	c.closed = true
	cancel := c.warmCancel
	c.rewarmRequested = nil
	c.statusEntries = nil
	c.worktreeEntries = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.warmWorkers.Wait()
}

func waitGitStatusFlight(ctx context.Context, flight *gitStatusFlight) (*corev1.GetGitStatusResponse, error) {
	select {
	case <-flight.done:
		if flight.err != nil {
			return nil, flight.err
		}
		return cloneGitStatusResponse(flight.resp), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func waitGitWorktreesFlight(ctx context.Context, flight *gitWorktreesFlight) ([]*corev1.WorktreeInfo, error) {
	select {
	case <-flight.done:
		if flight.err != nil {
			return nil, flight.err
		}
		return cloneWorktreeInfos(flight.worktrees), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func cloneGitStatusResponse(resp *corev1.GetGitStatusResponse) *corev1.GetGitStatusResponse {
	if resp == nil {
		return nil
	}
	cloned, _ := proto.Clone(resp).(*corev1.GetGitStatusResponse)
	return cloned
}

func cloneWorktreeInfos(items []*corev1.WorktreeInfo) []*corev1.WorktreeInfo {
	if items == nil {
		return nil
	}
	out := make([]*corev1.WorktreeInfo, len(items))
	for i, item := range items {
		if item == nil {
			continue
		}
		cloned, _ := proto.Clone(item).(*corev1.WorktreeInfo)
		out[i] = cloned
	}
	return out
}
