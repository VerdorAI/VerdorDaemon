package workspace

import (
	"container/list"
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
	// gitStatusCacheTTL 为存在健康目录监听时的展示层 Git 状态兜底新鲜窗口。
	// 正常变更由 watcher 实时触发失效与异步预热，长兜底窗口避免轮询反复击穿缓存。
	gitStatusCacheTTL = 45 * time.Second
	// gitWorktreeCacheTTL 为存在健康目录监听时的展示层 Worktree 列表兜底新鲜窗口。
	gitWorktreeCacheTTL = 45 * time.Second
	// gitRepoCheckTTL 为 isGitRepo 正负探测缓存新鲜窗口，避免普通非 Git 目录反复 fork git rev-parse。
	gitRepoCheckTTL = 30 * time.Second
	// gitStatusComputeTimeout 限制单次脱离首调用者取消信号的 Git 状态计算最长耗时。
	gitStatusComputeTimeout = 12 * time.Second
	// gitWorktreeComputeTimeout 限制单次脱离首调用者取消信号的 Worktree 列表计算最长耗时。
	gitWorktreeComputeTimeout = 12 * time.Second
	// gitAsyncWarmTimeout 限制后台异步预热单次 git status 的最长等待时间，防止异常仓库拖挂协程。
	gitAsyncWarmTimeout = 6 * time.Second
	// gitWorktreeDirtyConcurrency 限制并发检查多 Worktree 脏状态的协程数上限。
	gitWorktreeDirtyConcurrency = 4
	// gitWorktreeDirtyTimeout 限制单个 Worktree 脏检查的最长耗时。
	gitWorktreeDirtyTimeout = 3 * time.Second
	// gitCacheMaxEntries 限制单进程内保留的缓存工作区上限，防止长期切换仓库导致内存只增不减。
	gitCacheMaxEntries = 64
	// gitCacheIdleEvictTTL 超过该空闲时长且无监听的缓存条目可被顺手淘汰。
	gitCacheIdleEvictTTL = 10 * time.Minute
	// gitCommitHomeCacheTTL 为无筛选 skip=0 提交历史首页的短 TTL 缓存窗口。
	gitCommitHomeCacheTTL = 2500 * time.Millisecond
	// gitCommitHomeComputeTimeout 限制单次脱离首调用者取消信号的首页提交历史计算最长耗时。
	gitCommitHomeComputeTimeout = 12 * time.Second
	// gitCommitImmutableMaxEntries 限制不可变提交详情与单文件 Diff LRU 缓存各自的条目上限。
	gitCommitImmutableMaxEntries = 64
)

type gitStatusCacheEntry struct {
	resp        *corev1.GetGitStatusResponse
	dirStatuses map[string]string // 不可变预构建祖先目录徽标映射，供 ListDirectory 零拷贝只读消费
	updatedAt   time.Time
	lastAccess  time.Time
	dirty       bool
}

type gitWorktreesCacheEntry struct {
	worktrees  []*corev1.WorktreeInfo
	topLevel   string
	updatedAt  time.Time
	lastAccess time.Time
	dirty      bool
}

type gitRepoCheckEntry struct {
	isGit      bool
	topLevel   string
	checkedAt  time.Time
	lastAccess time.Time
}

type gitStatusFlight struct {
	done     chan struct{}
	startGen uint64
	resp     *corev1.GetGitStatusResponse
	err      error
}

type gitWorktreesFlight struct {
	done      chan struct{}
	startGen  uint64
	worktrees []*corev1.WorktreeInfo
	err       error
}

type gitCommitHomeKey struct {
	topLevel  string
	pageSize  uint32
	sortOrder corev1.GitCommitSortOrder
}

type gitCommitHomeCacheEntry struct {
	resp       *corev1.ListGitCommitsResponse
	updatedAt  time.Time
	lastAccess time.Time
}

type gitCommitHomeFlight struct {
	done     chan struct{}
	startGen uint64
	resp     *corev1.ListGitCommitsResponse
	err      error
}

type gitCommitDetailKey struct {
	topLevel    string
	commitHash  string
	parentIndex uint32
}

type gitCommitFileDiffKey struct {
	topLevel        string
	commitHash      string
	parentIndex     uint32
	relativePath    string
	oldRelativePath string
	contextLines    uint32
	maxBytesLimit   uint32
}

type protoLRUEntry[K comparable, V proto.Message] struct {
	key K
	val V
}

// boundedProtoLRU 为不可变 protobuf 响应提供固定容量 LRU 缓存，并在读写边界深拷贝防并发篡改。
type boundedProtoLRU[K comparable, V proto.Message] struct {
	maxEntries int
	items      map[K]*list.Element
	order      *list.List
}

func newBoundedProtoLRU[K comparable, V proto.Message](maxEntries int) *boundedProtoLRU[K, V] {
	return &boundedProtoLRU[K, V]{
		maxEntries: maxEntries,
		items:      make(map[K]*list.Element),
		order:      list.New(),
	}
}

func (l *boundedProtoLRU[K, V]) get(key K) (V, bool) {
	var zero V
	if l == nil {
		return zero, false
	}
	elem, ok := l.items[key]
	if !ok {
		return zero, false
	}
	l.order.MoveToFront(elem)
	entry := elem.Value.(protoLRUEntry[K, V])
	return cloneProtoMessage(entry.val), true
}

func (l *boundedProtoLRU[K, V]) put(key K, val V) {
	if l == nil || l.maxEntries <= 0 {
		return
	}
	cloned := cloneProtoMessage(val)
	if elem, ok := l.items[key]; ok {
		l.order.MoveToFront(elem)
		elem.Value = protoLRUEntry[K, V]{key: key, val: cloned}
		return
	}
	elem := l.order.PushFront(protoLRUEntry[K, V]{key: key, val: cloned})
	l.items[key] = elem
	for l.order.Len() > l.maxEntries {
		tail := l.order.Back()
		if tail == nil {
			break
		}
		l.order.Remove(tail)
		delete(l.items, tail.Value.(protoLRUEntry[K, V]).key)
	}
}

func (l *boundedProtoLRU[K, V]) deleteMatching(match func(K) bool) {
	if l == nil || match == nil {
		return
	}
	for elem := l.order.Front(); elem != nil; {
		next := elem.Next()
		k := elem.Value.(protoLRUEntry[K, V]).key
		if match(k) {
			l.order.Remove(elem)
			delete(l.items, k)
		}
		elem = next
	}
}

// gitCache 为工作区 Git 状态、目录徽标快照、Worktree 列表、Git 仓库归属与提交历史提供
// 每 root/topLevel 串行单飞协调、短/长 TTL 缓存、不可变 LRU 缓存、锁外深拷贝及后台异步预热能力。
type gitCache struct {
	mu                sync.Mutex
	closed            bool
	statusGen         map[string]uint64
	worktreeGen       map[string]uint64
	commitHomeGen     map[string]uint64
	statusEntries     map[string]*gitStatusCacheEntry
	worktreeEntries   map[string]*gitWorktreesCacheEntry
	commitHomeEntries map[gitCommitHomeKey]*gitCommitHomeCacheEntry
	repoChecks        map[string]*gitRepoCheckEntry
	statusFlights     map[string]*gitStatusFlight
	worktreeFlights   map[string]*gitWorktreesFlight
	commitHomeFlights map[gitCommitHomeKey]*gitCommitHomeFlight
	commitDetailLRU   *boundedProtoLRU[gitCommitDetailKey, *corev1.GetGitCommitDetailResponse]
	commitFileDiffLRU *boundedProtoLRU[gitCommitFileDiffKey, *corev1.GetFileDiffResponse]
	rewarmRequested   map[string]func(context.Context) (*corev1.GetGitStatusResponse, error)
	warmCtx           context.Context
	warmCancel        context.CancelFunc
	warmWorkers       sync.WaitGroup
}

func (c *gitCache) ensureWarmCtxLocked() context.Context {
	if c.warmCtx == nil {
		c.warmCtx, c.warmCancel = context.WithCancel(context.Background())
	}
	return c.warmCtx
}

// getStatus 获取工作区 Git 状态。
//   - watched=true 且 forceFresh=false：在健康 watcher 覆盖下命中未标脏且在 TTL 内的展示层快照；
//   - forceFresh=true：用于破坏性操作（如 Discard）前的强一致读取，绕过展示层缓存；
//   - 同 root 最多只运行一个在途计算（串行单飞），且在锁外执行 proto.Clone 避免阻塞其他工作区。
func (c *gitCache) getStatus(
	ctx context.Context,
	root string,
	watched bool,
	forceFresh bool,
	compute func(context.Context) (*corev1.GetGitStatusResponse, error),
) (*corev1.GetGitStatusResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, context.Canceled
		}
		curGen := c.statusGen[root]
		if watched && !forceFresh {
			if entry := c.statusEntries[root]; entry != nil && !entry.dirty && time.Since(entry.updatedAt) <= gitStatusCacheTTL {
				entry.lastAccess = time.Now()
				cachedResp := entry.resp
				c.mu.Unlock()
				return cloneGitStatusResponse(cachedResp), nil
			}
		}
		if existing := c.statusFlights[root]; existing != nil {
			sameGen := existing.startGen == curGen
			c.mu.Unlock()
			resp, err := waitGitStatusFlight(ctx, existing)
			if sameGen && !forceFresh {
				return resp, err
			}
			// 已有在途 flight 属于旧代次，或本次要求强一致：等待旧 flight 落幕后串行重入，
			// 绝不并发拉起第二个同 root git status 子进程。
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if sameGen && forceFresh && err == nil {
				return resp, nil
			}
			continue
		}

		flight := &gitStatusFlight{done: make(chan struct{}), startGen: curGen}
		if c.statusFlights == nil {
			c.statusFlights = make(map[string]*gitStatusFlight)
		}
		c.statusFlights[root] = flight
		baseCtx := c.ensureWarmCtxLocked()
		c.warmWorkers.Add(1)
		c.mu.Unlock()

		// 使用独立于首个调用者取消信号的上下文执行实际 git 计算，避免一个超时请求连坐所有合并等待者。
		go func(f *gitStatusFlight) {
			defer c.warmWorkers.Done()
			c.runStatusFlight(baseCtx, root, f, compute)
		}(flight)

		return waitGitStatusFlight(ctx, flight)
	}
}

func (c *gitCache) runStatusFlight(
	baseCtx context.Context,
	root string,
	flight *gitStatusFlight,
	compute func(context.Context) (*corev1.GetGitStatusResponse, error),
) {
	runCtx, cancel := context.WithTimeout(baseCtx, gitStatusComputeTimeout)
	resp, err := compute(runCtx)
	cancel()

	// 在持锁外部提前完成深拷贝与祖先目录徽标索引预构建，确保共享互斥锁只做指针替换。
	var (
		storedResp  *corev1.GetGitStatusResponse
		dirStatuses map[string]string
	)
	if err == nil && resp != nil {
		storedResp = cloneGitStatusResponse(resp)
		dirStatuses = directoryGitStatuses(storedResp.GetChanges())
	}

	var nextWarm func(context.Context) (*corev1.GetGitStatusResponse, error)
	c.mu.Lock()
	flight.resp = storedResp
	flight.err = err
	close(flight.done)
	if c.statusFlights[root] == flight {
		delete(c.statusFlights, root)
	}
	if err == nil && storedResp != nil && !c.closed && c.statusGen[root] == flight.startGen {
		if c.statusEntries == nil {
			c.statusEntries = make(map[string]*gitStatusCacheEntry)
		}
		now := time.Now()
		c.statusEntries[root] = &gitStatusCacheEntry{
			resp:        storedResp,
			dirStatuses: dirStatuses,
			updatedAt:   now,
			lastAccess:  now,
			dirty:       false,
		}
		c.pruneIdleEntriesLocked(now)
	}
	if !c.closed && c.rewarmRequested[root] != nil && c.statusFlights[root] == nil {
		nextWarm = c.rewarmRequested[root]
		delete(c.rewarmRequested, root)
	}
	c.mu.Unlock()

	if nextWarm != nil {
		c.spawnWarm(root, nextWarm)
	}
}

// peekStatusSnapshot 非阻塞只读获取已缓存的目录祖先 Git 徽标映射（零 git fork、零深拷贝）。
// 返回值 hit 表示是否存在快照，stale 表示快照已标脏或超出展示层新鲜窗口。
func (c *gitCache) peekStatusSnapshot(root string) (dirStatuses map[string]string, hit bool, stale bool) {
	if root == "" {
		return nil, false, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, false, false
	}
	entry := c.statusEntries[root]
	if entry == nil {
		return nil, false, false
	}
	entry.lastAccess = time.Now()
	isStale := entry.dirty || time.Since(entry.updatedAt) > gitStatusCacheTTL
	return entry.dirStatuses, true, isStale
}

// getWorktrees 获取工作区 Worktree 列表，支持展示层长缓存与强一致查询隔离及锁外深拷贝。
func (c *gitCache) getWorktrees(
	ctx context.Context,
	root string,
	watched bool,
	forceFresh bool,
	compute func(context.Context) ([]*corev1.WorktreeInfo, error),
) ([]*corev1.WorktreeInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, context.Canceled
		}
		curGen := c.worktreeGen[root]
		if watched && !forceFresh {
			if entry := c.worktreeEntries[root]; entry != nil && !entry.dirty && time.Since(entry.updatedAt) <= gitWorktreeCacheTTL {
				entry.lastAccess = time.Now()
				cached := entry.worktrees
				c.mu.Unlock()
				return cloneWorktreeInfos(cached), nil
			}
		}
		if existing := c.worktreeFlights[root]; existing != nil {
			sameGen := existing.startGen == curGen
			c.mu.Unlock()
			wts, err := waitGitWorktreesFlight(ctx, existing)
			if sameGen && !forceFresh {
				return wts, err
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if sameGen && forceFresh && err == nil {
				return wts, nil
			}
			continue
		}

		flight := &gitWorktreesFlight{done: make(chan struct{}), startGen: curGen}
		if c.worktreeFlights == nil {
			c.worktreeFlights = make(map[string]*gitWorktreesFlight)
		}
		c.worktreeFlights[root] = flight
		baseCtx := c.ensureWarmCtxLocked()
		c.warmWorkers.Add(1)
		c.mu.Unlock()

		go func(f *gitWorktreesFlight) {
			defer c.warmWorkers.Done()
			c.runWorktreesFlight(baseCtx, root, f, compute)
		}(flight)

		return waitGitWorktreesFlight(ctx, flight)
	}
}

func (c *gitCache) runWorktreesFlight(
	baseCtx context.Context,
	root string,
	flight *gitWorktreesFlight,
	compute func(context.Context) ([]*corev1.WorktreeInfo, error),
) {
	runCtx, cancel := context.WithTimeout(baseCtx, gitWorktreeComputeTimeout)
	wts, err := compute(runCtx)
	cancel()

	var (
		stored   []*corev1.WorktreeInfo
		topLevel string
	)
	if err == nil {
		stored = cloneWorktreeInfos(wts)
		for _, wt := range stored {
			if wt != nil && wt.GetIsMain() && wt.GetPath() != "" {
				topLevel = wt.GetPath()
				break
			}
		}
	}

	c.mu.Lock()
	flight.worktrees = stored
	flight.err = err
	close(flight.done)
	if c.worktreeFlights[root] == flight {
		delete(c.worktreeFlights, root)
	}
	if err == nil && !c.closed && c.worktreeGen[root] == flight.startGen {
		if c.worktreeEntries == nil {
			c.worktreeEntries = make(map[string]*gitWorktreesCacheEntry)
		}
		now := time.Now()
		c.worktreeEntries[root] = &gitWorktreesCacheEntry{
			worktrees:  stored,
			topLevel:   topLevel,
			updatedAt:  now,
			lastAccess: now,
			dirty:      false,
		}
		c.pruneIdleEntriesLocked(now)
	}
	c.mu.Unlock()
}

// getCommitHome 获取无筛选 skip=0 提交历史首页，使用短 TTL 缓存与按 key 串行单飞协调。
func (c *gitCache) getCommitHome(
	ctx context.Context,
	key gitCommitHomeKey,
	compute func(context.Context) (*corev1.ListGitCommitsResponse, error),
) (*corev1.ListGitCommitsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, context.Canceled
		}
		curGen := c.commitHomeGen[key.topLevel]
		if entry := c.commitHomeEntries[key]; entry != nil && time.Since(entry.updatedAt) <= gitCommitHomeCacheTTL {
			entry.lastAccess = time.Now()
			cached := entry.resp
			c.mu.Unlock()
			return cloneProtoMessage(cached), nil
		}
		if existing := c.commitHomeFlights[key]; existing != nil {
			sameGen := existing.startGen == curGen
			c.mu.Unlock()
			resp, err := waitGitCommitHomeFlight(ctx, existing)
			if sameGen {
				return resp, err
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}

		flight := &gitCommitHomeFlight{done: make(chan struct{}), startGen: curGen}
		if c.commitHomeFlights == nil {
			c.commitHomeFlights = make(map[gitCommitHomeKey]*gitCommitHomeFlight)
		}
		c.commitHomeFlights[key] = flight
		baseCtx := c.ensureWarmCtxLocked()
		c.warmWorkers.Add(1)
		c.mu.Unlock()

		go func(f *gitCommitHomeFlight) {
			defer c.warmWorkers.Done()
			c.runCommitHomeFlight(baseCtx, key, f, compute)
		}(flight)

		return waitGitCommitHomeFlight(ctx, flight)
	}
}

func (c *gitCache) runCommitHomeFlight(
	baseCtx context.Context,
	key gitCommitHomeKey,
	flight *gitCommitHomeFlight,
	compute func(context.Context) (*corev1.ListGitCommitsResponse, error),
) {
	runCtx, cancel := context.WithTimeout(baseCtx, gitCommitHomeComputeTimeout)
	resp, err := compute(runCtx)
	cancel()

	var stored *corev1.ListGitCommitsResponse
	if err == nil && resp != nil {
		stored = cloneProtoMessage(resp)
	}

	c.mu.Lock()
	flight.resp = stored
	flight.err = err
	close(flight.done)
	if c.commitHomeFlights[key] == flight {
		delete(c.commitHomeFlights, key)
	}
	if err == nil && stored != nil && !c.closed && c.commitHomeGen[key.topLevel] == flight.startGen {
		if c.commitHomeEntries == nil {
			c.commitHomeEntries = make(map[gitCommitHomeKey]*gitCommitHomeCacheEntry)
		}
		now := time.Now()
		c.commitHomeEntries[key] = &gitCommitHomeCacheEntry{
			resp:       stored,
			updatedAt:  now,
			lastAccess: now,
		}
		c.pruneIdleEntriesLocked(now)
	}
	c.mu.Unlock()
}

// lookupCommitDetail 从不可变 LRU 缓存读取克隆后的提交详情响应。
func (c *gitCache) lookupCommitDetail(key gitCommitDetailKey) (*corev1.GetGitCommitDetailResponse, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, false
	}
	return c.commitDetailLRU.get(key)
}

// storeCommitDetail 将不可变提交详情响应克隆写入有界 LRU 缓存。
func (c *gitCache) storeCommitDetail(key gitCommitDetailKey, resp *corev1.GetGitCommitDetailResponse) {
	if resp == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.commitDetailLRU == nil {
		c.commitDetailLRU = newBoundedProtoLRU[gitCommitDetailKey, *corev1.GetGitCommitDetailResponse](gitCommitImmutableMaxEntries)
	}
	c.commitDetailLRU.put(key, resp)
}

// lookupCommitFileDiff 从不可变 LRU 缓存读取克隆后的历史提交文件 Diff 响应。
func (c *gitCache) lookupCommitFileDiff(key gitCommitFileDiffKey) (*corev1.GetFileDiffResponse, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, false
	}
	return c.commitFileDiffLRU.get(key)
}

// storeCommitFileDiff 将不可变历史提交文件 Diff 响应克隆写入有界 LRU 缓存。
func (c *gitCache) storeCommitFileDiff(key gitCommitFileDiffKey, resp *corev1.GetFileDiffResponse) {
	if resp == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.commitFileDiffLRU == nil {
		c.commitFileDiffLRU = newBoundedProtoLRU[gitCommitFileDiffKey, *corev1.GetFileDiffResponse](gitCommitImmutableMaxEntries)
	}
	c.commitFileDiffLRU.put(key, resp)
}

// lookupRepoCheck 读取 isGitRepo 正负缓存。
func (c *gitCache) lookupRepoCheck(root string) (isGit bool, topLevel string, hit bool) {
	if root == "" {
		return false, "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false, "", false
	}
	entry := c.repoChecks[root]
	if entry == nil || time.Since(entry.checkedAt) > gitRepoCheckTTL {
		return false, "", false
	}
	entry.lastAccess = time.Now()
	return entry.isGit, entry.topLevel, true
}

// storeRepoCheck 写入 isGitRepo 正负缓存。
func (c *gitCache) storeRepoCheck(root string, isGit bool, topLevel string) {
	if root == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.repoChecks == nil {
		c.repoChecks = make(map[string]*gitRepoCheckEntry)
	}
	now := time.Now()
	c.repoChecks[root] = &gitRepoCheckEntry{
		isGit:      isGit,
		topLevel:   topLevel,
		checkedAt:  now,
		lastAccess: now,
	}
	c.pruneIdleEntriesLocked(now)
}

// invalidateStatus 仅失效指定工作区的 Git 状态快照，不误伤 Worktree 列表与仓库归属缓存。
func (c *gitCache) invalidateStatus(root string) {
	if root == "" {
		return
	}
	c.mu.Lock()
	c.invalidateStatusLocked(root)
	c.mu.Unlock()
}

// invalidate 失效指定工作区的 Git 状态、Worktree 列表与仓库归属正负缓存。
func (c *gitCache) invalidate(root string) {
	if root == "" {
		return
	}
	c.mu.Lock()
	c.invalidateStatusLocked(root)
	c.invalidateWorktreeLocked(root)
	delete(c.repoChecks, root)
	c.mu.Unlock()
}

// invalidateWorktreesForRepo 失效属于同一主仓库（topLevel）的所有已缓存 Worktree 列表条目。
func (c *gitCache) invalidateWorktreesForRepo(topLevel string, extraRoots ...string) {
	c.mu.Lock()
	if topLevel != "" {
		c.invalidateWorktreeLocked(topLevel)
		for cachedRoot, entry := range c.worktreeEntries {
			if entry != nil && entry.topLevel == topLevel {
				c.invalidateWorktreeLocked(cachedRoot)
			}
		}
	}
	for _, r := range extraRoots {
		if r != "" {
			c.invalidateWorktreeLocked(r)
			delete(c.repoChecks, r)
		}
	}
	c.mu.Unlock()
}

func (c *gitCache) invalidateStatusLocked(root string) {
	if c.statusGen == nil {
		c.statusGen = make(map[string]uint64)
	}
	c.statusGen[root]++
	if entry := c.statusEntries[root]; entry != nil {
		entry.dirty = true
	}
	c.invalidateCommitHomeLocked(root)
}

func (c *gitCache) invalidateCommitHomeLocked(root string) {
	if c.commitHomeGen == nil {
		c.commitHomeGen = make(map[string]uint64)
	}
	c.commitHomeGen[root]++
	topLevel := ""
	if rc := c.repoChecks[root]; rc != nil && rc.topLevel != "" && rc.topLevel != root {
		topLevel = rc.topLevel
		c.commitHomeGen[topLevel]++
	}
	for k := range c.commitHomeEntries {
		if k.topLevel == root || (topLevel != "" && k.topLevel == topLevel) {
			delete(c.commitHomeEntries, k)
		}
	}
}

func (c *gitCache) invalidateWorktreeLocked(root string) {
	if c.worktreeGen == nil {
		c.worktreeGen = make(map[string]uint64)
	}
	c.worktreeGen[root]++
	if entry := c.worktreeEntries[root]; entry != nil {
		entry.dirty = true
	}
}

// evictRoot 清理非活跃工作区的缓存条目，防止长期切换仓库导致缓存只增不减。
func (c *gitCache) evictRoot(root string) {
	if root == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.statusEntries, root)
	delete(c.worktreeEntries, root)
	delete(c.repoChecks, root)
	delete(c.rewarmRequested, root)
	for k := range c.commitHomeEntries {
		if k.topLevel == root {
			delete(c.commitHomeEntries, k)
		}
	}
	hasCommitHomeFlight := false
	for k := range c.commitHomeFlights {
		if k.topLevel == root {
			hasCommitHomeFlight = true
			break
		}
	}
	if !hasCommitHomeFlight {
		delete(c.commitHomeGen, root)
	}
	c.commitDetailLRU.deleteMatching(func(k gitCommitDetailKey) bool {
		return k.topLevel == root
	})
	c.commitFileDiffLRU.deleteMatching(func(k gitCommitFileDiffKey) bool {
		return k.topLevel == root
	})
	if c.statusFlights[root] == nil {
		delete(c.statusGen, root)
	}
	if c.worktreeFlights[root] == nil {
		delete(c.worktreeGen, root)
	}
}

// triggerWarmAsync 失效指定工作区缓存并在后台异步预热最新 Git 状态快照（非阻塞、自动合并去重）。
// includeWorktrees 为 true 时同步失效 Worktree 列表与 repoChecks（仅在 .git 元数据变更时开启）。
func (c *gitCache) triggerWarmAsync(
	root string,
	includeWorktrees bool,
	compute func(context.Context) (*corev1.GetGitStatusResponse, error),
) {
	if root == "" || compute == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.invalidateStatusLocked(root)
	if includeWorktrees {
		c.invalidateWorktreeLocked(root)
		delete(c.repoChecks, root)
	}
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

// warmIfIdle 在该 root 当前既无新鲜缓存也无在途计算时发起一次非阻塞异步预热，不递增代次。
func (c *gitCache) warmIfIdle(root string, compute func(context.Context) (*corev1.GetGitStatusResponse, error)) {
	if root == "" || compute == nil {
		return
	}
	c.mu.Lock()
	if c.closed || c.statusFlights[root] != nil {
		c.mu.Unlock()
		return
	}
	if entry := c.statusEntries[root]; entry != nil && !entry.dirty && time.Since(entry.updatedAt) <= gitStatusCacheTTL {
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
		_, _ = c.getStatus(warmCtx, root, true, false, compute)
	}()
}

// pruneIdleEntriesLocked 淘汰长时间未访问或超出容量上限的非活跃工作区条目。调用者需持有 c.mu。
func (c *gitCache) pruneIdleEntriesLocked(now time.Time) {
	if len(c.statusEntries) > gitCacheMaxEntries {
		for k, v := range c.statusEntries {
			if c.statusFlights[k] == nil && (v == nil || now.Sub(v.lastAccess) > gitCacheIdleEvictTTL) {
				delete(c.statusEntries, k)
			}
		}
		for len(c.statusEntries) > gitCacheMaxEntries {
			var oldestKey string
			var oldestTime time.Time
			for k, v := range c.statusEntries {
				if c.statusFlights[k] != nil {
					continue
				}
				if oldestKey == "" || (v != nil && v.lastAccess.Before(oldestTime)) {
					oldestKey = k
					if v != nil {
						oldestTime = v.lastAccess
					}
				}
			}
			if oldestKey == "" {
				break
			}
			delete(c.statusEntries, oldestKey)
		}
	}
	if len(c.worktreeEntries) > gitCacheMaxEntries {
		for k, v := range c.worktreeEntries {
			if c.worktreeFlights[k] == nil && (v == nil || now.Sub(v.lastAccess) > gitCacheIdleEvictTTL) {
				delete(c.worktreeEntries, k)
			}
		}
	}
	if len(c.repoChecks) > gitCacheMaxEntries*2 {
		for k, v := range c.repoChecks {
			if v == nil || now.Sub(v.lastAccess) > gitRepoCheckTTL*2 {
				delete(c.repoChecks, k)
			}
		}
	}
	if len(c.commitHomeEntries) > gitCacheMaxEntries {
		for k, v := range c.commitHomeEntries {
			if c.commitHomeFlights[k] == nil && (v == nil || now.Sub(v.updatedAt) > gitCommitHomeCacheTTL) {
				delete(c.commitHomeEntries, k)
			}
		}
	}
}

// close 取消全部后台异步预热协程并清空缓存条目。
func (c *gitCache) close() {
	c.mu.Lock()
	c.closed = true
	cancel := c.warmCancel
	c.rewarmRequested = nil
	c.statusEntries = nil
	c.worktreeEntries = nil
	c.commitHomeEntries = nil
	c.commitDetailLRU = nil
	c.commitFileDiffLRU = nil
	c.repoChecks = nil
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

func waitGitCommitHomeFlight(ctx context.Context, flight *gitCommitHomeFlight) (*corev1.ListGitCommitsResponse, error) {
	select {
	case <-flight.done:
		if flight.err != nil {
			return nil, flight.err
		}
		return cloneProtoMessage(flight.resp), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func cloneProtoMessage[T proto.Message](msg T) T {
	var zero T
	if any(msg) == nil {
		return zero
	}
	cloned, ok := proto.Clone(msg).(T)
	if !ok {
		return zero
	}
	return cloned
}

func cloneGitStatusResponse(resp *corev1.GetGitStatusResponse) *corev1.GetGitStatusResponse {
	return cloneProtoMessage(resp)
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
