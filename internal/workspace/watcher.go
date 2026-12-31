package workspace

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/fsnotify/fsnotify"
)

// ==============================
// 导出目录监听与生命周期
// ==============================

var _ contracts.SubsystemGoroutineCounter = (*Manager)(nil)

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，
// 统计当前已激活的工作区目录监听协程数与后台 TTL 收割协程数（design/0101）。
func (m *Manager) EstimatedGoroutineCount() uint32 {
	if m == nil {
		return 0
	}
	state := &m.watches
	state.mu.Lock()
	count := uint32(len(state.roots))
	if state.reaperStarted && !state.closed {
		count++
	}
	state.mu.Unlock()
	return count
}

// SetNoticePublisher 设置合并后目录通知的回调。传 nil 停止发布通知。
// 回调可以在不同工作区并发执行，应及时返回，且不得调用 [Manager.Close]。
func (m *Manager) SetNoticePublisher(fn func(*corev1.WorkspaceFsChangedNotice)) {
	m.watches.mu.Lock()
	defer m.watches.mu.Unlock()
	m.watches.publish = fn
}

// WatchWorkspaceDirs 兼容旧单桶调用入口（委托给多端订阅隔离实现）。
func (m *Manager) WatchWorkspaceDirs(ctx context.Context, workspaceRoot string, relativeDirs []string, includeGitDir bool) (*corev1.WatchWorkspaceDirsResponse, error) {
	return m.WatchWorkspaceDirsWithSubscription(ctx, workspaceRoot, relativeDirs, includeGitDir, "", "", 0)
}

// WatchWorkspaceDirsWithSubscription 按 (clientInstanceID, subscriptionID) 隔离维护工作区目录监听集合，
// 物理 fsnotify watcher 始终订阅同一工作区全部活跃客户端的并集路径，防止多端切换工作区相互关闭监听（BUG 0113）。
func (m *Manager) WatchWorkspaceDirsWithSubscription(
	ctx context.Context,
	workspaceRoot string,
	relativeDirs []string,
	includeGitDir bool,
	clientInstanceID string,
	subscriptionID string,
	subscriptionRevision uint64,
) (*corev1.WatchWorkspaceDirsResponse, error) {
	root, adjustedDirs, err := m.openWorkspaceForRelativeList(ctx, workspaceRoot, relativeDirs, true)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	paths, hasGitMeta, truncated, err := watchPaths(root, adjustedDirs, includeGitDir)
	if err != nil {
		return nil, err
	}
	var metaSpecs []gitMetaWatchSpec
	if includeGitDir && hasGitMeta {
		metaSpecs = resolveGitMetaWatchSpecs(root)
	}

	subKey := buildWatchSubscriptionKey(clientInstanceID, subscriptionID)

	state := &m.watches
	state.mu.Lock()
	if state.closed {
		state.mu.Unlock()
		return nil, fmt.Errorf("%w: workspace watcher closed", contracts.ErrPreconditionFailed)
	}
	if err := ctx.Err(); err != nil {
		state.mu.Unlock()
		return nil, err
	}
	current := state.roots[root.Name()]
	now := time.Now()

	// 若本次提交为空且目标工作区根本不存在活跃 watcher，直接返回。
	if len(paths) == 0 && len(metaSpecs) == 0 && current == nil {
		state.mu.Unlock()
		return &corev1.WatchWorkspaceDirsResponse{WorkspaceRoot: root.Name()}, nil
	}

	if current == nil {
		watcher, err := newDirectoryWatcher(root)
		if err != nil {
			state.mu.Unlock()
			return nil, err
		}
		current = &workspaceWatch{
			watcher:    watcher,
			healthy:    true,
			metaEvents: make(chan struct{}, 1),
			done:       make(chan struct{}),
			subs:       make(map[string]watchSubscription),
		}
		if state.roots == nil {
			state.roots = make(map[string]*workspaceWatch)
		}
		state.roots[root.Name()] = current
		state.workers.Go(func() { state.run(root.Name(), current) })
	}
	state.ensureReaperLocked()
	if current.subs == nil {
		current.subs = make(map[string]watchSubscription)
	}

	// 清理已超期孤儿订阅（防止断连未显式退订的旧客户端永久占位）
	for k, existing := range current.subs {
		if k != subKey && watchSubscriptionTTL > 0 && now.Sub(existing.updatedAt) > watchSubscriptionTTL {
			delete(current.subs, k)
		}
	}

	// 同一订阅键按单调 revision 拒绝乱序旧包
	if prev, ok := current.subs[subKey]; ok && subscriptionRevision > 0 && prev.revision > subscriptionRevision {
		watchedCount := uint32(len(current.dirs))
		state.mu.Unlock()
		return &corev1.WatchWorkspaceDirsResponse{
			WatchedCount:  watchedCount,
			Truncated:     truncated,
			WorkspaceRoot: root.Name(),
		}, nil
	}

	if len(paths) == 0 && len(metaSpecs) == 0 {
		delete(current.subs, subKey)
	} else {
		current.subs[subKey] = watchSubscription{
			paths:         paths,
			metaSpecs:     metaSpecs,
			includeGitDir: includeGitDir,
			revision:      subscriptionRevision,
			updatedAt:     now,
		}
	}
	state.mu.Unlock()

	// BUG 0199: 严守 current.opMu -> state.mu 锁序，在单工作区 opMu 内基于最新 current.subs 重算并集并执行系统调用，
	// 既避免跨仓库阻塞全局 state.mu，又彻底杜绝并发调用下陈旧 unionPaths 反向覆盖最新订阅。
	watchedCount, _, syncErr := state.syncWorkspaceWatch(root, root.Name(), current)
	if syncErr != nil {
		return nil, syncErr
	}
	return &corev1.WatchWorkspaceDirsResponse{
		WatchedCount:  watchedCount,
		Truncated:     truncated,
		WorkspaceRoot: root.Name(),
	}, nil
}

// ForceUnwatchRoot 立即关闭命中 targetPath 及其子树或将其作为子目录的全部工作区目录监听与底层 os.OpenRoot 句柄（design/0105）。
//
// 该方法供临时克隆卸载、清理或一键转正前的句柄释放屏障调用，突破常规孤儿订阅 TTL 延迟，
// 严守 current.opMu -> state.mu 锁序，等待命中监听协程完全退出并触发 onRootUnwatched 清理关联缓存，
// 且不影响任何其他无关工作区的目录监听。若 targetPath 为空或未命中任何监听，返回 nil。
func (m *Manager) ForceUnwatchRoot(targetPath string) error {
	if m == nil {
		return nil
	}
	targets := normalizeUnwatchTargetPaths(targetPath)
	if len(targets) == 0 {
		return nil
	}

	type matchedWatch struct {
		rootName string
		current  *workspaceWatch
	}

	state := &m.watches
	state.mu.Lock()
	if state.closed || len(state.roots) == 0 {
		state.mu.Unlock()
		return nil
	}
	var matched []matchedWatch
	for rootName, current := range state.roots {
		if current == nil {
			continue
		}
		if isWatchRootAffectedByTarget(rootName, current.metaSpecs, targets) {
			matched = append(matched, matchedWatch{
				rootName: rootName,
				current:  current,
			})
		}
	}
	state.mu.Unlock()

	var closeErr error
	for _, item := range matched {
		// 严守 current.opMu -> state.mu 锁序，确保在途 syncWorkspaceWatch 完全结束并释放临时 os.OpenRoot。
		item.current.opMu.Lock()

		var (
			removed     bool
			oldMeta     []*gitMetaWatcher
			onUnwatched func(string)
		)
		state.mu.Lock()
		if !state.closed && state.roots[item.rootName] == item.current {
			item.current.healthy = false
			delete(state.roots, item.rootName)
			oldMeta = item.current.metaWatchers
			item.current.metaWatchers = nil
			item.current.metaSpecs = nil
			item.current.dirs = nil
			item.current.subs = nil
			item.current.watchGit = false
			onUnwatched = state.onRootUnwatched
			removed = true
		}
		state.mu.Unlock()
		item.current.opMu.Unlock()

		if !removed {
			continue
		}
		closeErr = errors.Join(closeErr, item.current.watcher.Close(), closeGitMetaWatchers(oldMeta))
		if item.current.done != nil {
			<-item.current.done
		}
		if onUnwatched != nil {
			onUnwatched(item.rootName)
		}
	}
	return closeErr
}

// Close 停止全部目录监听、后台 Git 预热与通知协程并等待退出。可并发调用，且关闭后不能重新注册监听。
func (m *Manager) Close() error {
	state := &m.watches
	state.closeOnce.Do(func() {
		state.mu.Lock()
		state.closed = true
		if state.reaperStop != nil {
			close(state.reaperStop)
			state.reaperStop = nil
		}
		var allWatchers []directoryWatcher
		var allMeta []*gitMetaWatcher
		for _, current := range state.roots {
			if current == nil {
				continue
			}
			allWatchers = append(allWatchers, current.watcher)
			allMeta = append(allMeta, current.metaWatchers...)
			current.metaWatchers = nil
		}
		state.roots = nil
		state.mu.Unlock()

		for _, w := range allWatchers {
			state.closeErr = errors.Join(state.closeErr, w.Close())
		}
		state.closeErr = errors.Join(state.closeErr, closeGitMetaWatchers(allMeta))
		state.workers.Wait()
		m.diffCallbacks.close()
		m.gitCache.close()
	})
	return state.closeErr
}

// isRootWatched 判断规范化工作区根路径是否已注册健康且含 Git 监听的活跃 watcher。
func (m *Manager) isRootWatched(root string) bool {
	if root == "" {
		return false
	}
	state := &m.watches
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return false
	}
	current := state.roots[root]
	return current != nil && current.healthy && current.watchGit
}

// ==============================
// 私有监听注册与事件合并
// ==============================

const (
	maxWatchedDirs    = 256
	watchDebounce     = 150 * time.Millisecond
	watchMaxWait      = 1000 * time.Millisecond
	maxGitPointerSize = 4096
)

// watchState 的 mu 保护注册表、回调与各工作区的 dirs。关闭后不再增加 workers。
// 锁序红线：workspaceWatch.opMu -> watchState.mu（严禁反向加锁）。
type watchState struct {
	mu              sync.Mutex
	roots           map[string]*workspaceWatch
	publish         func(*corev1.WorkspaceFsChangedNotice)
	onGitChanged    func(root string, gitMetaChanged bool)
	onDiffChanged   func(ev WorkspaceDiffChangeEvent)
	onRootUnwatched func(root string)
	reaperStop      chan struct{}
	reaperStarted   bool
	workers         sync.WaitGroup
	closed          bool
	closeOnce       sync.Once
	closeErr        error
}

const (
	watchSubscriptionTTL = 10 * time.Minute
	watchReaperInterval  = 60 * time.Second
)

// ensureReaperLocked 在首次注册目录监听时按需启动单实例后台定时收割协程（BUG 0202）。
// 调用方必须持有 s.mu。
func (s *watchState) ensureReaperLocked() {
	if s.closed || s.reaperStarted {
		return
	}
	stopCh := make(chan struct{})
	s.reaperStop = stopCh
	s.reaperStarted = true
	s.workers.Go(func() {
		ticker := time.NewTicker(watchReaperInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case now := <-ticker.C:
				s.pruneExpiredSubscriptions(now, watchSubscriptionTTL)
			}
		}
	})
}

// syncWorkspaceWatch 严守 current.opMu -> s.mu 锁序，在单工作区粒度串行重算最新订阅并集、
// 执行目录与 Git 元数据监听系统调用并原子提交状态（BUG 0199 / BUG 0202）。
// 当 root 为 nil 时按需打开 os.OpenRoot(rootName)（供后台收割缩容使用）；返回最新监听目录数与是否触发整根卸载。
func (s *watchState) syncWorkspaceWatch(root *os.Root, rootName string, current *workspaceWatch) (uint32, bool, error) {
	if current == nil {
		return 0, false, nil
	}

	current.opMu.Lock()

	s.mu.Lock()
	if s.closed || s.roots[rootName] != current {
		s.mu.Unlock()
		current.opMu.Unlock()
		return 0, false, nil
	}
	unionPaths, unionMetaSpecs, anyIncludeGit := mergeWatchSubscriptions(current.subs)
	if len(unionPaths) == 0 && len(unionMetaSpecs) == 0 {
		current.healthy = false
		delete(s.roots, rootName)
		oldMeta := current.metaWatchers
		current.metaWatchers = nil
		current.metaSpecs = nil
		current.dirs = nil
		current.watchGit = false
		onUnwatched := s.onRootUnwatched
		s.mu.Unlock()
		current.opMu.Unlock()

		closeErr := errors.Join(current.watcher.Close(), closeGitMetaWatchers(oldMeta))
		if onUnwatched != nil {
			onUnwatched(rootName)
		}
		return 0, true, closeErr
	}
	needMetaSwap := !equalGitMetaSpecs(current.metaSpecs, unionMetaSpecs)
	s.mu.Unlock()

	activeRoot := root
	var openedRoot *os.Root
	if activeRoot == nil {
		var openErr error
		openedRoot, openErr = os.OpenRoot(rootName)
		if openErr != nil {
			current.opMu.Unlock()
			return 0, false, openErr
		}
		activeRoot = openedRoot
	}

	var (
		watchErr error
		newMeta  []*gitMetaWatcher
	)
	watchErr = updateWatchPaths(activeRoot, current, unionPaths)
	if watchErr == nil && needMetaSwap {
		newMeta = startGitMetaWatchers(unionMetaSpecs, current.metaEvents)
	}
	if openedRoot != nil {
		_ = openedRoot.Close()
	}

	var (
		oldMeta     []*gitMetaWatcher
		onUnwatched func(string)
	)
	s.mu.Lock()
	stillCurrent := !s.closed && s.roots[rootName] == current
	if watchErr != nil {
		if stillCurrent {
			current.healthy = false
			delete(s.roots, rootName)
			oldMeta = current.metaWatchers
			current.metaWatchers = nil
			onUnwatched = s.onRootUnwatched
		}
		s.mu.Unlock()
		current.opMu.Unlock()

		closeErr := errors.Join(watchErr, current.watcher.Close(), closeGitMetaWatchers(oldMeta), closeGitMetaWatchers(newMeta))
		if onUnwatched != nil {
			onUnwatched(rootName)
		}
		return 0, stillCurrent, closeErr
	}
	if !stillCurrent {
		s.mu.Unlock()
		current.opMu.Unlock()
		_ = closeGitMetaWatchers(newMeta)
		return uint32(len(unionPaths)), false, nil
	}
	if needMetaSwap {
		oldMeta = current.metaWatchers
		current.metaWatchers = newMeta
		current.metaSpecs = unionMetaSpecs
		newMeta = nil
	}
	current.dirs = unionPaths
	current.watchGit = anyIncludeGit && (unionPaths[".git"] || len(current.metaWatchers) > 0)
	s.mu.Unlock()
	current.opMu.Unlock()

	_ = closeGitMetaWatchers(oldMeta)
	return uint32(len(unionPaths)), false, nil
}

// pruneExpiredSubscriptions 主动扫描所有已注册工作区，回收超过 ttl 未续租的孤儿订阅及空闲 rootWatcher，
// 彻底释放滞留的操作系统 FD 与 KQUEUE（BUG 0202）。返回本轮完全卸载的工作区根数量。
func (s *watchState) pruneExpiredSubscriptions(now time.Time, ttl time.Duration) int {
	if ttl <= 0 {
		return 0
	}
	type affectedRoot struct {
		rootName string
		current  *workspaceWatch
	}

	var affected []affectedRoot
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0
	}
	for rootName, current := range s.roots {
		if current == nil || len(current.subs) == 0 {
			continue
		}
		removedAny := false
		for k, sub := range current.subs {
			if now.Sub(sub.updatedAt) > ttl {
				delete(current.subs, k)
				removedAny = true
			}
		}
		if removedAny {
			affected = append(affected, affectedRoot{
				rootName: rootName,
				current:  current,
			})
		}
	}
	s.mu.Unlock()

	evicted := 0
	for _, item := range affected {
		if _, unwatched, _ := s.syncWorkspaceWatch(nil, item.rootName, item.current); unwatched {
			evicted++
		}
	}
	return evicted
}

type watchSubscription struct {
	paths         map[string]bool
	metaSpecs     []gitMetaWatchSpec
	includeGitDir bool
	revision      uint64
	updatedAt     time.Time
}

func buildWatchSubscriptionKey(clientInstanceID, subscriptionID string) string {
	cid := strings.TrimSpace(clientInstanceID)
	sid := strings.TrimSpace(subscriptionID)
	if cid == "" && sid == "" {
		return "__legacy__"
	}
	return cid + "\x00" + sid
}

func mergeWatchSubscriptions(subs map[string]watchSubscription) (map[string]bool, []gitMetaWatchSpec, bool) {
	unionPaths := make(map[string]bool)
	seenMeta := make(map[string]struct{})
	var unionMeta []gitMetaWatchSpec
	anyGit := false
	for _, sub := range subs {
		if sub.includeGitDir {
			anyGit = true
		}
		for p, isGit := range sub.paths {
			if prev, exists := unionPaths[p]; !exists || isGit {
				unionPaths[p] = prev || isGit
			}
		}
		for _, spec := range sub.metaSpecs {
			key := fmt.Sprintf("%s\x00%t", spec.dir, spec.filterRootKey)
			if _, ok := seenMeta[key]; ok {
				continue
			}
			seenMeta[key] = struct{}{}
			unionMeta = append(unionMeta, spec)
		}
	}
	return unionPaths, unionMeta, anyGit
}

type workspaceWatch struct {
	opMu         sync.Mutex // 保护单个工作区的 updateWatchPaths / metaWatchers 串行更新，严格先于 watchState.mu 获取（BUG 0199）
	watcher      directoryWatcher
	dirs         map[string]bool // 值为 true 时将该目录作为 Git 元数据目录处理
	watchGit     bool            // 标识是否处于 Git 仓库且已启用 Git 变更监听
	healthy      bool            // 标识底层 watcher 协程仍存活且未异常退出
	metaEvents   chan struct{}   // 附加 Git 元数据监听器（Worktree gitdir / refs/heads）的信号通道
	done         chan struct{}   // run 协程完全退出后关闭，供 ForceUnwatchRoot 同步等待句柄释放（design/0105）
	metaSpecs    []gitMetaWatchSpec
	metaWatchers []*gitMetaWatcher
	subs         map[string]watchSubscription // 按 (clientInstanceID, subscriptionID) 隔离的订阅集合（BUG 0113）
}

// directoryWatcher 使用工作区相对路径注册监听和传递事件。
type directoryWatcher interface {
	Add(string) error
	Remove(string) error
	WatchList() []string
	Close() error
	Events() <-chan fsnotify.Event
	Errors() <-chan error
}

type gitMetaWatchSpec struct {
	dir           string // 真实物理目录绝对路径
	filterRootKey bool   // true 表示仅对 HEAD/index/MERGE_HEAD/ORIG_HEAD/packed-refs 生效；false 表示目录内任意写入生效（如 refs/heads）
}

type gitMetaWatcher struct {
	root    *os.Root
	watcher directoryWatcher
	done    chan struct{}
}

func watchPaths(root *os.Root, relativeDirs []string, includeGitDir bool) (map[string]bool, bool, bool, error) {
	dirs := make(map[string]bool)
	hasGitMeta := false
	if includeGitDir {
		info, err := root.Lstat(".git")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, false, false, workspacePathError(err)
		}
		if err == nil {
			if info.IsDir() {
				dirs[".git"] = true
				hasGitMeta = true
			} else if info.Mode().IsRegular() {
				// Git Worktree 的 .git 是普通文本文件（gitdir: ...），由独立 gitMetaWatcher 承接监听。
				hasGitMeta = true
			}
		}
	}
	truncated := false
	validUserDirs := 0
	var firstSkippedErr error
	for _, input := range relativeDirs {
		rel, err := workspacePath(input, true)
		if err != nil {
			return nil, false, false, err
		}
		if _, exists := dirs[rel]; exists {
			validUserDirs++
			continue
		}
		if len(dirs) == maxWatchedDirs {
			truncated = true
			continue
		}
		if err := validateWatchDirectory(root, rel); err != nil {
			// 非根子目录遇软链、无权或瞬时消失时局部跳过，绝不连坐中断整棵根（如 $HOME）监听（design/0102）。
			if rel != "." && isSkippableSubdirWatchError(err) {
				slog.Debug("workspace watch skipped non-root subdirectory",
					"root", root.Name(),
					"rel", rel,
					"error", err,
				)
				if firstSkippedErr == nil {
					firstSkippedErr = err
				}
				continue
			}
			return nil, false, false, err
		}
		dirs[rel] = false
		validUserDirs++
	}
	if len(relativeDirs) > 0 && validUserDirs == 0 && firstSkippedErr != nil {
		return nil, false, false, firstSkippedErr
	}
	return dirs, hasGitMeta, truncated, nil
}

// resolveGitMetaWatchSpecs 解析普通仓库的 .git/refs/heads 或 Git Worktree 的外部 gitdir 与 commondir/refs/heads。
func resolveGitMetaWatchSpecs(root *os.Root) []gitMetaWatchSpec {
	info, err := root.Lstat(".git")
	if err != nil {
		return nil
	}
	var specs []gitMetaWatchSpec
	seen := make(map[string]struct{})
	addDir := func(dir string, filterRootKey bool) {
		cleaned := filepath.Clean(dir)
		if cleaned == "" {
			return
		}
		if _, dup := seen[cleaned]; dup {
			return
		}
		st, serr := os.Lstat(cleaned)
		if serr != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return
		}
		seen[cleaned] = struct{}{}
		specs = append(specs, gitMetaWatchSpec{dir: cleaned, filterRootKey: filterRootKey})
	}

	if info.IsDir() {
		// 普通仓库的主 watcher 已监听 .git 根目录；此处补齐 refs/heads 与 logs（design/0098：捕获嵌套斜杠分支提交）。
		addDir(filepath.Join(root.Name(), ".git", "refs", "heads"), false)
		addDir(filepath.Join(root.Name(), ".git", "logs"), true)
		return specs
	}

	if !info.Mode().IsRegular() {
		return nil
	}
	gitDir := readGitPointerDir(root, ".git", root.Name())
	if gitDir == "" {
		return nil
	}
	addDir(gitDir, true)
	addDir(filepath.Join(gitDir, "refs", "heads"), false)
	addDir(filepath.Join(gitDir, "logs"), true)

	// Git Worktree 通过 <gitdir>/commondir 指向主仓库共享 .git 目录，其 refs/heads 承接分支更新。
	if commonRaw, cerr := readBoundedFile(filepath.Join(gitDir, "commondir"), maxGitPointerSize); cerr == nil {
		commonLine := strings.TrimSpace(commonRaw)
		if commonLine != "" {
			commonDir := commonLine
			if !filepath.IsAbs(commonDir) {
				commonDir = filepath.Join(gitDir, commonDir)
			}
			commonDir = filepath.Clean(commonDir)
			addDir(filepath.Join(commonDir, "refs", "heads"), false)
			// 打包分支引用（packed-refs）位于 commondir 根下，一并纳入受过滤监听。
			addDir(commonDir, true)
		}
	}
	return specs
}

func readGitPointerDir(root *os.Root, rel string, baseDir string) string {
	file, err := root.Open(rel)
	if err != nil {
		return ""
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxGitPointerSize))
	if err != nil {
		return ""
	}
	line := strings.TrimSpace(strings.SplitN(string(raw), "\n", 2)[0])
	if !strings.HasPrefix(line, "gitdir:") {
		return ""
	}
	target := strings.TrimSpace(strings.TrimPrefix(line, "gitdir:"))
	if target == "" {
		return ""
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(baseDir, target)
	}
	cleaned := filepath.Clean(target)
	if resolved, rerr := filepath.EvalSymlinks(cleaned); rerr == nil {
		cleaned = resolved
	}
	return cleaned
}

func readBoundedFile(filePath string, limit int64) (string, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func equalGitMetaSpecs(a, b []gitMetaWatchSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func startGitMetaWatchers(specs []gitMetaWatchSpec, notify chan<- struct{}) []*gitMetaWatcher {
	if len(specs) == 0 {
		return nil
	}
	watchers := make([]*gitMetaWatcher, 0, len(specs))
	for _, spec := range specs {
		metaRoot, err := os.OpenRoot(spec.dir)
		if err != nil {
			continue
		}
		dw, err := newDirectoryWatcher(metaRoot)
		if err != nil {
			_ = metaRoot.Close()
			continue
		}
		if err := dw.Add("."); err != nil {
			_ = dw.Close()
			_ = metaRoot.Close()
			continue
		}
		mw := &gitMetaWatcher{
			root:    metaRoot,
			watcher: dw,
			done:    make(chan struct{}),
		}
		filterRoot := spec.filterRootKey
		go func() {
			defer close(mw.done)
			for {
				select {
				case event, ok := <-dw.Events():
					if !ok {
						return
					}
					if event.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename) == 0 {
						continue
					}
					if filterRoot && !isRelevantGitMetaFile(event.Name) {
						continue
					}
					select {
					case notify <- struct{}{}:
					default:
					}
				case _, ok := <-dw.Errors():
					if !ok {
						return
					}
				}
			}
		}()
		watchers = append(watchers, mw)
	}
	return watchers
}

func closeGitMetaWatchers(watchers []*gitMetaWatcher) error {
	var closeErr error
	for _, mw := range watchers {
		if mw == nil {
			continue
		}
		closeErr = errors.Join(closeErr, mw.watcher.Close())
		<-mw.done
		closeErr = errors.Join(closeErr, mw.root.Close())
	}
	return closeErr
}

func isRelevantGitMetaFile(rel string) bool {
	cleaned := path.Clean(rel)
	if cleaned == "." {
		return true
	}
	switch path.Base(cleaned) {
	case "index", "HEAD", "MERGE_HEAD", "ORIG_HEAD", "COMMIT_EDITMSG", "packed-refs":
		return true
	default:
		return false
	}
}

// validateWatchDirectory 逐级通过 os.Root 校验目录，拒绝符号链接。
func validateWatchDirectory(root *os.Root, rel string) error {
	var current string
	for _, part := range strings.Split(rel, "/") {
		current = path.Join(current, part)
		info, err := root.Lstat(current)
		if err != nil {
			return workspacePathError(err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: cannot watch symlink %q", os.ErrPermission, current)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: %q is not a directory", contracts.ErrInvalidArgument, current)
		}
	}
	return nil
}

// isSkippableSubdirWatchError 报告非根子目录监听遇到的错误是否属于可局部跳过的软链、权限或消失异常（design/0102）。
func isSkippableSubdirWatchError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, os.ErrPermission) ||
		errors.Is(err, os.ErrNotExist) ||
		errors.Is(err, contracts.ErrNotFound) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EPERM) ||
		errors.Is(err, syscall.ENOENT) ||
		errors.Is(err, syscall.ELOOP)
}

func updateWatchPaths(root *os.Root, current *workspaceWatch, paths map[string]bool) error {
	active := make(map[string]bool)
	for _, rel := range current.watcher.WatchList() {
		if _, keep := paths[rel]; keep {
			active[rel] = true
		} else if err := current.watcher.Remove(rel); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
			return err
		}
	}
	for rel := range paths {
		if active[rel] {
			continue
		}
		if err := validateWatchDirectory(root, rel); err != nil {
			if rel != "." && isSkippableSubdirWatchError(err) {
				slog.Debug("workspace watch update skipped non-root subdirectory",
					"root", root.Name(),
					"rel", rel,
					"error", err,
				)
				delete(paths, rel)
				continue
			}
			return err
		}
		if err := current.watcher.Add(rel); err != nil {
			wErr := workspacePathError(err)
			if rel != "." && isSkippableSubdirWatchError(wErr) {
				slog.Debug("workspace watch add skipped non-root subdirectory",
					"root", root.Name(),
					"rel", rel,
					"error", wErr,
				)
				delete(paths, rel)
				continue
			}
			return wErr
		}
	}
	return nil
}

func (s *watchState) run(root string, current *workspaceWatch) {
	if current.done != nil {
		defer close(current.done)
	}
	defer func() {
		var oldMeta []*gitMetaWatcher
		var onUnwatched func(string)
		s.mu.Lock()
		current.healthy = false
		if s.roots[root] == current {
			delete(s.roots, root)
			oldMeta = current.metaWatchers
			current.metaWatchers = nil
			onUnwatched = s.onRootUnwatched
		}
		s.mu.Unlock()
		_ = current.watcher.Close()
		_ = closeGitMetaWatchers(oldMeta)
		if onUnwatched != nil {
			onUnwatched(root)
		}
	}()

	timer := time.NewTimer(watchDebounce)
	timer.Stop()
	defer timer.Stop()

	maxTimer := time.NewTimer(watchMaxWait)
	maxTimer.Stop()
	defer maxTimer.Stop()

	dirs := make(map[string]struct{})
	files := make(map[string]struct{})
	gitChanged := false
	gitMetaChanged := false
	overflow := false
	pending := false

	armTimers := func() {
		timer.Reset(watchDebounce)
		if !pending {
			pending = true
			maxTimer.Reset(watchMaxWait)
		}
	}
	flush := func() {
		timer.Stop()
		maxTimer.Stop()
		if !pending {
			return
		}
		pending = false
		s.publishChanges(root, current, dirs, files, gitChanged, gitMetaChanged, overflow)
		clear(dirs)
		clear(files)
		gitChanged = false
		gitMetaChanged = false
		overflow = false
	}

	for {
		select {
		case event, ok := <-current.watcher.Events():
			if !ok {
				return
			}
			// 过滤纯属性/权限事件（Chmod），避免只读工具（如 git status）触发的元信息通知引发前端重刷回路。
			if event.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename) == 0 {
				continue
			}
			s.mu.Lock()
			changed, git, gitMeta, fileOverflow := collectWatchEvent(current.dirs, current.watchGit, event.Name, dirs, files)
			s.mu.Unlock()
			if changed || git || gitMeta || fileOverflow {
				gitChanged = gitChanged || git
				gitMetaChanged = gitMetaChanged || gitMeta
				overflow = overflow || fileOverflow
				armTimers()
			}
		case <-current.metaEvents:
			s.mu.Lock()
			watchGit := current.watchGit
			s.mu.Unlock()
			if watchGit {
				gitChanged = true
				gitMetaChanged = true
				armTimers()
			}
		case err, ok := <-current.watcher.Errors():
			if !ok {
				return
			}
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				s.mu.Lock()
				if current.watchGit {
					gitChanged = true
					gitMetaChanged = true
				}
				overflow = true
				for rel, isGit := range current.dirs {
					if isGit {
						gitChanged = true
						gitMetaChanged = true
					} else {
						dirs[rel] = struct{}{}
					}
				}
				s.mu.Unlock()
				armTimers()
			}
		case <-timer.C:
			flush()
		case <-maxTimer.C:
			flush()
		}
	}
}

func collectWatchEvent(
	watched map[string]bool,
	watchGit bool,
	rel string,
	dirs map[string]struct{},
	files map[string]struct{},
) (changed, git, gitMeta, fileOverflow bool) {
	parent := path.Dir(rel)
	if watched[".git"] {
		if rel == ".git" {
			git = true
			gitMeta = true
		}
		if parent == ".git" {
			switch path.Base(rel) {
			case "index":
				git = true
			case "HEAD", "MERGE_HEAD", "ORIG_HEAD", "COMMIT_EDITMSG", "packed-refs":
				git = true
				gitMeta = true
			}
		}
	}
	if isGit, ok := watched[parent]; ok && !isGit {
		dirs[parent] = struct{}{}
		changed = true
		if normFile := normalizeRelativeSlashPath(rel); normFile != "" {
			if _, watchedSelf := watched[normFile]; !watchedSelf {
				if len(files) < maxCallbackChangedPaths {
					files[normFile] = struct{}{}
				} else {
					fileOverflow = true
				}
			}
		}
	}
	if isGit, ok := watched[rel]; ok && !isGit {
		dirs[rel] = struct{}{}
		changed = true
	}
	// 当工作区开启了 Git 监听且受监控的非 .git 目录发生真实文件变更时，同步标记 Git 状态已变化（不连带失效 Worktree 列表）。
	if changed && watchGit {
		git = true
	}
	return changed, git, gitMeta, fileOverflow
}

func (s *watchState) publishChanges(
	root string,
	current *workspaceWatch,
	dirs map[string]struct{},
	files map[string]struct{},
	gitChanged, gitMetaChanged, overflow bool,
) {
	s.mu.Lock()
	publish := s.publish
	onGitChanged := s.onGitChanged
	onDiffChanged := s.onDiffChanged
	if s.roots[root] != current {
		s.mu.Unlock()
		return
	}
	changed := make([]string, 0, len(dirs))
	for rel := range dirs {
		if isGit, ok := current.dirs[rel]; ok && !isGit {
			changed = append(changed, rel)
		}
	}
	changedFiles := make([]string, 0, len(files))
	for rel := range files {
		changedFiles = append(changedFiles, rel)
	}
	gitChanged = gitChanged && current.watchGit
	gitMetaChanged = gitMetaChanged && current.watchGit
	s.mu.Unlock()

	sort.Strings(changed)
	sort.Strings(changedFiles)

	// 先在后台异步触发 Git 状态预热（非阻塞），使客户端随后读取时可直接命中单飞或新鲜快照。
	if gitChanged && onGitChanged != nil {
		onGitChanged(root, gitMetaChanged)
	}
	if onDiffChanged != nil && (gitChanged || gitMetaChanged || overflow) {
		onDiffChanged(WorkspaceDiffChangeEvent{
			WorkspaceRoot:  root,
			ChangedPaths:   changedFiles,
			ChangedDirs:    changed,
			GitChanged:     gitChanged,
			GitMetaChanged: gitMetaChanged,
			Overflow:       overflow,
		})
	}
	if publish != nil && (len(changed) > 0 || gitChanged) {
		publish(&corev1.WorkspaceFsChangedNotice{WorkspaceRoot: root, ChangedDirs: changed, GitChanged: gitChanged})
	}
}

func normalizeUnwatchTargetPaths(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	cleaned := filepath.Clean(trimmed)
	var (
		out  []string
		seen = make(map[string]struct{}, 2)
	)
	add := func(p string) {
		c := filepath.Clean(p)
		if c == "" {
			return
		}
		key := canonicalPathCompareKey(c)
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, c)
	}
	add(cleaned)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		add(resolved)
	} else {
		// 目标路径已改名或已删除时，向上逐级解析首个仍存在的祖先目录以对齐符号链接前缀（如 macOS /var -> /private/var）。
		cur := cleaned
		var tail []string
		for {
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			tail = append(tail, filepath.Base(cur))
			cur = parent
			if resolvedParent, rErr := filepath.EvalSymlinks(cur); rErr == nil {
				rebuilt := resolvedParent
				for i := len(tail) - 1; i >= 0; i-- {
					rebuilt = filepath.Join(rebuilt, tail[i])
				}
				add(rebuilt)
				break
			}
		}
	}
	return out
}

func canonicalPathCompareKey(p string) string {
	cleaned := filepath.Clean(p)
	if runtime.GOOS == "windows" {
		return strings.ToLower(cleaned)
	}
	return cleaned
}

func isWatchRootAffectedByTarget(rootName string, metaSpecs []gitMetaWatchSpec, targets []string) bool {
	if pathsEqualOrNested(rootName, targets) {
		return true
	}
	for _, spec := range metaSpecs {
		if spec.dir != "" && pathsEqualOrNested(spec.dir, targets) {
			return true
		}
	}
	return false
}

func pathsEqualOrNested(candidate string, targets []string) bool {
	normCand := canonicalPathCompareKey(candidate)
	if normCand == "" {
		return false
	}
	for _, target := range targets {
		normTarget := canonicalPathCompareKey(target)
		if normTarget == "" {
			continue
		}
		if normCand == normTarget ||
			utility.IsPathWithinBase(normCand, normTarget) ||
			utility.IsPathWithinBase(normTarget, normCand) {
			return true
		}
	}
	return false
}
