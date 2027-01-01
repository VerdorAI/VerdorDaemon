package workspace

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/fsnotify/fsnotify"
)

// ==============================
// 导出轻量 Worktree 列表探测与动态发现监听器（design/0105 §3.2）
// ==============================

// ListWorktreesPorcelainLight 仅执行单次只读 `git --no-optional-locks worktree list --porcelain` 并解析条目，
// 绝不触发逐树 `git status`，供动态工作树发现与低开销候选探测复用（design/0105 §3.2）。
func ListWorktreesPorcelainLight(ctx context.Context, workspaceRoot string) ([]contracts.LightWorktreeEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(workspaceRoot)
	if trimmed == "" || !filepath.IsAbs(trimmed) {
		return nil, fmt.Errorf("%w: workspace_root %q must be an absolute path", contracts.ErrInvalidArgument, workspaceRoot)
	}
	resolved, err := filepath.EvalSymlinks(filepath.Clean(trimmed))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: workspace_root %q does not exist", contracts.ErrNotFound, trimmed)
		}
		return nil, fmt.Errorf("%w: resolve workspace_root %q: %v", contracts.ErrInvalidArgument, trimmed, err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: workspace_root %q does not exist", contracts.ErrNotFound, resolved)
		}
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: workspace_root %q is not a directory", contracts.ErrInvalidArgument, resolved)
	}
	return listWorktreesPorcelainLightPhysical(ctx, resolved)
}

// ListWorktreesPorcelainLight 实现 [contracts.TempCloneWorkspaceOps]，先校验工作区根（兼容虚拟项目投影路径），
// 再仅执行单次只读 `git worktree list --porcelain` 返回轻量 Worktree 条目列表。
func (m *Manager) ListWorktreesPorcelainLight(ctx context.Context, workspaceRoot string) ([]contracts.LightWorktreeEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}
	return listWorktreesPorcelainLightPhysical(ctx, root)
}

// WorktreeDiscoveryWatcher 按规范化 git_common_dir 去重维护单层 `<git_common_dir>/worktrees` 监听，
// 在发现已挂载主项目新增就绪 Worktree 时回调上层（design/0105 §3.2）。
//
// 行为契约：
//   - 每个 Git 仓库最多仅占用 1 个 fsnotify 监控点（`<git_common_dir>/worktrees` 尚未创建时暂监 `<git_common_dir>` 并自动切入）；
//   - 支持 [WorktreeDiscoveryWatcher.SuppressGitCommonDir] 引用计数屏蔽自身在途 CreateWorktree 触发；
//   - 支持 [WorktreeDiscoveryWatcher.CheckDirEntriesChanged] 零 fork 目录快照比对；
//   - 遇到 `<name>/locked` 或 `entry.Locked` 时按 300ms → 1s → 2.5s 最多 3 次异步退避重检，待解锁且非 bare/prunable 后再回调；
//   - [WorktreeDiscoveryWatcher.Close] 幂等关闭所有 goroutine 与 fsnotify.Watcher，零泄露。
type WorktreeDiscoveryWatcher struct {
	watcher      *fsnotify.Watcher
	listFn       func(ctx context.Context, originRoot string) ([]contracts.LightWorktreeEntry, error)
	onDiscovered func(gitCommonDir string, entry contracts.LightWorktreeEntry)

	mu           sync.Mutex
	repos        map[string]*watchedWorktreeRepo // key: canonical gitCommonDir compare key
	watchToRepo  map[string]string               // key: canonical watched fs path compare key -> repo key
	suppressed   map[string]int                  // key: canonical gitCommonDir compare key -> in-flight suppression refcount
	dirSnapshots map[string]map[string]struct{}  // key: canonical gitCommonDir compare key -> last os.ReadDir entry set
	closed       bool

	ctx       context.Context
	cancel    context.CancelFunc
	stopCh    chan struct{}
	closeOnce sync.Once
	closeErr  error
	wg        sync.WaitGroup
}

// NewWorktreeDiscoveryWatcher 创建并启动 [WorktreeDiscoveryWatcher]。
//
// 当 listFn 为 nil 时默认使用包级 [ListWorktreesPorcelainLight]；onDiscovered 在新工作树就绪时于锁外触发。
func NewWorktreeDiscoveryWatcher(
	listFn func(ctx context.Context, originRoot string) ([]contracts.LightWorktreeEntry, error),
	onDiscovered func(gitCommonDir string, entry contracts.LightWorktreeEntry),
) (*WorktreeDiscoveryWatcher, error) {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	if listFn == nil {
		listFn = ListWorktreesPorcelainLight
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &WorktreeDiscoveryWatcher{
		watcher:      fsw,
		listFn:       listFn,
		onDiscovered: onDiscovered,
		repos:        make(map[string]*watchedWorktreeRepo),
		watchToRepo:  make(map[string]string),
		suppressed:   make(map[string]int),
		dirSnapshots: make(map[string]map[string]struct{}),
		ctx:          ctx,
		cancel:       cancel,
		stopCh:       make(chan struct{}),
	}
	w.wg.Add(1)
	go w.eventLoop()
	return w, nil
}

// SyncWatchedRepos 按 repos（gitCommonDir -> originRootPath）增量同步受监听的 Git 主仓库集合。
//
// 同一规范化 gitCommonDir 自动去重且仅保持 1 个 fsnotify 监控点；不再存在于 repos 的监听会自动移除并取消其异步重试。
func (w *WorktreeDiscoveryWatcher) SyncWatchedRepos(repos map[string]string) error {
	if w == nil {
		return nil
	}

	desired := make(map[string]desiredWatchedRepo, len(repos))
	for rawCommon, rawOrigin := range repos {
		normCommon, ok := normalizeDiscoveryPath(rawCommon)
		if !ok {
			continue
		}
		normOrigin, ok := normalizeDiscoveryPath(rawOrigin)
		if !ok {
			continue
		}
		repoKey := canonicalPathCompareKey(normCommon)
		if _, dup := desired[repoKey]; dup {
			continue
		}
		desired[repoKey] = desiredWatchedRepo{
			gitCommonDir: normCommon,
			originRoot:   normOrigin,
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return fmt.Errorf("%w: worktree discovery watcher is closed", contracts.ErrPreconditionFailed)
	}

	var syncErr error

	// 1. 移除不再需要的仓库监听并取消其挂起退避协程。
	for repoKey, existing := range w.repos {
		if _, keep := desired[repoKey]; keep {
			continue
		}
		if existing.watchedPath != "" {
			if err := w.watcher.Remove(existing.watchedPath); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
				syncErr = errors.Join(syncErr, err)
			}
			delete(w.watchToRepo, canonicalPathCompareKey(existing.watchedPath))
		}
		existing.cancelPending()
		delete(w.repos, repoKey)
		delete(w.dirSnapshots, repoKey)
	}

	// 2. 新增或更新保留仓库的监控点。
	for repoKey, want := range desired {
		if existing, ok := w.repos[repoKey]; ok {
			existing.originRoot = want.originRoot
			// 若先前监听的是 <gitCommonDir> 且如今 <gitCommonDir>/worktrees 已存在，则立即切入单层 worktrees 目录。
			if !existing.watchingWorktreesDir {
				if err := w.tryUpgradeWatchLocked(repoKey, existing); err != nil {
					syncErr = errors.Join(syncErr, err)
				}
			}
			continue
		}

		watchPath, isWorktreesDir, ok := resolveSingleWatchTarget(want.gitCommonDir)
		if !ok {
			continue
		}
		if err := w.watcher.Add(watchPath); err != nil {
			syncErr = errors.Join(syncErr, err)
			continue
		}

		worktreesDir := filepath.Join(want.gitCommonDir, "worktrees")
		knownPaths := seedKnownWorktreePaths(want.originRoot, worktreesDir)
		repoCtx, repoCancel := context.WithCancel(w.ctx)
		repo := &watchedWorktreeRepo{
			gitCommonDir:         want.gitCommonDir,
			originRoot:           want.originRoot,
			watchedPath:          watchPath,
			watchingWorktreesDir: isWorktreesDir,
			knownWorktrees:       knownPaths,
			ctx:                  repoCtx,
			cancel:               repoCancel,
			stopCh:               make(chan struct{}),
		}
		w.repos[repoKey] = repo
		w.watchToRepo[canonicalPathCompareKey(watchPath)] = repoKey
		w.dirSnapshots[repoKey] = readWorktreesDirEntryNames(worktreesDir)
	}

	return syncErr
}

// SuppressGitCommonDir 以引用计数方式抑制指定 gitCommonDir 在 Daemon 自身创建 Worktree 期间的事件自触发。
//
// 返回的 release 函数幂等，接收本次由 Daemon 自身实际新建的 Worktree 绝对路径（未创建或失败时传空串）：
// 仅将该单条规范化路径记入 knownWorktrees（绝不全量扫盘吞掉并发外部建树）；当该仓库最后一个抑制引用释放后，
// 自动异步触发一次增量扫描，立即派发窗口期内外部并发新建的其他 Worktree。
func (w *WorktreeDiscoveryWatcher) SuppressGitCommonDir(gitCommonDir string) (release func(createdWorktreePath string)) {
	if w == nil {
		return func(string) {}
	}
	normCommon, ok := normalizeDiscoveryPath(gitCommonDir)
	if !ok {
		return func(string) {}
	}
	repoKey := canonicalPathCompareKey(normCommon)

	w.mu.Lock()
	w.suppressed[repoKey]++
	w.mu.Unlock()

	var once sync.Once
	return func(createdWorktreePath string) {
		once.Do(func() {
			normCreated, hasCreated := normalizeDiscoveryPath(createdWorktreePath)
			freshEntries := readWorktreesDirEntryNames(filepath.Join(normCommon, "worktrees"))

			var (
				shouldScan bool
				scanRepo   *watchedWorktreeRepo
			)

			w.mu.Lock()
			if cur := w.suppressed[repoKey]; cur > 0 {
				cur--
				if cur == 0 {
					delete(w.suppressed, repoKey)
				} else {
					w.suppressed[repoKey] = cur
				}
			}
			repo, watched := w.repos[repoKey]
			if watched && repo != nil && !w.closed {
				if hasCreated {
					repo.knownWorktrees[canonicalPathCompareKey(normCreated)] = struct{}{}
				}
				if w.suppressed[repoKey] == 0 {
					if !repo.watchingWorktreesDir {
						_ = w.tryUpgradeWatchLocked(repoKey, repo)
					}
					w.dirSnapshots[repoKey] = freshEntries
					shouldScan = true
					scanRepo = repo
					w.wg.Add(1)
				}
			}
			w.mu.Unlock()

			if shouldScan {
				go func() {
					defer w.wg.Done()
					w.scanRepoAndNotify(repoKey, scanRepo, true)
				}()
			}
		})
	}
}

// ReconcileIfDirChanged 在低频兜底对账时以零 fork 目录快照检查 `<gitCommonDir>/worktrees`：
// 仅当目录项集合发生变更、当前未受抑制且仓库仍在监听集合内时，触发增量扫描与 Locked 退避派发，
// 复用已有 knownWorktrees 基线，绝不误把历史或刚手动卸载的 Worktree 当作新增。
func (w *WorktreeDiscoveryWatcher) ReconcileIfDirChanged(gitCommonDir string) {
	if w == nil {
		return
	}
	normCommon, ok := normalizeDiscoveryPath(gitCommonDir)
	if !ok {
		return
	}
	repoKey := canonicalPathCompareKey(normCommon)

	w.mu.Lock()
	if w.closed || w.suppressed[repoKey] > 0 {
		w.mu.Unlock()
		return
	}
	repo, watched := w.repos[repoKey]
	if !watched || repo == nil {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()

	if !w.CheckDirEntriesChanged(normCommon) {
		return
	}

	w.mu.Lock()
	if w.closed || w.suppressed[repoKey] > 0 || w.repos[repoKey] != repo {
		w.mu.Unlock()
		return
	}
	if !repo.watchingWorktreesDir {
		_ = w.tryUpgradeWatchLocked(repoKey, repo)
	}
	w.mu.Unlock()

	w.scanRepoAndNotify(repoKey, repo, true)
}

// CheckDirEntriesChanged 以零 fork 的 `os.ReadDir(<gitCommonDir>/worktrees)` 对比上次目录项名快照，
// 仅在仓库处于监听中且目录项集合新增或发生变更时返回 true，并更新内部快照。
func (w *WorktreeDiscoveryWatcher) CheckDirEntriesChanged(gitCommonDir string) bool {
	if w == nil {
		return false
	}
	normCommon, ok := normalizeDiscoveryPath(gitCommonDir)
	if !ok {
		return false
	}
	repoKey := canonicalPathCompareKey(normCommon)
	current := readWorktreesDirEntryNames(filepath.Join(normCommon, "worktrees"))

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return false
	}
	if _, watched := w.repos[repoKey]; !watched {
		return false
	}

	prev, existed := w.dirSnapshots[repoKey]
	w.dirSnapshots[repoKey] = current
	if !existed {
		return len(current) > 0
	}
	return !equalStringSets(prev, current)
}

// Close 幂等关闭底层 fsnotify.Watcher 并等待事件循环与所有退避重检协程完全退出。
func (w *WorktreeDiscoveryWatcher) Close() error {
	if w == nil {
		return nil
	}
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		for _, repo := range w.repos {
			repo.cancelPending()
		}
		clear(w.repos)
		clear(w.watchToRepo)
		clear(w.dirSnapshots)
		w.mu.Unlock()

		close(w.stopCh)
		if w.cancel != nil {
			w.cancel()
		}
		w.closeErr = w.watcher.Close()
		w.wg.Wait()
	})
	return w.closeErr
}

// ==============================
// 私有轻量解析、单层监听调度与锁定退避重检
// ==============================

const (
	lightWorktreeListTimeout      = 15 * time.Second
	worktreeEventCoalesceInterval = 50 * time.Millisecond
)

var worktreeLockedRetryBackoffs = []time.Duration{
	300 * time.Millisecond,
	1 * time.Second,
	2500 * time.Millisecond,
}

type desiredWatchedRepo struct {
	gitCommonDir string
	originRoot   string
}

type watchedWorktreeRepo struct {
	gitCommonDir         string
	originRoot           string
	watchedPath          string
	watchingWorktreesDir bool
	knownWorktrees       map[string]struct{} // key: canonical path compare key
	retryActive          bool
	pendingCoalesce      bool
	ctx                  context.Context
	cancel               context.CancelFunc
	stopCh               chan struct{}
	stopOnce             sync.Once
}

func (r *watchedWorktreeRepo) cancelPending() {
	r.stopOnce.Do(func() {
		if r.cancel != nil {
			r.cancel()
		}
		if r.stopCh != nil {
			close(r.stopCh)
		}
	})
}

func listWorktreesPorcelainLightPhysical(ctx context.Context, resolvedRoot string) ([]contracts.LightWorktreeEntry, error) {
	callCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := callCtx.Deadline(); !hasDeadline {
		callCtx, cancel = context.WithTimeout(callCtx, lightWorktreeListTimeout)
		defer cancel()
	}

	stdout, stderr, err := runGit(callCtx, resolvedRoot, "--no-optional-locks", "worktree", "list", "--porcelain")
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		lowerErr := strings.ToLower(stderr)
		if strings.Contains(lowerErr, "not a git repository") {
			return nil, newNotGitRepoError(resolvedRoot)
		}
		return nil, fmt.Errorf("git worktree list --porcelain failed: %w (%s)", err, strings.TrimSpace(stderr))
	}

	entries := parseWorktreeListPorcelainLight(stdout)
	for i := range entries {
		cleaned := filepath.Clean(entries[i].Path)
		if resolved, rErr := filepath.EvalSymlinks(cleaned); rErr == nil {
			entries[i].Path = resolved
		} else {
			entries[i].Path = cleaned
		}
	}
	return entries, nil
}

func parseWorktreeListPorcelainLight(output string) []contracts.LightWorktreeEntry {
	var (
		result  []contracts.LightWorktreeEntry
		current *contracts.LightWorktreeEntry
	)
	flush := func() {
		if current != nil && current.Path != "" {
			result = append(result, *current)
		}
		current = nil
	}

	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		if line == "" {
			flush()
			continue
		}
		switch {
		case strings.HasPrefix(line, "worktree "):
			flush()
			current = &contracts.LightWorktreeEntry{
				Path: strings.TrimSpace(strings.TrimPrefix(line, "worktree ")),
			}
		case current == nil:
			continue
		case strings.HasPrefix(line, "HEAD "):
			current.HeadCommit = strings.TrimSpace(strings.TrimPrefix(line, "HEAD "))
		case strings.HasPrefix(line, "branch "):
			ref := strings.TrimSpace(strings.TrimPrefix(line, "branch "))
			current.Branch = strings.TrimPrefix(ref, "refs/heads/")
		case line == "detached":
			current.Branch = ""
		case line == "bare":
			current.Bare = true
		case line == "locked" || strings.HasPrefix(line, "locked "):
			current.Locked = true
		case line == "prunable" || strings.HasPrefix(line, "prunable "):
			current.Prunable = true
		}
	}
	flush()
	return result
}

func (w *WorktreeDiscoveryWatcher) eventLoop() {
	defer w.wg.Done()
	for {
		select {
		case <-w.stopCh:
			return
		case ev, ok := <-w.watcher.Events:
			if !ok {
				return
			}
			if ev.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Rename|fsnotify.Remove) == 0 {
				continue
			}
			w.handleFsEvent(ev)
		case _, ok := <-w.watcher.Errors:
			if !ok {
				return
			}
		}
	}
}

func (w *WorktreeDiscoveryWatcher) handleFsEvent(ev fsnotify.Event) {
	evPath := filepath.Clean(ev.Name)
	evKey := canonicalPathCompareKey(evPath)
	parentKey := canonicalPathCompareKey(filepath.Dir(evPath))

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}

	repoKey, found := w.watchToRepo[parentKey]
	if !found {
		repoKey, found = w.watchToRepo[evKey]
	}
	if !found {
		w.mu.Unlock()
		return
	}
	repo := w.repos[repoKey]
	if repo == nil {
		w.mu.Unlock()
		return
	}

	// 若当前暂监 <gitCommonDir>，仅关心其下 worktrees 子目录的创建事件并自动切换监控点。
	if !repo.watchingWorktreesDir {
		if filepath.Base(evPath) != "worktrees" {
			st, err := os.Lstat(filepath.Join(repo.gitCommonDir, "worktrees"))
			if err != nil || !st.IsDir() || isSymlinkOrReparsePoint(filepath.Join(repo.gitCommonDir, "worktrees"), st) {
				w.mu.Unlock()
				return
			}
		}
		_ = w.tryUpgradeWatchLocked(repoKey, repo)
	}

	if w.suppressed[repoKey] > 0 {
		w.mu.Unlock()
		return
	}
	if repo.pendingCoalesce {
		w.mu.Unlock()
		return
	}
	repo.pendingCoalesce = true
	repoStop := repo.stopCh
	w.wg.Add(1)
	w.mu.Unlock()

	go func() {
		defer w.wg.Done()
		timer := time.NewTimer(worktreeEventCoalesceInterval)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-repoStop:
			return
		case <-w.stopCh:
			return
		}

		w.mu.Lock()
		if cur := w.repos[repoKey]; cur == repo {
			repo.pendingCoalesce = false
		}
		w.mu.Unlock()

		w.scanRepoAndNotify(repoKey, repo, true)
	}()
}

func (w *WorktreeDiscoveryWatcher) scanRepoAndNotify(repoKey string, repo *watchedWorktreeRepo, scheduleRetryIfLocked bool) (needRetry bool) {
	w.mu.Lock()
	if w.closed || w.repos[repoKey] != repo || w.suppressed[repoKey] > 0 {
		w.mu.Unlock()
		return false
	}
	gitCommonDir := repo.gitCommonDir
	originRoot := repo.originRoot
	repoCtx := repo.ctx
	w.mu.Unlock()

	worktreesDir := filepath.Join(gitCommonDir, "worktrees")

	scanCtx, cancel := context.WithTimeout(repoCtx, lightWorktreeListTimeout)
	defer cancel()

	entries, err := w.listFn(scanCtx, originRoot)
	if err != nil {
		w.mu.Lock()
		if !w.closed && w.repos[repoKey] == repo {
			needRetry = hasUnknownLockedWorktreeFile(worktreesDir, repo.knownWorktrees)
		}
		w.mu.Unlock()
		if needRetry && scheduleRetryIfLocked {
			w.scheduleLockedBackoff(repoKey, repo)
		}
		return needRetry
	}

	originKey := canonicalPathCompareKey(originRoot)
	activeKeys := make(map[string]struct{}, len(entries))
	var newlyDiscovered []contracts.LightWorktreeEntry

	w.mu.Lock()
	if w.closed || w.repos[repoKey] != repo || w.suppressed[repoKey] > 0 {
		w.mu.Unlock()
		return false
	}

	for _, entry := range entries {
		normPath, ok := normalizeDiscoveryPath(entry.Path)
		if !ok {
			continue
		}
		entry.Path = normPath
		pathKey := canonicalPathCompareKey(normPath)
		activeKeys[pathKey] = struct{}{}

		if entry.Bare || entry.Prunable || pathKey == originKey {
			continue
		}
		if _, alreadyKnown := repo.knownWorktrees[pathKey]; alreadyKnown {
			continue
		}
		if entry.Locked || isWorktreeEntryLockedOnDisk(worktreesDir, pathKey) {
			needRetry = true
			continue
		}

		repo.knownWorktrees[pathKey] = struct{}{}
		newlyDiscovered = append(newlyDiscovered, entry)
	}

	// 清理已被移除的旧工作树路径记录，允许后续同路径重建再次被发现。
	for knownKey := range repo.knownWorktrees {
		if knownKey == originKey {
			continue
		}
		if _, stillActive := activeKeys[knownKey]; !stillActive {
			delete(repo.knownWorktrees, knownKey)
		}
	}

	if hasUnknownLockedWorktreeFile(worktreesDir, repo.knownWorktrees) {
		needRetry = true
	}
	cb := w.onDiscovered
	w.mu.Unlock()

	if cb != nil {
		for _, entry := range newlyDiscovered {
			cb(gitCommonDir, entry)
		}
	}

	if needRetry && scheduleRetryIfLocked {
		w.scheduleLockedBackoff(repoKey, repo)
	}
	return needRetry
}

func (w *WorktreeDiscoveryWatcher) scheduleLockedBackoff(repoKey string, repo *watchedWorktreeRepo) {
	w.mu.Lock()
	if w.closed || w.repos[repoKey] != repo || repo.retryActive {
		w.mu.Unlock()
		return
	}
	repo.retryActive = true
	repoStop := repo.stopCh
	backoffs := append([]time.Duration(nil), worktreeLockedRetryBackoffs...)
	w.wg.Add(1)
	w.mu.Unlock()

	go func() {
		defer w.wg.Done()
		defer func() {
			w.mu.Lock()
			if cur := w.repos[repoKey]; cur == repo {
				repo.retryActive = false
			}
			w.mu.Unlock()
		}()

		for _, delay := range backoffs {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-repoStop:
				timer.Stop()
				return
			case <-w.stopCh:
				timer.Stop()
				return
			}
			if stillLocked := w.scanRepoAndNotify(repoKey, repo, false); !stillLocked {
				return
			}
		}
	}()
}

// tryUpgradeWatchLocked 在 <gitCommonDir>/worktrees 出现后将监控点由 <gitCommonDir> 切换至 <gitCommonDir>/worktrees。
// 调用方必须持有 w.mu。
func (w *WorktreeDiscoveryWatcher) tryUpgradeWatchLocked(repoKey string, repo *watchedWorktreeRepo) error {
	worktreesDir := filepath.Join(repo.gitCommonDir, "worktrees")
	st, err := os.Lstat(worktreesDir)
	if err != nil || !st.IsDir() || isSymlinkOrReparsePoint(worktreesDir, st) {
		return nil
	}
	if err := w.watcher.Add(worktreesDir); err != nil {
		return err
	}
	if repo.watchedPath != "" && canonicalPathCompareKey(repo.watchedPath) != canonicalPathCompareKey(worktreesDir) {
		_ = w.watcher.Remove(repo.watchedPath)
		delete(w.watchToRepo, canonicalPathCompareKey(repo.watchedPath))
	}
	repo.watchedPath = worktreesDir
	repo.watchingWorktreesDir = true
	w.watchToRepo[canonicalPathCompareKey(worktreesDir)] = repoKey
	return nil
}

func resolveSingleWatchTarget(gitCommonDir string) (watchPath string, isWorktreesDir bool, ok bool) {
	worktreesDir := filepath.Join(gitCommonDir, "worktrees")
	if st, err := os.Lstat(worktreesDir); err == nil && st.IsDir() && !isSymlinkOrReparsePoint(worktreesDir, st) {
		return worktreesDir, true, true
	}
	if st, err := os.Lstat(gitCommonDir); err == nil && st.IsDir() && !isSymlinkOrReparsePoint(gitCommonDir, st) {
		return gitCommonDir, false, true
	}
	return "", false, false
}

func normalizeDiscoveryPath(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !filepath.IsAbs(trimmed) {
		return "", false
	}
	cleaned := filepath.Clean(trimmed)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved), true
	}
	return cleaned, true
}

func seedKnownWorktreePaths(originRoot, worktreesDir string) map[string]struct{} {
	known := readLinkedWorktreePathsNoFork(worktreesDir)
	known[canonicalPathCompareKey(originRoot)] = struct{}{}
	return known
}

// readLinkedWorktreePathsNoFork 直接读取 <gitCommonDir>/worktrees/<name>/gitdir 还原已存在的工作树路径，零 git 子进程开销。
func readLinkedWorktreePathsNoFork(worktreesDir string) map[string]struct{} {
	paths := make(map[string]struct{})
	entries, err := os.ReadDir(worktreesDir)
	if err != nil {
		return paths
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if wtPath, ok := readWorktreePathFromMetaDir(filepath.Join(worktreesDir, entry.Name())); ok {
			paths[canonicalPathCompareKey(wtPath)] = struct{}{}
		}
	}
	return paths
}

func readWorktreePathFromMetaDir(metaDir string) (string, bool) {
	f, err := os.Open(filepath.Join(metaDir, "gitdir"))
	if err != nil {
		return "", false
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxGitPointerSize))
	if err != nil {
		return "", false
	}
	gitFile := strings.TrimSpace(strings.SplitN(string(raw), "\n", 2)[0])
	if gitFile == "" {
		return "", false
	}
	if !filepath.IsAbs(gitFile) {
		gitFile = filepath.Join(metaDir, gitFile)
	}
	wtDir := filepath.Dir(filepath.Clean(gitFile))
	return normalizeDiscoveryPath(wtDir)
}

func hasUnknownLockedWorktreeFile(worktreesDir string, known map[string]struct{}) bool {
	entries, err := os.ReadDir(worktreesDir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		metaDir := filepath.Join(worktreesDir, entry.Name())
		if _, err := os.Lstat(filepath.Join(metaDir, "locked")); err != nil {
			continue
		}
		wtPath, ok := readWorktreePathFromMetaDir(metaDir)
		if !ok {
			return true
		}
		if _, alreadyKnown := known[canonicalPathCompareKey(wtPath)]; !alreadyKnown {
			return true
		}
	}
	return false
}

func isWorktreeEntryLockedOnDisk(worktreesDir, targetPathKey string) bool {
	entries, err := os.ReadDir(worktreesDir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		metaDir := filepath.Join(worktreesDir, entry.Name())
		if _, err := os.Lstat(filepath.Join(metaDir, "locked")); err != nil {
			continue
		}
		if wtPath, ok := readWorktreePathFromMetaDir(metaDir); ok {
			if canonicalPathCompareKey(wtPath) == targetPathKey {
				return true
			}
		}
	}
	return false
}

func readWorktreesDirEntryNames(worktreesDir string) map[string]struct{} {
	names := make(map[string]struct{})
	entries, err := os.ReadDir(worktreesDir)
	if err != nil {
		return names
	}
	for _, entry := range entries {
		names[entry.Name()] = struct{}{}
	}
	return names
}

func equalStringSets(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}
