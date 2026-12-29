package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出工作区文件检查点引擎（design/0043）
// ==============================

const (
	// maxCheckpointUntrackedFileBytes 限定纳入检查点树快照的单个未追踪文件体积上限（2 MiB）。
	// 超出上限的未追踪大二进制文件将记入 SkippedLargeFiles 并在回退删除阶段受白名单保护。
	maxCheckpointUntrackedFileBytes = 2 << 20

	// maxShadowBareFiles 限定非 Git 普通目录允许建立宿主私有影子裸库的非排除常规文件上限。
	maxShadowBareFiles = 10000

	// maxConcurrentMountOps 控制虚拟项目多挂载仓并发快照/还原的最大协程并发度。
	maxConcurrentMountOps = 4

	defaultCheckpointGitTimeout  = 5 * time.Second
	defaultCheckpointContextLine = 3
	defaultCheckpointDiffBytes   = 256 << 10 // 256 KiB

	checkpointRefPrefix = "refs/verdor/checkpoints"

	// eligibilityCacheTTL 为目录检查点资格探测缓存的新鲜窗口（供 SupportsWorkspace 单飞去重）。
	eligibilityCacheTTL = 45 * time.Second
	// eligibilityCacheMaxEntries 限制目录资格缓存的条目上限，避免长期运行无限增长。
	eligibilityCacheMaxEntries = 256
)

type targetEligibilityEntry struct {
	eligible  bool
	checkedAt time.Time
}

type targetEligibilityFlight struct {
	done      chan struct{}
	eligible  bool
	cacheable bool
}

// ProjectMountsResolver 按虚拟项目 ID 查询其挂载列表，供 [CheckpointManager] 在零耦合存储实现的前提下遍历多挂载仓。
type ProjectMountsResolver func(ctx context.Context, projectID string) ([]*contracts.ProjectMountRecord, error)

// CheckpointManagerOptions 配置 [CheckpointManager] 的状态路径、挂载解析器与文件还原通知钩子。
type CheckpointManagerOptions struct {
	DaemonDir      string                // 守护进程状态根目录（如 ~/.verdor/daemon），用于存放 checkpoints/ 与 tmp/
	HomeDir        string                // 宿主机用户主目录（留空自动回退 os.UserHomeDir），用于拦截宽泛目录扫盘
	MountsResolver ProjectMountsResolver // 可选虚拟项目挂载查询回调
	GitTimeout     time.Duration         // 单次 Git 子进程超时时间（<=0 默认 5s）
	OnRestored     func(paths []string)  // 文件还原成功后的刷新回调（例如失效 Git 缓存或通知 Watcher）
}

// CheckpointManager 实现 [contracts.WorkspaceCheckpointer]，为全量接入引擎提供宿主统一、零暂存区污染的
// 工作区双树检查点捕获、对话后外部手改检测、集合差安全还原、Unified Diff 审阅与隐藏引用回收能力。
type CheckpointManager struct {
	daemonDir      string
	homeDir        string
	mountsResolver ProjectMountsResolver
	gitTimeout     time.Duration
	onRestored     func(paths []string)

	eligMu      sync.Mutex
	eligCache   map[string]targetEligibilityEntry
	eligFlights map[string]*targetEligibilityFlight
}

var _ contracts.WorkspaceCheckpointer = (*CheckpointManager)(nil)

// NewCheckpointManager 构造宿主工作区文件检查点管理器，并在启动时尽力清扫残余临时索引文件。
func NewCheckpointManager(opts CheckpointManagerOptions) *CheckpointManager {
	homeDir := strings.TrimSpace(opts.HomeDir)
	if homeDir == "" {
		if h, err := os.UserHomeDir(); err == nil {
			homeDir = h
		}
	}
	daemonDir := strings.TrimSpace(opts.DaemonDir)
	if daemonDir == "" {
		if vh := strings.TrimSpace(os.Getenv("VERDOR_HOME")); vh != "" && filepath.IsAbs(vh) {
			daemonDir = filepath.Join(filepath.Clean(vh), "daemon")
		} else if homeDir != "" {
			daemonDir = filepath.Join(homeDir, ".verdor", "daemon")
		}
	}
	timeout := opts.GitTimeout
	if timeout <= 0 {
		timeout = defaultCheckpointGitTimeout
	}
	mgr := &CheckpointManager{
		daemonDir:      daemonDir,
		homeDir:        homeDir,
		mountsResolver: opts.MountsResolver,
		gitTimeout:     timeout,
		onRestored:     opts.OnRestored,
		eligCache:      make(map[string]targetEligibilityEntry),
		eligFlights:    make(map[string]*targetEligibilityFlight),
	}
	mgr.sweepStaleTempIndexes()
	return mgr
}

// SupportsWorkspace 探测目标会话作用域是否具备安全建立文件检查点的条件。
func (m *CheckpointManager) SupportsWorkspace(ctx context.Context, scope contracts.WorkspaceScope) bool {
	if m == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	targets, err := m.resolveMountTargets(ctx, scope)
	if err != nil || len(targets) == 0 {
		return false
	}
	seen := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		if _, dup := seen[t.targetPath]; dup {
			continue
		}
		seen[t.targetPath] = struct{}{}
		if !m.isTargetEligible(ctx, t.targetPath) {
			return false
		}
	}
	return true
}

// SupportsWorkspaceFast 在零 git 子进程 fork、零 WalkDir 扫盘的前提下快速判定列表展示所需的检查点可用性。
//
// 行为约束：
//   - 若调用方已批量预加载虚拟项目挂载（preloadedMounts != nil），直接复用以避免 1+N 数据库查询；
//   - 优先消费目录资格缓存；未命中时仅执行 O(1) 的宽泛目录检查与 .git stat 探测，
//     绝不派生 git 子进程或递归扫盘；真实 CaptureTurnStart / Restore 仍执行强一致实时探测。
func (m *CheckpointManager) SupportsWorkspaceFast(
	ctx context.Context,
	scope contracts.WorkspaceScope,
	preloadedMounts []*contracts.ProjectMountRecord,
	hasPreloadedMounts bool,
) bool {
	if m == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	targets, err := m.resolveMountTargetsWithPreloaded(ctx, scope, preloadedMounts, hasPreloadedMounts)
	if err != nil || len(targets) == 0 {
		return false
	}
	seen := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		if _, dup := seen[t.targetPath]; dup {
			continue
		}
		seen[t.targetPath] = struct{}{}
		if !m.isTargetEligibleFast(t.targetPath) {
			return false
		}
	}
	return true
}

// CaptureTurnStart 在每轮（含第 1 轮）启动前捕获全部活跃挂载点的工作树与暂存区双树快照。
func (m *CheckpointManager) CaptureTurnStart(
	ctx context.Context,
	scope contracts.WorkspaceScope,
	turnID string,
) (*contracts.WorkspaceTurnSnapshot, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: workspace checkpointer is not configured", contracts.ErrUnsupported)
	}
	sid := sanitizeRefSegment(scope.SessionID)
	tid := sanitizeRefSegment(turnID)
	if sid == "" || tid == "" {
		return nil, fmt.Errorf("%w: session_id and turn_id are required", contracts.ErrInvalidArgument)
	}
	return m.captureScope(ctx, scope, func(mountKey string) string {
		return fmt.Sprintf("%s/%s/%s/%s", checkpointRefPrefix, sid, tid, sanitizeRefSegment(mountKey))
	})
}

// CaptureRedoSnapshot 在执行文件回退前将当前实时磁盘态拍为 Redo 保护快照。
func (m *CheckpointManager) CaptureRedoSnapshot(
	ctx context.Context,
	scope contracts.WorkspaceScope,
	redoKey string,
) (*contracts.WorkspaceTurnSnapshot, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: workspace checkpointer is not configured", contracts.ErrUnsupported)
	}
	sid := sanitizeRefSegment(scope.SessionID)
	rkey := sanitizeRefSegment(redoKey)
	if sid == "" || rkey == "" {
		return nil, fmt.Errorf("%w: session_id and redo_key are required", contracts.ErrInvalidArgument)
	}
	return m.captureScope(ctx, scope, func(mountKey string) string {
		return fmt.Sprintf("%s/%s/redo-%s/%s", checkpointRefPrefix, sid, rkey, sanitizeRefSegment(mountKey))
	})
}

// FinalizeTurnEnd 在回合结束结算时计算 PostTurnWorktreeTreeSHA 及本轮文件增删统计。
func (m *CheckpointManager) FinalizeTurnEnd(
	ctx context.Context,
	_ contracts.WorkspaceScope,
	preSnap *contracts.WorkspaceTurnSnapshot,
) (*contracts.WorkspaceTurnSnapshot, error) {
	if m == nil || preSnap == nil || len(preSnap.Mounts) == 0 {
		return preSnap, nil
	}
	out := cloneWorkspaceSnapshot(preSnap)
	out.SettledAtMs = time.Now().UnixMilli()

	sem := make(chan struct{}, maxConcurrentMountOps)
	var wg sync.WaitGroup
	for i := range out.Mounts {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			ms := &out.Mounts[idx]
			curTree, _, err := m.captureLiveWorktreeTree(ctx, *ms)
			if err != nil || curTree == "" {
				return
			}
			ms.PostTurnWorktreeTreeSHA = curTree
			if curTree == ms.WorktreeTreeSHA {
				ms.TurnFilesChanged = 0
				ms.TurnAdditions = 0
				ms.TurnDeletions = 0
				return
			}
			files, turnChanges, add, del, err := m.diffTreesSummaryWithRaw(ctx, ms.GitCommonDir, ms.TargetPath, ms.WorktreeTreeSHA, curTree, ms.MountKey, ms.MountAlias)
			if err == nil {
				ms.TurnFilesChanged = uint32(len(files))
				ms.TurnAdditions = add
				ms.TurnDeletions = del
				if ms.Kind == contracts.MountCheckpointGitCommon {
					ms.TurnChanges = turnChanges
				}
			}
		}()
	}
	wg.Wait()
	return out, nil
}

// DetectExternalDrift 比对当前实时磁盘状态与最近活跃轮次的 PostTurnWorktreeTreeSHA，
// 返回对话结束后被外部手工修改的文件路径列表。
func (m *CheckpointManager) DetectExternalDrift(
	ctx context.Context,
	_ contracts.WorkspaceScope,
	latestSnap *contracts.WorkspaceTurnSnapshot,
) ([]string, error) {
	if m == nil || latestSnap == nil || len(latestSnap.Mounts) == 0 {
		return nil, nil
	}
	var drifted []string
	multi := len(latestSnap.Mounts) > 1
	for _, ms := range latestSnap.Mounts {
		baselineTree := strings.TrimSpace(ms.PostTurnWorktreeTreeSHA)
		if baselineTree == "" {
			// 若末轮尚未记录 PostTurn 基准，则保守跳过外部漂移误报。
			continue
		}
		curTree, _, err := m.captureLiveWorktreeTree(ctx, ms)
		if err != nil || curTree == "" || curTree == baselineTree {
			continue
		}
		files, _, _, err := m.diffTreesSummary(ctx, ms.GitCommonDir, ms.TargetPath, baselineTree, curTree, ms.MountKey, ms.MountAlias)
		if err != nil {
			continue
		}
		for _, f := range files {
			label := f.GetPath()
			if multi && strings.TrimSpace(ms.MountAlias) != "" {
				label = ms.MountAlias + "/" + label
			}
			drifted = append(drifted, label)
		}
	}
	sort.Strings(drifted)
	return drifted, nil
}

// RestoreSnapshot 按目标快照原子还原各挂载点的工作树文件、可执行权限与真实 Git 暂存区。
func (m *CheckpointManager) RestoreSnapshot(
	ctx context.Context,
	_ contracts.WorkspaceScope,
	snap *contracts.WorkspaceTurnSnapshot,
) (uint32, error) {
	if m == nil {
		return 0, fmt.Errorf("%w: workspace checkpointer is not configured", contracts.ErrUnsupported)
	}
	if snap == nil || len(snap.Mounts) == 0 {
		return 0, fmt.Errorf("%w: workspace checkpoint snapshot is empty", contracts.ErrPreconditionFailed)
	}

	var (
		totalRestored uint32
		restoredPaths []string
	)
	for _, ms := range snap.Mounts {
		count, err := m.restoreSingleMount(ctx, ms)
		if err != nil {
			return totalRestored, err
		}
		totalRestored += count
		if strings.TrimSpace(ms.TargetPath) != "" {
			restoredPaths = append(restoredPaths, ms.TargetPath)
		}
	}
	if m.onRestored != nil && len(restoredPaths) > 0 {
		m.onRestored(restoredPaths)
	}
	return totalRestored, nil
}

// DiffToCurrent 计算指定历史快照相对当前工作区的累计文件变更统计或单文件/全量 Unified Diff。
func (m *CheckpointManager) DiffToCurrent(
	ctx context.Context,
	_ contracts.WorkspaceScope,
	snap *contracts.WorkspaceTurnSnapshot,
	opts contracts.CheckpointDiffOptions,
) (*contracts.CheckpointDiffResult, error) {
	if m == nil || snap == nil || len(snap.Mounts) == 0 {
		return &contracts.CheckpointDiffResult{}, nil
	}
	ctxLines := opts.ContextLines
	if ctxLines == 0 {
		ctxLines = defaultCheckpointContextLine
	}
	maxBytes := int(opts.MaxBytes)
	if maxBytes <= 0 {
		maxBytes = defaultCheckpointDiffBytes
	}
	filterMount := strings.TrimSpace(opts.MountKey)
	relPath := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(opts.RelativePath)), "/")

	res := &contracts.CheckpointDiffResult{}
	var patchBuilder strings.Builder

	for _, ms := range snap.Mounts {
		if filterMount != "" && ms.MountKey != filterMount && ms.MountAlias != filterMount {
			continue
		}
		curTree, _, err := m.captureLiveWorktreeTree(ctx, ms)
		if err != nil || curTree == "" || curTree == ms.WorktreeTreeSHA {
			continue
		}

		files, add, del, err := m.diffTreesSummary(ctx, ms.GitCommonDir, ms.TargetPath, ms.WorktreeTreeSHA, curTree, ms.MountKey, ms.MountAlias)
		if err == nil {
			res.FilesChanged += uint32(len(files))
			res.Additions += add
			res.Deletions += del
			if opts.IncludeFileList {
				res.Files = append(res.Files, files...)
			}
		}

		if !opts.IncludePatch {
			continue
		}

		diffArgs := []string{
			"diff-tree", "-p", "-r", "-M",
			fmt.Sprintf("-U%d", ctxLines),
			ms.WorktreeTreeSHA, curTree,
		}
		if relPath != "" {
			diffArgs = append(diffArgs, "--", relPath)
		}
		patch, _, pErr := m.runScopedGit(ctx, ms.GitCommonDir, ms.TargetPath, "", nil, diffArgs...)
		if pErr == nil && patch != "" {
			if patchBuilder.Len() > 0 && !strings.HasSuffix(patchBuilder.String(), "\n") {
				patchBuilder.WriteByte('\n')
			}
			patchBuilder.WriteString(patch)
		}

		if relPath != "" {
			isBin := false
			for _, f := range files {
				if f.GetPath() == relPath && f.GetIsBinary() {
					isBin = true
					break
				}
			}
			res.IsBinary = res.IsBinary || isBin
			if !isBin {
				oldText, oldTrunc := m.readTreeBlobText(ctx, ms.GitCommonDir, ms.WorktreeTreeSHA, relPath, maxBytes)
				newText, newTrunc := m.readTreeBlobText(ctx, ms.GitCommonDir, curTree, relPath, maxBytes)
				res.OldContent = oldText
				res.NewContent = newText
				if oldTrunc || newTrunc {
					res.Truncated = true
				}
			}
			break
		}
	}

	rawPatch := patchBuilder.String()
	if len(rawPatch) > maxBytes {
		res.Truncated = true
		rawPatch = rawPatch[:maxBytes]
		rawPatch = rawPatch[:utility.CompleteUTF8Prefix([]byte(rawPatch))]
	}
	res.UnifiedDiff = rawPatch
	return res, nil
}

// PruneSessionRefs 批量删除已淘汰回合或整个会话的隐藏 refs/verdor/checkpoints/<sid>/* 引用及私有影子裸库。
func (m *CheckpointManager) PruneSessionRefs(
	ctx context.Context,
	sessionID string,
	snaps []*contracts.WorkspaceTurnSnapshot,
	deleteAll bool,
) error {
	if m == nil || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	sid := sanitizeRefSegment(sessionID)
	refsByGitDir := make(map[string]map[string]struct{})
	gitDirs := make(map[string]struct{})

	for _, snap := range snaps {
		if snap == nil {
			continue
		}
		for _, ms := range snap.Mounts {
			gdir := strings.TrimSpace(ms.GitCommonDir)
			if gdir == "" {
				continue
			}
			gitDirs[gdir] = struct{}{}
			if ms.Kind == contracts.MountCheckpointShadowBare && deleteAll {
				continue
			}
			if ref := strings.TrimSpace(ms.PinnedRef); ref != "" {
				if refsByGitDir[gdir] == nil {
					refsByGitDir[gdir] = make(map[string]struct{})
				}
				refsByGitDir[gdir][ref] = struct{}{}
			}
		}
	}

	var firstErr error
	if deleteAll {
		prefix := fmt.Sprintf("%s/%s/", checkpointRefPrefix, sid)
		for gdir := range gitDirs {
			if m.isShadowBareDir(gdir) {
				continue
			}
			out, _, err := m.runScopedGit(ctx, gdir, "", "", nil, "for-each-ref", "--format=%(refname)", prefix)
			if err != nil {
				continue
			}
			for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
				ref := strings.TrimSpace(line)
				if strings.HasPrefix(ref, prefix) {
					if refsByGitDir[gdir] == nil {
						refsByGitDir[gdir] = make(map[string]struct{})
					}
					refsByGitDir[gdir][ref] = struct{}{}
				}
			}
		}
	}

	for gdir, refSet := range refsByGitDir {
		if len(refSet) == 0 {
			continue
		}
		if _, err := os.Stat(gdir); err != nil {
			continue
		}
		var stdin bytes.Buffer
		for ref := range refSet {
			stdin.WriteString("delete ")
			stdin.WriteString(ref)
			stdin.WriteByte('\n')
		}
		if _, _, err := m.runScopedGit(ctx, gdir, "", "", &stdin, "update-ref", "--stdin"); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if deleteAll {
		shadowSessionDir := m.sessionShadowRootDir(sid)
		if shadowSessionDir != "" {
			if err := os.RemoveAll(shadowSessionDir); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// ==============================
// 私有三拓扑快照捕获与集合差物化核心
// ==============================

type resolvedMountTarget struct {
	mountKey   string
	mountAlias string
	targetPath string
	isWorktree bool
}

var defaultShadowExcludeLines = []string{
	".git/",
	"node_modules/",
	"target/",
	"dist/",
	"build/",
	".next/",
	".nuxt/",
	".turbo/",
	".cache/",
	".venv/",
	"venv/",
	"__pycache__/",
	"*.dmg",
	"*.pkg",
	"*.iso",
}

func (m *CheckpointManager) resolveMountTargets(ctx context.Context, scope contracts.WorkspaceScope) ([]resolvedMountTarget, error) {
	return m.resolveMountTargetsWithPreloaded(ctx, scope, nil, false)
}

func (m *CheckpointManager) resolveMountTargetsWithPreloaded(
	ctx context.Context,
	scope contracts.WorkspaceScope,
	preloadedMounts []*contracts.ProjectMountRecord,
	hasPreloadedMounts bool,
) ([]resolvedMountTarget, error) {
	if pid := strings.TrimSpace(scope.ProjectID); pid != "" {
		var mounts []*contracts.ProjectMountRecord
		if hasPreloadedMounts {
			mounts = preloadedMounts
		} else if m.mountsResolver != nil {
			var err error
			mounts, err = m.mountsResolver(ctx, pid)
			if err != nil {
				return nil, err
			}
		} else {
			// 若会话关联了虚拟项目但尚未注入 MountsResolver 且未预加载，拒绝直接扫软链投影父目录 p/<hash>/。
			return nil, nil
		}
		var out []resolvedMountTarget
		for _, rec := range mounts {
			if rec == nil || rec.Status != contracts.MountStatusActive {
				continue
			}
			target := strings.TrimSpace(rec.ActiveTargetPath)
			if target == "" {
				target = strings.TrimSpace(rec.OriginRootPath)
			}
			clean, ok := normalizeRealDirectory(target)
			if !ok {
				continue
			}
			mkey := strings.TrimSpace(rec.MountID)
			if mkey == "" {
				mkey = strings.TrimSpace(rec.MountAlias)
			}
			if mkey == "" {
				mkey = "mount"
			}
			out = append(out, resolvedMountTarget{
				mountKey:   mkey,
				mountAlias: strings.TrimSpace(rec.MountAlias),
				targetPath: clean,
				isWorktree: rec.IsWorktree,
			})
		}
		return out, nil
	}

	raw := strings.TrimSpace(scope.EffectiveCWD)
	if raw == "" {
		raw = strings.TrimSpace(scope.WorkspaceRoot)
	}
	if raw == "" {
		return nil, nil
	}
	clean, ok := normalizeRealDirectory(raw)
	if !ok {
		return nil, nil
	}
	return []resolvedMountTarget{{
		mountKey:   "primary",
		targetPath: clean,
		isWorktree: scope.IsWorktree,
	}}, nil
}

func (m *CheckpointManager) isTargetEligibleFast(targetPath string) bool {
	if m.isBroadSystemDirectory(targetPath) {
		return false
	}
	now := time.Now()
	if eligible, ok := m.lookupEligibilityCache(targetPath, now); ok {
		return eligible
	}
	// 零 fork 快速判定：工作区根目录下存在 .git 目录或 Worktree .git 文件即可安全启用 Git 检查点。
	if _, err := os.Stat(filepath.Join(targetPath, ".git")); err == nil {
		m.storeEligibilityCache(targetPath, true, now)
		return true
	}
	// 非 Git 普通目录：列表展示路径绝不执行 WalkDir 扫盘；只要配置了 daemonDir 且目录合法，
	// 列表乐观返回 true，由进入单会话或真实捕获时再做精确文件数上限校验。
	return strings.TrimSpace(m.daemonDir) != ""
}

func (m *CheckpointManager) lookupEligibilityCache(key string, now time.Time) (bool, bool) {
	m.eligMu.Lock()
	defer m.eligMu.Unlock()
	if entry, ok := m.eligCache[key]; ok && now.Sub(entry.checkedAt) < eligibilityCacheTTL {
		return entry.eligible, true
	}
	return false, false
}

func (m *CheckpointManager) storeEligibilityCache(key string, eligible bool, now time.Time) {
	m.eligMu.Lock()
	defer m.eligMu.Unlock()
	if m.eligCache == nil {
		m.eligCache = make(map[string]targetEligibilityEntry)
	}
	if len(m.eligCache) >= eligibilityCacheMaxEntries {
		for k, v := range m.eligCache {
			if now.Sub(v.checkedAt) >= eligibilityCacheTTL {
				delete(m.eligCache, k)
			}
		}
		if len(m.eligCache) >= eligibilityCacheMaxEntries {
			clear(m.eligCache)
		}
	}
	m.eligCache[key] = targetEligibilityEntry{
		eligible:  eligible,
		checkedAt: now,
	}
}

func (m *CheckpointManager) isTargetEligible(ctx context.Context, targetPath string) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if m.isBroadSystemDirectory(targetPath) {
		return false
	}
	now := time.Now()
	if eligible, ok := m.lookupEligibilityCache(targetPath, now); ok {
		return eligible
	}

	m.eligMu.Lock()
	if entry, ok := m.eligCache[targetPath]; ok && now.Sub(entry.checkedAt) < eligibilityCacheTTL {
		m.eligMu.Unlock()
		return entry.eligible
	}
	if flight, ok := m.eligFlights[targetPath]; ok {
		m.eligMu.Unlock()
		if ctx == nil {
			<-flight.done
			return flight.eligible
		}
		select {
		case <-flight.done:
			return flight.eligible
		case <-ctx.Done():
			return false
		}
	}
	if m.eligFlights == nil {
		m.eligFlights = make(map[string]*targetEligibilityFlight)
	}
	flight := &targetEligibilityFlight{done: make(chan struct{})}
	m.eligFlights[targetPath] = flight
	m.eligMu.Unlock()

	eligible, cacheable := m.computeTargetEligible(ctx, targetPath)
	flight.eligible = eligible
	flight.cacheable = cacheable

	m.eligMu.Lock()
	delete(m.eligFlights, targetPath)
	m.eligMu.Unlock()
	if cacheable {
		m.storeEligibilityCache(targetPath, eligible, time.Now())
	}
	close(flight.done)
	return eligible
}

func (m *CheckpointManager) computeTargetEligible(ctx context.Context, targetPath string) (eligible bool, cacheable bool) {
	if ctx != nil && ctx.Err() != nil {
		return false, false
	}
	isGit, topLevel, _, _, err := m.inspectGitLayout(ctx, targetPath)
	if err != nil {
		// 上下文取消或超时绝不跌落到全盘 WalkDir，也不污染缓存。
		return false, false
	}
	if isGit && sameCleanPath(topLevel, targetPath) && !m.isBroadSystemDirectory(topLevel) {
		return true, true
	}
	if strings.TrimSpace(m.daemonDir) == "" {
		return false, true
	}
	count, walkErr := countEligibleRegularFiles(ctx, targetPath, maxShadowBareFiles+1)
	if walkErr != nil {
		return false, false
	}
	return count <= maxShadowBareFiles, true
}

func (m *CheckpointManager) captureScope(
	ctx context.Context,
	scope contracts.WorkspaceScope,
	refForMount func(mountKey string) string,
) (*contracts.WorkspaceTurnSnapshot, error) {
	targets, err := m.resolveMountTargets(ctx, scope)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("%w: session has no active workspace directory for file checkpoints", contracts.ErrPreconditionFailed)
	}

	type itemResult struct {
		snap contracts.MountTreeSnapshot
		err  error
	}
	results := make([]itemResult, len(targets))
	sem := make(chan struct{}, maxConcurrentMountOps)
	var wg sync.WaitGroup
	for i, tgt := range targets {
		idx, target := i, tgt
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			pinRef := ""
			if refForMount != nil {
				pinRef = refForMount(target.mountKey)
			}
			snap, capErr := m.captureSingleMount(ctx, scope.SessionID, target, pinRef)
			results[idx] = itemResult{snap: snap, err: capErr}
		}()
	}
	wg.Wait()

	mounts := make([]contracts.MountTreeSnapshot, 0, len(targets))
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		mounts = append(mounts, r.snap)
	}

	return &contracts.WorkspaceTurnSnapshot{
		Version:      1,
		CapturedAtMs: time.Now().UnixMilli(),
		Mounts:       mounts,
	}, nil
}

func (m *CheckpointManager) captureSingleMount(
	ctx context.Context,
	sessionID string,
	target resolvedMountTarget,
	pinRef string,
) (contracts.MountTreeSnapshot, error) {
	if m.isBroadSystemDirectory(target.targetPath) {
		return contracts.MountTreeSnapshot{}, fmt.Errorf("%w: refusing to checkpoint broad directory %q", contracts.ErrPreconditionFailed, target.targetPath)
	}

	isGit, topLevel, gitDir, gitCommonDir, inspectErr := m.inspectGitLayout(ctx, target.targetPath)
	if inspectErr != nil {
		return contracts.MountTreeSnapshot{}, inspectErr
	}
	useGitCommon := isGit && sameCleanPath(topLevel, target.targetPath) && !m.isBroadSystemDirectory(topLevel)

	snap := contracts.MountTreeSnapshot{
		MountKey:   target.mountKey,
		MountAlias: target.mountAlias,
		TargetPath: target.targetPath,
		IsWorktree: target.isWorktree,
		PinnedRef:  pinRef,
	}

	if useGitCommon {
		snap.Kind = contracts.MountCheckpointGitCommon
		snap.GitDir = gitDir
		snap.GitCommonDir = gitCommonDir
		if !snap.IsWorktree && !sameCleanPath(gitDir, gitCommonDir) {
			snap.IsWorktree = true
		}

		if head, _, err := m.runScopedGit(ctx, gitDir, target.targetPath, "", nil, "rev-parse", "--verify", "-q", "HEAD"); err == nil {
			snap.HeadCommit = strings.TrimSpace(head)
		}
		if sym, _, err := m.runScopedGit(ctx, gitDir, target.targetPath, "", nil, "symbolic-ref", "-q", "HEAD"); err == nil {
			snap.SymbolicBranch = strings.TrimSpace(sym)
		}

		tmpIdx, cleanup, err := m.prepareTempIndexPath()
		if err != nil {
			return contracts.MountTreeSnapshot{}, err
		}
		defer cleanup()

		realIdx := filepath.Join(gitDir, "index")
		if err := copyFileIfPresent0600(realIdx, tmpIdx); err != nil {
			return contracts.MountTreeSnapshot{}, err
		}
		if _, statErr := os.Stat(tmpIdx); os.IsNotExist(statErr) && snap.HeadCommit != "" {
			_, _, _ = m.runScopedGit(ctx, gitDir, target.targetPath, tmpIdx, nil, "read-tree", snap.HeadCommit)
		}

		idxTreeOut, stderr, err := m.runScopedGit(ctx, gitDir, target.targetPath, tmpIdx, nil, "write-tree")
		if err != nil {
			return contracts.MountTreeSnapshot{}, fmt.Errorf("git write-tree (index): %w (%s)", err, strings.TrimSpace(stderr))
		}
		snap.IndexTreeSHA = strings.TrimSpace(idxTreeOut)

		wtTree, skipped, err := m.buildWorktreeTreeInTempIndex(ctx, gitDir, target.targetPath, tmpIdx, true)
		if err != nil {
			return contracts.MountTreeSnapshot{}, err
		}
		snap.WorktreeTreeSHA = wtTree
		snap.SkippedLargeFiles = skipped
	} else {
		fileCount, countErr := countEligibleRegularFiles(ctx, target.targetPath, maxShadowBareFiles+1)
		if countErr != nil {
			return contracts.MountTreeSnapshot{}, countErr
		}
		if fileCount > maxShadowBareFiles {
			return contracts.MountTreeSnapshot{}, fmt.Errorf("%w: non-git workspace exceeds %d file limit", contracts.ErrPreconditionFailed, maxShadowBareFiles)
		}
		bareDir, err := m.ensureShadowBareRepo(ctx, sessionID, target.mountKey)
		if err != nil {
			return contracts.MountTreeSnapshot{}, err
		}
		snap.Kind = contracts.MountCheckpointShadowBare
		snap.GitCommonDir = bareDir
		snap.IsWorktree = false
		if pinRef != "" {
			// 影子裸库本身已按 (sessionID, mountKey) 隔离，压缩引用名防 Windows 260 字符 MAX_PATH 触发 Filename too long。
			snap.PinnedRef = compactShadowBarePinRef(pinRef)
		}

		tmpIdx, cleanup, err := m.prepareTempIndexPath()
		if err != nil {
			return contracts.MountTreeSnapshot{}, err
		}
		defer cleanup()

		wtTree, skipped, err := m.buildWorktreeTreeInTempIndex(ctx, bareDir, target.targetPath, tmpIdx, false)
		if err != nil {
			return contracts.MountTreeSnapshot{}, err
		}
		snap.WorktreeTreeSHA = wtTree
		snap.SkippedLargeFiles = skipped
	}

	if pinRef != "" {
		gitStoreDir := snap.GitCommonDir
		if snap.Kind == contracts.MountCheckpointGitCommon && snap.GitDir != "" {
			gitStoreDir = snap.GitDir
		}
		if err := m.pinSnapshotTrees(ctx, gitStoreDir, snap); err != nil {
			return contracts.MountTreeSnapshot{}, err
		}
	}
	return snap, nil
}

func (m *CheckpointManager) captureLiveWorktreeTree(
	ctx context.Context,
	base contracts.MountTreeSnapshot,
) (string, []string, error) {
	if _, ok := normalizeRealDirectory(base.TargetPath); !ok {
		return "", nil, fmt.Errorf("%w: target path %q unavailable", contracts.ErrNotFound, base.TargetPath)
	}
	tmpIdx, cleanup, err := m.prepareTempIndexPath()
	if err != nil {
		return "", nil, err
	}
	defer cleanup()

	gitDir := base.GitCommonDir
	isTrackedRepo := base.Kind == contracts.MountCheckpointGitCommon
	if isTrackedRepo {
		if strings.TrimSpace(base.GitDir) != "" {
			gitDir = base.GitDir
		}
		if err := copyFileIfPresent0600(filepath.Join(gitDir, "index"), tmpIdx); err != nil {
			return "", nil, err
		}
	}
	return m.buildWorktreeTreeInTempIndex(ctx, gitDir, base.TargetPath, tmpIdx, isTrackedRepo)
}

func (m *CheckpointManager) buildWorktreeTreeInTempIndex(
	ctx context.Context,
	gitDir string,
	workTree string,
	tmpIdx string,
	hasTrackedBaseline bool,
) (string, []string, error) {
	if hasTrackedBaseline {
		if _, stderr, err := m.runScopedGit(ctx, gitDir, workTree, tmpIdx, nil, "add", "-u", "--", "."); err != nil {
			return "", nil, fmt.Errorf("git add -u in temp index: %w (%s)", err, strings.TrimSpace(stderr))
		}
	}

	othersOut, stderr, err := m.runScopedGit(ctx, gitDir, workTree, tmpIdx, nil, "--no-optional-locks", "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil {
		return "", nil, fmt.Errorf("git ls-files --others: %w (%s)", err, strings.TrimSpace(stderr))
	}

	fsRoot, err := os.OpenRoot(workTree)
	if err != nil {
		return "", nil, fmt.Errorf("open workspace root %q: %w", workTree, err)
	}
	defer func() { _ = fsRoot.Close() }()

	var (
		toAdd        []string
		skippedLarge []string
	)
	for _, rawRel := range strings.Split(othersOut, "\x00") {
		rel := strings.TrimPrefix(strings.TrimSuffix(rawRel, "/"), "./")
		if rel == "" || rel == "." || hasGitMetadataSegment(rel) {
			continue
		}
		if err := validateNoSymlinkParents(fsRoot, rel); err != nil {
			continue
		}
		info, err := fsRoot.Lstat(rel)
		if err != nil {
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		if info.Size() > maxCheckpointUntrackedFileBytes {
			skippedLarge = append(skippedLarge, rel)
			continue
		}
		toAdd = append(toAdd, rel)
	}

	if len(toAdd) > 0 {
		var stdin bytes.Buffer
		for _, rel := range toAdd {
			stdin.WriteString(rel)
			stdin.WriteByte(0)
		}
		if _, stderr, err := m.runScopedGit(ctx, gitDir, workTree, tmpIdx, &stdin, "update-index", "--add", "-z", "--stdin"); err != nil {
			return "", nil, fmt.Errorf("git update-index --add: %w (%s)", err, strings.TrimSpace(stderr))
		}
	}

	treeOut, stderr, err := m.runScopedGit(ctx, gitDir, workTree, tmpIdx, nil, "write-tree")
	if err != nil {
		return "", nil, fmt.Errorf("git write-tree (worktree): %w (%s)", err, strings.TrimSpace(stderr))
	}
	sort.Strings(skippedLarge)
	return strings.TrimSpace(treeOut), skippedLarge, nil
}

func (m *CheckpointManager) pinSnapshotTrees(ctx context.Context, gitDir string, snap contracts.MountTreeSnapshot) error {
	args := []string{"commit-tree", snap.WorktreeTreeSHA}
	if snap.HeadCommit != "" {
		args = append(args, "-p", snap.HeadCommit)
	}
	if snap.IndexTreeSHA != "" && snap.IndexTreeSHA != snap.WorktreeTreeSHA {
		idxMsg := bytes.NewBufferString("verdor index snapshot\n")
		idxCommitOut, stderr, err := m.runScopedGit(ctx, gitDir, "", "", idxMsg, "commit-tree", snap.IndexTreeSHA)
		if err != nil {
			return fmt.Errorf("git commit-tree (index): %w (%s)", err, strings.TrimSpace(stderr))
		}
		if idxCommit := strings.TrimSpace(idxCommitOut); idxCommit != "" {
			args = append(args, "-p", idxCommit)
		}
	}
	msg := bytes.NewBufferString("verdor workspace checkpoint\n")
	commitOut, stderr, err := m.runScopedGit(ctx, gitDir, "", "", msg, args...)
	if err != nil {
		return fmt.Errorf("git commit-tree (worktree): %w (%s)", err, strings.TrimSpace(stderr))
	}
	commitSHA := strings.TrimSpace(commitOut)
	if _, stderr, err := m.runScopedGit(ctx, gitDir, "", "", nil, "update-ref", snap.PinnedRef, commitSHA); err != nil {
		return fmt.Errorf("git update-ref %s: %w (%s)", snap.PinnedRef, err, strings.TrimSpace(stderr))
	}
	return nil
}

func (m *CheckpointManager) restoreSingleMount(ctx context.Context, snap contracts.MountTreeSnapshot) (uint32, error) {
	cleanTarget, ok := normalizeRealDirectory(snap.TargetPath)
	if !ok {
		return 0, fmt.Errorf("%w: checkpoint target directory %q no longer exists", contracts.ErrPreconditionFailed, snap.TargetPath)
	}
	gitDir := strings.TrimSpace(snap.GitCommonDir)
	if snap.Kind == contracts.MountCheckpointGitCommon && strings.TrimSpace(snap.GitDir) != "" {
		gitDir = strings.TrimSpace(snap.GitDir)
	}
	if gitDir == "" || strings.TrimSpace(snap.WorktreeTreeSHA) == "" {
		return 0, fmt.Errorf("%w: checkpoint tree metadata is incomplete", contracts.ErrPreconditionFailed)
	}

	// 先采样当前实时树与目标快照树的差异文件数，作为准确返回值。
	var changedCount uint32
	if curTree, _, err := m.captureLiveWorktreeTree(ctx, snap); err == nil && curTree != "" && curTree != snap.WorktreeTreeSHA {
		if files, _, _, dErr := m.diffTreesSummary(ctx, gitDir, cleanTarget, curTree, snap.WorktreeTreeSHA, snap.MountKey, snap.MountAlias); dErr == nil {
			changedCount = uint32(len(files))
		}
	}

	// 1. 隔离独占 Worktree 条件软复位分支 HEAD（绝不触碰非隔离用户主仓 HEAD）。
	if snap.Kind == contracts.MountCheckpointGitCommon && snap.IsWorktree && snap.HeadCommit != "" {
		curHeadOut, _, hErr := m.runScopedGit(ctx, gitDir, cleanTarget, "", nil, "rev-parse", "--verify", "-q", "HEAD")
		curSymOut, _, _ := m.runScopedGit(ctx, gitDir, cleanTarget, "", nil, "symbolic-ref", "-q", "HEAD")
		curHead := strings.TrimSpace(curHeadOut)
		curSym := strings.TrimSpace(curSymOut)
		if hErr == nil && curHead != "" && curHead != snap.HeadCommit {
			sameBranch := snap.SymbolicBranch == "" || curSym == snap.SymbolicBranch
			if sameBranch {
				if _, _, ancErr := m.runScopedGit(ctx, gitDir, cleanTarget, "", nil, "merge-base", "--is-ancestor", snap.HeadCommit, curHead); ancErr == nil {
					if curSym != "" {
						_, _, _ = m.runScopedGit(ctx, gitDir, cleanTarget, "", nil, "update-ref", curSym, snap.HeadCommit)
					} else {
						_, _, _ = m.runScopedGit(ctx, gitDir, cleanTarget, "", nil, "update-ref", "--no-deref", "HEAD", snap.HeadCommit)
					}
				}
			}
		}
	}

	// 2. 读取目标快照树文件集 F_snap。
	lsTreeOut, stderr, err := m.runScopedGit(ctx, gitDir, cleanTarget, "", nil, "ls-tree", "-r", "-z", "--name-only", snap.WorktreeTreeSHA)
	if err != nil {
		return 0, fmt.Errorf("git ls-tree %s: %w (%s)", snap.WorktreeTreeSHA, err, strings.TrimSpace(stderr))
	}
	snapFiles := make(map[string]struct{})
	for _, p := range strings.Split(lsTreeOut, "\x00") {
		if p != "" {
			snapFiles[p] = struct{}{}
		}
	}

	// 3. 枚举当前磁盘非忽略文件集 F_now，并在 os.OpenRoot 内安全删除 (F_now \ F_snap) 新建文件（保护 .gitignore 与大文件）。
	nowFiles, err := m.listCurrentNonIgnoredFiles(ctx, snap, gitDir, cleanTarget)
	if err != nil {
		return 0, err
	}
	protectedLarge := make(map[string]struct{}, len(snap.SkippedLargeFiles))
	for _, p := range snap.SkippedLargeFiles {
		protectedLarge[p] = struct{}{}
	}

	fsRoot, err := os.OpenRoot(cleanTarget)
	if err != nil {
		return 0, fmt.Errorf("open workspace root %q: %w", cleanTarget, err)
	}
	defer func() { _ = fsRoot.Close() }()

	for rel := range nowFiles {
		if _, inSnap := snapFiles[rel]; inSnap {
			continue
		}
		if _, isProtected := protectedLarge[rel]; isProtected {
			continue
		}
		if hasGitMetadataSegment(rel) {
			continue
		}
		if err := validateNoSymlinkParents(fsRoot, rel); err != nil {
			continue
		}
		info, lErr := fsRoot.Lstat(rel)
		if lErr != nil || info.IsDir() {
			continue
		}
		if info.Mode().IsRegular() && info.Size() > maxCheckpointUntrackedFileBytes {
			continue
		}
		if rmErr := fsRoot.Remove(rel); rmErr == nil {
			pruneEmptyParentDirs(fsRoot, rel)
			if changedCount == 0 {
				changedCount++
			}
		}
	}

	// 4. 写出前校验快照全部目标路径父链不存在外部软链穿越，随后在临时索引下物化目标树与可执行权限位。
	for rel := range snapFiles {
		if err := validateNoSymlinkParents(fsRoot, rel); err != nil {
			return 0, fmt.Errorf("%w: refusing to restore through symlinked path %q: %v", contracts.ErrPreconditionFailed, rel, err)
		}
	}

	tmpIdx, cleanup, err := m.prepareTempIndexPath()
	if err != nil {
		return 0, err
	}
	defer cleanup()

	if _, stderr, err := m.runScopedGit(ctx, gitDir, cleanTarget, tmpIdx, nil, "read-tree", snap.WorktreeTreeSHA); err != nil {
		return 0, fmt.Errorf("git read-tree worktree snapshot: %w (%s)", err, strings.TrimSpace(stderr))
	}
	if len(snapFiles) > 0 {
		if _, stderr, err := m.runScopedGit(ctx, gitDir, cleanTarget, tmpIdx, nil, "checkout-index", "-f", "-a"); err != nil {
			return 0, fmt.Errorf("git checkout-index worktree snapshot: %w (%s)", err, strings.TrimSpace(stderr))
		}
	}

	// 5. 还原真实 Git 暂存区 index。
	if snap.Kind == contracts.MountCheckpointGitCommon && snap.IndexTreeSHA != "" {
		if _, stderr, err := m.runScopedGit(ctx, gitDir, cleanTarget, "", nil, "read-tree", snap.IndexTreeSHA); err != nil {
			return 0, fmt.Errorf("git read-tree staged index snapshot: %w (%s)", err, strings.TrimSpace(stderr))
		}
	}

	return changedCount, nil
}

func (m *CheckpointManager) listCurrentNonIgnoredFiles(
	ctx context.Context,
	snap contracts.MountTreeSnapshot,
	gitDir string,
	workTree string,
) (map[string]struct{}, error) {
	outSet := make(map[string]struct{})
	if snap.Kind == contracts.MountCheckpointGitCommon {
		trackedOut, _, err := m.runScopedGit(ctx, gitDir, workTree, "", nil, "--no-optional-locks", "ls-files", "-z")
		if err == nil {
			for _, p := range strings.Split(trackedOut, "\x00") {
				if p != "" {
					outSet[p] = struct{}{}
				}
			}
		}
		untrackedOut, _, err := m.runScopedGit(ctx, gitDir, workTree, "", nil, "--no-optional-locks", "ls-files", "--others", "--exclude-standard", "-z")
		if err == nil {
			for _, p := range strings.Split(untrackedOut, "\x00") {
				if p = strings.TrimSuffix(p, "/"); p != "" {
					outSet[p] = struct{}{}
				}
			}
		}
		return outSet, nil
	}

	tmpIdx, cleanup, err := m.prepareTempIndexPath()
	if err != nil {
		return nil, err
	}
	defer cleanup()

	untrackedOut, _, err := m.runScopedGit(ctx, gitDir, workTree, tmpIdx, nil, "--no-optional-locks", "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil {
		return nil, err
	}
	for _, p := range strings.Split(untrackedOut, "\x00") {
		if p = strings.TrimSuffix(p, "/"); p != "" {
			outSet[p] = struct{}{}
		}
	}
	return outSet, nil
}

func (m *CheckpointManager) diffTreesSummary(
	ctx context.Context,
	gitDir string,
	workTree string,
	fromTree string,
	toTree string,
	mountKey string,
	mountAlias string,
) ([]*corev1.CheckpointFileChange, uint32, uint32, error) {
	files, _, add, del, err := m.diffTreesSummaryWithRaw(ctx, gitDir, workTree, fromTree, toTree, mountKey, mountAlias)
	return files, add, del, err
}

func (m *CheckpointManager) diffTreesSummaryWithRaw(
	ctx context.Context,
	gitDir string,
	workTree string,
	fromTree string,
	toTree string,
	mountKey string,
	mountAlias string,
) ([]*corev1.CheckpointFileChange, []contracts.TurnMountFileChange, uint32, uint32, error) {
	rawOut, _, err := m.runScopedGit(ctx, gitDir, workTree, "", nil, "--no-optional-locks", "diff-tree", "--raw", "-r", "-M", "-z", "--no-abbrev", fromTree, toTree)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	numstatOut, _, _ := m.runScopedGit(ctx, gitDir, workTree, "", nil, "--no-optional-locks", "diff-tree", "-r", "-M", "--numstat", "-z", fromTree, toTree)
	statsByPath := parseGitNumstatZ(numstatOut, "")

	cleanRepoRoot := workTree
	if resolved, ok := normalizeRealDirectory(workTree); ok {
		cleanRepoRoot = resolved
	}

	var (
		changes     []*corev1.CheckpointFileChange
		turnChanges []contracts.TurnMountFileChange
		totalAdd    uint32
		totalDel    uint32
	)
	tokens := strings.Split(rawOut, "\x00")
	for i := 0; i < len(tokens); i++ {
		meta := strings.TrimSpace(tokens[i])
		if meta == "" {
			continue
		}
		meta = strings.TrimPrefix(meta, ":")
		fields := strings.Fields(meta)
		if len(fields) < 5 {
			continue
		}
		oldMode, newMode := fields[0], fields[1]
		preSHA := normalizeDiffTreeBlobSHA(fields[2])
		postSHA := normalizeDiffTreeBlobSHA(fields[3])
		st := fields[4]
		if st == "" {
			continue
		}
		code := st[:1]
		switch code {
		case "R", "C":
			if i+2 >= len(tokens) {
				break
			}
			oldPath := tokens[i+1]
			newPath := tokens[i+2]
			i += 2
			stEntry := statsByPath[newPath]
			totalAdd += stEntry.additions
			totalDel += stEntry.deletions
			changes = append(changes, &corev1.CheckpointFileChange{
				MountKey:   mountKey,
				MountAlias: mountAlias,
				Path:       newPath,
				OldPath:    oldPath,
				Status:     "R",
				Additions:  stEntry.additions,
				Deletions:  stEntry.deletions,
				IsBinary:   stEntry.isBinary,
			})
			turnChanges = append(turnChanges, contracts.TurnMountFileChange{
				MountKey:    mountKey,
				RepoRoot:    cleanRepoRoot,
				Status:      code,
				RelPath:     newPath,
				OldPath:     oldPath,
				OldMode:     oldMode,
				NewMode:     newMode,
				PreBlobSHA:  preSHA,
				PostBlobSHA: postSHA,
			})
		default:
			if i+1 >= len(tokens) {
				break
			}
			filePath := tokens[i+1]
			i++
			stEntry := statsByPath[filePath]
			totalAdd += stEntry.additions
			totalDel += stEntry.deletions
			changes = append(changes, &corev1.CheckpointFileChange{
				MountKey:   mountKey,
				MountAlias: mountAlias,
				Path:       filePath,
				Status:     code,
				Additions:  stEntry.additions,
				Deletions:  stEntry.deletions,
				IsBinary:   stEntry.isBinary,
			})
			turnChanges = append(turnChanges, contracts.TurnMountFileChange{
				MountKey:    mountKey,
				RepoRoot:    cleanRepoRoot,
				Status:      code,
				RelPath:     filePath,
				OldMode:     oldMode,
				NewMode:     newMode,
				PreBlobSHA:  preSHA,
				PostBlobSHA: postSHA,
			})
		}
	}
	return changes, turnChanges, totalAdd, totalDel, nil
}

func normalizeDiffTreeBlobSHA(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || strings.Trim(s, "0") == "" {
		return ""
	}
	return s
}

func (m *CheckpointManager) readTreeBlobText(
	ctx context.Context,
	gitDir string,
	treeSHA string,
	relPath string,
	maxBytes int,
) (string, bool) {
	if strings.TrimSpace(treeSHA) == "" || strings.TrimSpace(relPath) == "" {
		return "", false
	}
	spec := treeSHA + ":" + relPath
	out, _, err := m.runScopedGit(ctx, gitDir, "", "", nil, "cat-file", "-p", spec)
	if err != nil {
		return "", false
	}
	if len(out) > maxBytes {
		cut := out[:maxBytes]
		cut = cut[:utility.CompleteUTF8Prefix([]byte(cut))]
		return cut, true
	}
	return out, false
}

// ==============================
// 私有 Git 环境隔离、影子裸库与路径安全辅助
// ==============================

func (m *CheckpointManager) inspectGitLayout(ctx context.Context, dir string) (isGit bool, topLevel, gitDir, gitCommonDir string, err error) {
	if ctx != nil && ctx.Err() != nil {
		return false, "", "", "", ctx.Err()
	}
	out, _, runErr := m.runScopedGit(ctx, "", dir, "", nil, "--no-optional-locks", "rev-parse", "--is-inside-work-tree", "--show-toplevel", "--git-dir", "--git-common-dir")
	if runErr != nil {
		if (ctx != nil && ctx.Err() != nil) || errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) {
			return false, "", "", "", runErr
		}
		return false, "", "", "", nil
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) < 4 || strings.TrimSpace(lines[0]) != "true" {
		return false, "", "", "", nil
	}
	resolveRel := func(p string) string {
		p = strings.TrimSpace(p)
		if p == "" {
			return ""
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(dir, p)
		}
		if realP, rErr := filepath.EvalSymlinks(p); rErr == nil {
			return filepath.Clean(realP)
		}
		return filepath.Clean(p)
	}
	return true, resolveRel(lines[1]), resolveRel(lines[2]), resolveRel(lines[3]), nil
}

func (m *CheckpointManager) runScopedGit(
	ctx context.Context,
	gitDir string,
	workTree string,
	tempIndex string,
	stdin io.Reader,
	args ...string,
) (string, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithTimeout(ctx, m.gitTimeout)
	defer cancel()

	cmdArgs := make([]string, 0, len(args)+4)
	cmdArgs = append(cmdArgs, "-c", "core.longpaths=true")
	if workTree != "" && gitDir == "" {
		cmdArgs = append(cmdArgs, "-C", workTree)
	}
	cmdArgs = append(cmdArgs, args...)
	cmd := utility.NewHiddenCommandContext(callCtx, "git", cmdArgs...)
	if workTree != "" {
		cmd.Dir = workTree
	} else if gitDir != "" {
		cmd.Dir = gitDir
	}

	baseEnv := make([]string, 0, len(os.Environ())+10)
	for _, kv := range os.Environ() {
		switch {
		case strings.HasPrefix(kv, "GIT_DIR="),
			strings.HasPrefix(kv, "GIT_WORK_TREE="),
			strings.HasPrefix(kv, "GIT_INDEX_FILE="),
			strings.HasPrefix(kv, "GIT_OBJECT_DIRECTORY="),
			strings.HasPrefix(kv, "GIT_ALTERNATE_OBJECT_DIRECTORIES="):
			continue
		default:
			baseEnv = append(baseEnv, kv)
		}
	}
	baseEnv = append(baseEnv,
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"GIT_AUTHOR_NAME=Verdor",
		"GIT_AUTHOR_EMAIL=checkpoint@verdor.local",
		"GIT_COMMITTER_NAME=Verdor",
		"GIT_COMMITTER_EMAIL=checkpoint@verdor.local",
	)
	if gitDir != "" {
		baseEnv = append(baseEnv, "GIT_DIR="+gitDir)
	}
	if workTree != "" && gitDir != "" {
		baseEnv = append(baseEnv, "GIT_WORK_TREE="+workTree)
	}
	if tempIndex != "" {
		baseEnv = append(baseEnv, "GIT_INDEX_FILE="+tempIndex)
	}
	cmd.Env = baseEnv
	cmd.Stdin = stdin

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if callCtx.Err() != nil {
		err = callCtx.Err()
	}
	return stdout.String(), stderr.String(), err
}

func (m *CheckpointManager) ensureShadowBareRepo(ctx context.Context, sessionID, mountKey string) (string, error) {
	rootDir := m.sessionShadowRootDir(sanitizeRefSegment(sessionID))
	if rootDir == "" {
		return "", fmt.Errorf("%w: daemon state directory is required for non-git workspace checkpoints", contracts.ErrPreconditionFailed)
	}
	if err := ensurePrivateDir0700(filepath.Dir(rootDir)); err != nil {
		return "", err
	}
	if err := ensurePrivateDir0700(rootDir); err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(mountKey))
	legacyBareDir := filepath.Join(rootDir, sanitizeRefSegment(mountKey)+"-"+hex.EncodeToString(sum[:4])+".git")
	bareDir := filepath.Join(rootDir, "m-"+hex.EncodeToString(sum[:8])+".git")
	// 若旧版本已建有长路径影子裸库，继续复用保持存量检查点可读；新建统一使用短目录名规避 Windows MAX_PATH 限制。
	if _, err := os.Stat(filepath.Join(legacyBareDir, "HEAD")); err == nil {
		bareDir = legacyBareDir
	}
	if _, err := os.Stat(filepath.Join(bareDir, "HEAD")); err != nil {
		if err := ensurePrivateDir0700(bareDir); err != nil {
			return "", err
		}
		if _, stderr, initErr := m.runScopedGit(ctx, "", "", "", nil, "init", "--bare", "-q", bareDir); initErr != nil {
			return "", fmt.Errorf("git init --bare shadow repo: %w (%s)", initErr, strings.TrimSpace(stderr))
		}
	}
	infoDir := filepath.Join(bareDir, "info")
	if err := ensurePrivateDir0700(infoDir); err != nil {
		return "", err
	}
	excludeContent := strings.Join(defaultShadowExcludeLines, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(infoDir, "exclude"), []byte(excludeContent), 0o600); err != nil {
		return "", fmt.Errorf("write shadow repo info/exclude: %w", err)
	}
	return bareDir, nil
}

func (m *CheckpointManager) sessionShadowRootDir(sanitizedSessionID string) string {
	if strings.TrimSpace(m.daemonDir) == "" || sanitizedSessionID == "" {
		return ""
	}
	return filepath.Join(m.daemonDir, "checkpoints", sanitizedSessionID)
}

func compactShadowBarePinRef(fullRef string) string {
	sum := sha256.Sum256([]byte(fullRef))
	return fmt.Sprintf("%s/s/%s", checkpointRefPrefix, hex.EncodeToString(sum[:8]))
}

func (m *CheckpointManager) isShadowBareDir(dir string) bool {
	if strings.TrimSpace(m.daemonDir) == "" || strings.TrimSpace(dir) == "" {
		return false
	}
	base := filepath.Clean(filepath.Join(m.daemonDir, "checkpoints")) + string(filepath.Separator)
	clean := filepath.Clean(dir)
	return strings.HasPrefix(clean, base)
}

func (m *CheckpointManager) prepareTempIndexPath() (string, func(), error) {
	tmpBase := os.TempDir()
	if strings.TrimSpace(m.daemonDir) != "" {
		candidate := filepath.Join(m.daemonDir, "tmp")
		if err := ensurePrivateDir0700(candidate); err == nil {
			tmpBase = candidate
		}
	}
	f, err := os.CreateTemp(tmpBase, "ckpt-idx-*.tmp")
	if err != nil {
		return "", nil, fmt.Errorf("allocate temporary git index: %w", err)
	}
	tmpPath := f.Name()
	_ = f.Close()
	_ = os.Remove(tmpPath)
	return tmpPath, func() { _ = os.Remove(tmpPath) }, nil
}

func (m *CheckpointManager) sweepStaleTempIndexes() {
	if strings.TrimSpace(m.daemonDir) == "" {
		return
	}
	tmpDir := filepath.Join(m.daemonDir, "tmp")
	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "ckpt-idx-") && strings.HasSuffix(entry.Name(), ".tmp") {
			_ = os.Remove(filepath.Join(tmpDir, entry.Name()))
		}
	}
}

func (m *CheckpointManager) isBroadSystemDirectory(targetPath string) bool {
	clean, ok := normalizeRealDirectory(targetPath)
	if !ok {
		return true
	}
	if clean == "/" || clean == `\` {
		return true
	}
	if runtime.GOOS == "windows" && len(clean) <= 3 && strings.HasSuffix(clean, `:\`) {
		return true
	}

	blocked := []string{
		"/Users",
		"/home",
		"/tmp",
		"/private/tmp",
		"/var",
		"/private/var",
		"/etc",
		"/private/etc",
		"/System",
		"/Applications",
	}
	if h := strings.TrimSpace(m.homeDir); h != "" {
		blocked = append(blocked,
			h,
			filepath.Join(h, "Desktop"),
			filepath.Join(h, "Downloads"),
			filepath.Join(h, "Documents"),
		)
	}
	for _, b := range blocked {
		if bClean, ok := normalizeRealDirectory(b); ok && sameCleanPath(clean, bClean) {
			return true
		}
	}
	return false
}

func normalizeRealDirectory(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	info, err := os.Stat(trimmed)
	if err != nil || !info.IsDir() {
		return "", false
	}
	resolved, err := filepath.EvalSymlinks(trimmed)
	if err != nil {
		return filepath.Clean(trimmed), true
	}
	return filepath.Clean(resolved), true
}

func sameCleanPath(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}

func ensurePrivateDir0700(dir string) error {
	if info, err := os.Lstat(dir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: refusing symlinked private directory %q", contracts.ErrPreconditionFailed, dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: %q is not a directory", contracts.ErrPreconditionFailed, dir)
		}
		return nil
	}
	return os.MkdirAll(dir, 0o700)
}

func copyFileIfPresent0600(src, dst string) error {
	info, err := os.Lstat(src)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("%w: git index %q is not a regular file", contracts.ErrPreconditionFailed, src)
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	copyErr, closeErr := utility.CopyAndClose(out, in)
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	// Git 使用索引时间判断同一时间粒度内的等长写入是否需要重新比对内容。
	// 临时副本若比原索引更新，跨秒采集时会把刚写入的文件误判成未修改。
	return os.Chtimes(dst, info.ModTime(), info.ModTime())
}

func hasGitMetadataSegment(rel string) bool {
	for _, seg := range strings.Split(filepath.ToSlash(rel), "/") {
		if strings.EqualFold(seg, ".git") {
			return true
		}
	}
	return false
}

func validateNoSymlinkParents(root *os.Root, rel string) error {
	parts := strings.Split(filepath.ToSlash(rel), "/")
	var cur string
	for i := 0; i < len(parts)-1; i++ {
		if parts[i] == "" || parts[i] == "." {
			continue
		}
		cur = path.Join(cur, parts[i])
		info, err := root.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("path crosses symlink %q", cur)
		}
	}
	return nil
}

func pruneEmptyParentDirs(root *os.Root, rel string) {
	dir := path.Dir(filepath.ToSlash(rel))
	for dir != "." && dir != "/" && dir != "" {
		if err := root.Remove(dir); err != nil {
			break
		}
		dir = path.Dir(dir)
	}
}

func countEligibleRegularFiles(ctx context.Context, rootDir string, stopAt int) (int, error) {
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	excludedDirs := map[string]struct{}{
		".git":         {},
		"node_modules": {},
		"target":       {},
		"dist":         {},
		"build":        {},
		".next":        {},
		".nuxt":        {},
		".turbo":       {},
		".cache":       {},
		".venv":        {},
		"venv":         {},
		"__pycache__":  {},
	}
	count := 0
	walkErr := filepath.WalkDir(rootDir, func(p string, d fs.DirEntry, err error) error {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if p != rootDir {
				if _, skip := excludedDirs[d.Name()]; skip {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if d.Type().IsRegular() {
			count++
			if count >= stopAt {
				return fs.SkipAll
			}
		}
		return nil
	})
	if walkErr != nil && !errors.Is(walkErr, fs.SkipAll) {
		return count, walkErr
	}
	return count, nil
}

func sanitizeRefSegment(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

func cloneWorkspaceSnapshot(in *contracts.WorkspaceTurnSnapshot) *contracts.WorkspaceTurnSnapshot {
	if in == nil {
		return nil
	}
	out := &contracts.WorkspaceTurnSnapshot{
		Version:      in.Version,
		CapturedAtMs: in.CapturedAtMs,
		SettledAtMs:  in.SettledAtMs,
		Mounts:       make([]contracts.MountTreeSnapshot, len(in.Mounts)),
	}
	for i, ms := range in.Mounts {
		copied := ms
		if len(ms.SkippedLargeFiles) > 0 {
			copied.SkippedLargeFiles = append([]string(nil), ms.SkippedLargeFiles...)
		}
		out.Mounts[i] = copied
	}
	return out
}
