package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

// ==============================
// 导出实体挂载句柄释放屏障（design/0105 §2.1）
// ==============================

// ReleaseProjectMountHandles 在卸载、归档清理或一键转正实体 temp_clone 目录前，
// 于 ProjectManager.topoMu 锁外依次执行五步完整句柄释放屏障（design/0105 §2.1）：
//  1. 强制释放 workspace 目录监听与底层 os.OpenRoot（ForceUnwatchRoot）；
//  2. 强制释放 SessionEditDiffTracker 独立 Git 元数据监听（UnwatchRepo）；
//  3. 终止工作目录命中 targetPath 的会话级后台任务与 QuickShell 进程；
//  4. 通知绑定该 projectID 的活跃 SessionActor 优雅关闭当前底层 HarnessSession（保留会话本身，下轮懒唤醒）；
//  5. 若底层引擎提供者实现 [contracts.TempCloneBucketCloser]，精确等待并关闭该项目的独立 temp_clone 隔离桶进程（绝不触碰公共共享桶）。
func (p *DaemonCorePool) ReleaseProjectMountHandles(ctx context.Context, projectID, mountID, targetPath string) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	targetPath = strings.TrimSpace(targetPath)

	var errs []error

	// 1. 释放 workspace 层的 fsnotify 与 os.OpenRoot 句柄。
	if targetPath != "" && p.workspace != nil {
		if wsOps, ok := p.workspace.(contracts.TempCloneWorkspaceOps); ok && wsOps != nil {
			if err := wsOps.ForceUnwatchRoot(targetPath); err != nil && !errors.Is(err, contracts.ErrUnsupported) {
				errs = append(errs, err)
			}
		}
	}

	// 2. 释放 SessionEditDiffTracker 独立仓库监听句柄。
	if targetPath != "" && p.editDiff != nil {
		p.editDiff.UnwatchRepo(targetPath)
	}

	// 3. 停止工作目录命中 targetPath 且支持直停的会话级后台任务 / QuickShell 任务。
	sessionIDs := p.listSessionIDsForProject(ctx, projectID)
	if targetPath != "" && p.background != nil && len(sessionIDs) > 0 {
		targetKey := project.NormalizePathKey(targetPath)
		for _, sid := range sessionIDs {
			resp, lErr := p.background.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
				SessionId: sid,
				Scope:     corev1.TaskScope_TASK_SCOPE_SESSION,
			})
			if lErr != nil {
				errs = append(errs, fmt.Errorf("list background tasks for session %s: %w", sid, lErr))
				continue
			}
			if resp == nil {
				continue
			}
			for _, tk := range resp.GetTasks() {
				if tk == nil || !background.IsTaskStatusActive(tk.GetStatus()) {
					continue
				}
				if !taskWorkingDirHitsPath(tk.GetWorkingDir(), tk.GetWorkspaceRoot(), targetPath, targetKey) {
					continue
				}
				if !tk.GetCapabilities().GetCanStopDirectly() {
					continue
				}
				if _, kErr := p.background.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
					TaskId: tk.GetTaskId(),
					Action: &corev1.ControlBackgroundRequest_KillTask{
						KillTask: &corev1.KillTaskAction{},
					},
				}); kErr != nil {
					slog.Warn("release mount handles: stop background task failed",
						"project_id", projectID,
						"mount_id", mountID,
						"task_id", tk.GetTaskId(),
						"error", kErr,
					)
					errs = append(errs, fmt.Errorf("stop background task %s: %w", tk.GetTaskId(), kErr))
				}
			}
		}
	}

	// 4. 通知绑定该 projectID 的活跃 SessionActor 优雅关闭当前底层 HarnessSession（保留会话本身）。
	var actors []*SessionActor
	if projectID != "" {
		p.mu.RLock()
		actors = make([]*SessionActor, 0)
		for _, a := range p.actors {
			if a != nil && a.ProjectID() == projectID {
				actors = append(actors, a)
			}
		}
		p.mu.RUnlock()

		for _, a := range actors {
			if err := a.CloseHarnessForMountRelease(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}

	// 4.5 Step 4 后复查两点：
	//  1) 再次核查后台任务列表：只要仍存在工作目录命中 targetPath 的活跃任务，即追加清晰错误阻断卸载/转正；
	//  2) 核查项目下全部 SessionActor 是否仍持有活跃底层 Harness（如 AI 在活跃 Turn 内经 request_project_mount(detach)
	//     卸载干净临时克隆时，CloseHarnessForMountRelease 会跳过进行中回合）：仅当全部无活跃句柄时才关闭隔离桶，
	//     彻底避免强杀正在等待 MCP 工具返回的自身 ACP 进程。
	if targetPath != "" && p.background != nil && len(sessionIDs) > 0 {
		targetKey := project.NormalizePathKey(targetPath)
		for _, sid := range sessionIDs {
			resp, lErr := p.background.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
				SessionId: sid,
				Scope:     corev1.TaskScope_TASK_SCOPE_SESSION,
			})
			if lErr != nil {
				errs = append(errs, fmt.Errorf("recheck background tasks for session %s: %w", sid, lErr))
				continue
			}
			if resp == nil {
				continue
			}
			for _, tk := range resp.GetTasks() {
				if tk == nil || !background.IsTaskStatusActive(tk.GetStatus()) {
					continue
				}
				if !taskWorkingDirHitsPath(tk.GetWorkingDir(), tk.GetWorkspaceRoot(), targetPath, targetKey) {
					continue
				}
				errs = append(errs, fmt.Errorf("%w: active background task %q still holds target mount directory", contracts.ErrPreconditionFailed, tk.GetTaskId()))
			}
		}
	}

	hasLiveHarness := false
	if projectID != "" {
		for _, a := range actors {
			if a != nil && a.HasLiveHarness() {
				hasLiveHarness = true
				break
			}
		}
		if !hasLiveHarness {
			p.mu.RLock()
			for _, a := range p.actors {
				if a != nil && a.ProjectID() == projectID && a.HasLiveHarness() {
					hasLiveHarness = true
					break
				}
			}
			p.mu.RUnlock()
		}
	}

	// 5. 仅当所有 Actor 均已无活跃底层句柄时，精确关闭该项目的独立 temp_clone 隔离桶进程（绝不触碰公共共享桶）。
	if !hasLiveHarness && projectID != "" && p.harnesses != nil {
		if closer, ok := p.harnesses.(contracts.TempCloneBucketCloser); ok && closer != nil {
			if err := closer.ForceCloseIsolatedTempCloneBucket(ctx, projectID); err != nil {
				errs = append(errs, err)
			}
		}
	}

	return errors.Join(errs...)
}

// ==============================
// 导出零启发式 Worktree 动态发现桥接器（design/0105 §3.2）
// ==============================

// WorktreeDiscoveryBridge 桥接底层 [workspace.WorktreeDiscoveryWatcher] 与 [DaemonCorePool]，
// 维护所有活跃未归档虚拟项目中已挂载 Git 主项目的单层 `<git_common_dir>/worktrees` 监听表，
// 并严格执行零启发式双态派发策略（design/0105 §3.2）：
//   - 仅当主挂载显式开启 `auto_attach_new_worktrees == true` 时自动原子挂入并广播拓扑变更；
//   - 默认（`false`）绝不做时间窗活跃会话猜测，一律直接广播 [corev1.WorktreeDiscoveredNotice] 供用户一键挂入。
type WorktreeDiscoveryBridge struct {
	pool    *DaemonCorePool
	watcher *workspace.WorktreeDiscoveryWatcher

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	closed   bool
	notified map[string]struct{} // key: projectID + "\x00" + normalizedWorktreePath，防 fsnotify 与 Turn 对账重复通知
}

var _ contracts.SubsystemGoroutineCounter = (*WorktreeDiscoveryBridge)(nil)

// NewWorktreeDiscoveryBridge 构造并启动绑定 pool 的 [WorktreeDiscoveryBridge]。
func NewWorktreeDiscoveryBridge(pool *DaemonCorePool) (*WorktreeDiscoveryBridge, error) {
	if pool == nil {
		return nil, contracts.ErrInvalidArgument
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &WorktreeDiscoveryBridge{
		pool:     pool,
		ctx:      ctx,
		cancel:   cancel,
		notified: make(map[string]struct{}),
	}

	var listFn func(ctx context.Context, originRoot string) ([]contracts.LightWorktreeEntry, error)
	if wsOps, ok := pool.workspace.(contracts.TempCloneWorkspaceOps); ok && wsOps != nil {
		listFn = wsOps.ListWorktreesPorcelainLight
	}

	w, err := workspace.NewWorktreeDiscoveryWatcher(listFn, b.handleWatcherDiscovered)
	if err != nil {
		cancel()
		return nil, err
	}
	b.watcher = w
	return b, nil
}

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，估算常驻事件循环协程数。
func (b *WorktreeDiscoveryBridge) EstimatedGoroutineCount() uint32 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed || b.watcher == nil {
		return 0
	}
	return 1
}

// Sync 扫描全部活跃未归档虚拟项目中的 Git 主项目挂载（`!IsTempClone && !IsWorktree && GitCommonDir != ""`），
// 刷新底层去重 `<git_common_dir>/worktrees` 监听表。
func (b *WorktreeDiscoveryBridge) Sync(ctx context.Context) error {
	if b == nil || b.watcher == nil || b.pool == nil {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	if ctx == nil {
		ctx = b.ctx
	}
	pm := b.pool.projectManager()
	if pm == nil {
		return b.watcher.SyncWatchedRepos(nil)
	}

	projects, _, err := pm.ListProjects(ctx, false, 0, 0)
	if err != nil {
		return err
	}

	repos := make(map[string]string)
	activeProjectIDs := make(map[string]struct{}, len(projects))
	for _, details := range projects {
		if details == nil || details.Project == nil || details.Project.ArchivedUnixMs != 0 {
			continue
		}
		activeProjectIDs[details.Project.ProjectID] = struct{}{}
		for _, m := range details.Mounts {
			if !isWatchableMainGitMount(m) {
				continue
			}
			commonDir := strings.TrimSpace(m.GitCommonDir)
			originRoot := strings.TrimSpace(m.OriginRootPath)
			if commonDir == "" || originRoot == "" {
				continue
			}
			if _, exists := repos[commonDir]; !exists {
				repos[commonDir] = originRoot
			}
		}
	}

	// 清理已归档或已删除项目的通知去重键，防止长运行内存缓慢增长。
	b.mu.Lock()
	for k := range b.notified {
		if sep := strings.IndexByte(k, 0); sep > 0 {
			if _, stillActive := activeProjectIDs[k[:sep]]; !stillActive {
				delete(b.notified, k)
			}
		}
	}
	b.mu.Unlock()

	return b.watcher.SyncWatchedRepos(repos)
}

// SuppressGitCommonDir 以引用计数方式抑制指定 gitCommonDir 在 Daemon 自身创建 Worktree 期间的监听自触发，
// 供注册至 [contracts.TempCloneAndWorktreeManager.SetWorktreeInFlightSuppressor]。
func (b *WorktreeDiscoveryBridge) SuppressGitCommonDir(gitCommonDir string) (release func(createdWorktreePath string)) {
	if b == nil || b.watcher == nil {
		return func(string) {}
	}
	return b.watcher.SuppressGitCommonDir(gitCommonDir)
}

// ReconcileProjectAfterTurn 在会话回合结算或快捷终端结束后，遍历该项目可监听 Git 主挂载，
// 委托底层 [workspace.WorktreeDiscoveryWatcher.ReconcileIfDirChanged] 执行零 fork 目录快照增量对账，
// 仅在目录项确有变更时经统一发现回调按双态策略派发自动挂入或发现通知（design/0105 §3.2）。
func (b *WorktreeDiscoveryBridge) ReconcileProjectAfterTurn(ctx context.Context, projectID string) {
	if b == nil || b.watcher == nil || b.pool == nil {
		return
	}
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.mu.Unlock()

	if ctx == nil {
		ctx = b.ctx
	}
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	pm := b.pool.projectManager()
	if pm == nil {
		return
	}
	details, err := pm.GetProject(callCtx, projectID)
	if err != nil || details == nil || details.Project == nil || details.Project.ArchivedUnixMs != 0 {
		return
	}

	seenCommon := make(map[string]struct{})
	for _, m := range details.Mounts {
		if !isWatchableMainGitMount(m) {
			continue
		}
		commonKey := project.NormalizePathKey(m.GitCommonDir)
		if commonKey == "" {
			continue
		}
		if _, dup := seenCommon[commonKey]; dup {
			continue
		}
		seenCommon[commonKey] = struct{}{}
		b.watcher.ReconcileIfDirChanged(m.GitCommonDir)
	}
}

// Close 幂等关闭底层监听并等待全部异步派发协程收口退出。
func (b *WorktreeDiscoveryBridge) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.mu.Unlock()

	b.cancel()
	var err error
	if b.watcher != nil {
		err = b.watcher.Close()
	}
	b.wg.Wait()
	return err
}

// ==============================
// 私有监听事件双态派发与路径匹配辅助
// ==============================

func (b *WorktreeDiscoveryBridge) handleWatcherDiscovered(gitCommonDir string, entry contracts.LightWorktreeEntry) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.wg.Add(1)
	b.mu.Unlock()

	go func() {
		defer b.wg.Done()
		ctx, cancel := context.WithTimeout(b.ctx, 15*time.Second)
		defer cancel()
		b.processDiscoveredEntry(ctx, gitCommonDir, entry)
	}()
}

func (b *WorktreeDiscoveryBridge) processDiscoveredEntry(ctx context.Context, gitCommonDir string, entry contracts.LightWorktreeEntry) {
	if b == nil || b.pool == nil || entry.Bare || entry.Prunable || entry.Locked {
		return
	}
	wtPath := filepath.Clean(strings.TrimSpace(entry.Path))
	if wtPath == "" {
		return
	}
	wtKey := project.NormalizePathKey(wtPath)
	commonKey := project.NormalizePathKey(gitCommonDir)
	if wtKey == "" || commonKey == "" {
		return
	}

	pm := b.pool.projectManager()
	if pm == nil {
		return
	}
	projects, _, err := pm.ListProjects(ctx, false, 0, 0)
	if err != nil {
		return
	}

	for _, details := range projects {
		if ctx.Err() != nil {
			return
		}
		if details == nil || details.Project == nil || details.Project.ArchivedUnixMs != 0 {
			continue
		}
		// 防自环：若工作树误建在投影目录内部，绝不创建自环软链。
		if projDir := strings.TrimSpace(details.Project.ProjectionDir); projDir != "" {
			if pathKeyEqualsOrInside(wtKey, project.NormalizePathKey(projDir)) {
				continue
			}
		}

		var (
			matchedMain    *contracts.ProjectMountRecord
			alreadyMounted bool
		)
		for _, m := range details.Mounts {
			if m == nil || m.Status == contracts.MountStatusDetached {
				continue
			}
			if samePathByKeyOrStat(m.ActiveTargetPath, wtPath, wtKey) {
				alreadyMounted = true
				break
			}
			if matchedMain == nil && isWatchableMainGitMount(m) && samePathByKeyOrStat(m.GitCommonDir, gitCommonDir, commonKey) {
				matchedMain = m
			}
		}
		if alreadyMounted || matchedMain == nil {
			continue
		}
		// 排除主仓根目录本身。
		if samePathByKeyOrStat(matchedMain.OriginRootPath, wtPath, wtKey) {
			continue
		}

		repoDisplayName := resolveMountRepoDisplayName(ctx, b.pool.store, matchedMain)
		cand := contracts.DiscoveredWorktree{
			RepoID:          matchedMain.RepoID,
			ParentMountID:   matchedMain.MountID,
			RepoDisplayName: repoDisplayName,
			WorktreePath:    wtPath,
			Branch:          strings.TrimPrefix(strings.TrimSpace(entry.Branch), "refs/heads/"),
			HeadCommit:      strings.TrimSpace(entry.HeadCommit),
			AlreadyMounted:  false,
		}
		dedupKey := details.Project.ProjectID + "\x00" + wtKey
		b.dispatchDiscoveredCandidate(ctx, details, matchedMain, cand, dedupKey)
	}
}

func (b *WorktreeDiscoveryBridge) dispatchDiscoveredCandidate(
	ctx context.Context,
	details *contracts.ProjectDetails,
	parentMount *contracts.ProjectMountRecord,
	cand contracts.DiscoveredWorktree,
	dedupKey string,
) {
	if details == nil || details.Project == nil || parentMount == nil {
		return
	}
	projectID := details.Project.ProjectID
	sessionIDs := b.pool.listUnarchivedSessionIDsForProject(ctx, projectID)

	// 零启发式双态策略：仅显式开启 AutoAttachNewWorktrees 时自动挂入；默认一律只广播发现通知。
	if parentMount.AutoAttachNewWorktrees {
		tcm, ok := b.pool.projectManager().(contracts.TempCloneAndWorktreeManager)
		if !ok {
			return
		}
		updatedDetails, newMount, err := tcm.AutoAttachDiscoveredWorktree(ctx, projectID, parentMount.MountID, cand.WorktreePath, cand.Branch)
		if err != nil {
			slog.Warn("auto-attach discovered worktree failed",
				"project_id", projectID,
				"parent_mount_id", parentMount.MountID,
				"worktree_path", cand.WorktreePath,
				"error", err,
			)
			return
		}
		b.markNotified(dedupKey)
		layoutMode := ""
		if updatedDetails != nil && updatedDetails.Project != nil {
			layoutMode = updatedDetails.Project.LayoutMode
		}
		mountID, mountAlias, activeTargetPath, activeWorktreeBranch := extractMountNotifyFields(newMount)
		mountKind := contracts.MountKindRepoLink
		remoteURL := ""
		isWorktree := true
		if newMount != nil {
			mountKind = newMount.NormalizedMountKind()
			remoteURL = newMount.RemoteURL
			isWorktree = newMount.IsWorktree
		}
		if b.pool.noticeBus != nil {
			b.pool.noticeBus.PublishProjectTopologyChangedWithMeta(
				projectID,
				contracts.MountRevisionActionAutoAttachWorktree,
				mountID,
				mountAlias,
				activeTargetPath,
				activeWorktreeBranch,
				layoutMode,
				isWorktree,
				mountKind,
				remoteURL,
			)
		}
		b.pool.NotifyProjectTopologyChanged(
			projectID,
			formatTopologyUpdateMessage(
				contracts.MountRevisionActionAutoAttachWorktree,
				mountAlias,
				mountID,
				activeTargetPath,
				activeWorktreeBranch,
				layoutMode,
			),
		)
		cand.AlreadyMounted = true
		if b.pool.noticeBus != nil {
			b.pool.noticeBus.PublishWorktreeDiscovered(&corev1.WorktreeDiscoveredNotice{
				ProjectId:    projectID,
				SessionIds:   sessionIDs,
				Item:         cand.ToProto(),
				AutoAttached: true,
			})
		}
		return
	}

	if !b.markNotifiedIfAbsent(dedupKey) {
		return
	}
	if b.pool.noticeBus != nil {
		b.pool.noticeBus.PublishWorktreeDiscovered(&corev1.WorktreeDiscoveredNotice{
			ProjectId:    projectID,
			SessionIds:   sessionIDs,
			Item:         cand.ToProto(),
			AutoAttached: false,
		})
	}
}

func (b *WorktreeDiscoveryBridge) markNotified(key string) {
	b.mu.Lock()
	b.notified[key] = struct{}{}
	b.mu.Unlock()
}

func (b *WorktreeDiscoveryBridge) markNotifiedIfAbsent(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.notified[key]; exists {
		return false
	}
	b.notified[key] = struct{}{}
	return true
}

func isWatchableMainGitMount(m *contracts.ProjectMountRecord) bool {
	return m != nil &&
		m.Status != contracts.MountStatusDetached &&
		!m.IsTempClone() &&
		!m.IsWorktree &&
		strings.TrimSpace(m.GitCommonDir) != ""
}

func resolveMountRepoDisplayName(ctx context.Context, store contracts.Store, m *contracts.ProjectMountRecord) string {
	if m == nil {
		return ""
	}
	if store != nil && strings.TrimSpace(m.RepoID) != "" {
		if reg, err := store.GetRegisteredRepo(ctx, m.RepoID); err == nil && reg != nil {
			if name := strings.TrimSpace(reg.DisplayName); name != "" {
				return name
			}
		}
	}
	if alias := strings.TrimSpace(m.MountAlias); alias != "" {
		return alias
	}
	return filepath.Base(strings.TrimSpace(m.OriginRootPath))
}

func samePathByKeyOrStat(candidate, targetPath, targetKey string) bool {
	cand := strings.TrimSpace(candidate)
	if cand == "" {
		return false
	}
	if targetKey != "" && project.NormalizePathKey(cand) == targetKey {
		return true
	}
	if targetPath != "" {
		ia, ea := os.Stat(cand)
		ib, eb := os.Stat(targetPath)
		if ea == nil && eb == nil && os.SameFile(ia, ib) {
			return true
		}
	}
	return false
}

func pathKeyEqualsOrInside(candidateKey, ancestorKey string) bool {
	if candidateKey == "" || ancestorKey == "" {
		return false
	}
	if candidateKey == ancestorKey {
		return true
	}
	prefix := ancestorKey
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return strings.HasPrefix(candidateKey, prefix)
}

func taskWorkingDirHitsPath(workingDir, workspaceRoot, targetPath, targetKey string) bool {
	for _, raw := range []string{workingDir, workspaceRoot} {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if samePathByKeyOrStat(trimmed, targetPath, targetKey) {
			return true
		}
		if targetKey != "" {
			if key := project.NormalizePathKey(trimmed); key != "" && pathKeyEqualsOrInside(key, targetKey) {
				return true
			}
		}
	}
	return false
}

func (p *DaemonCorePool) listSessionIDsForProject(ctx context.Context, projectID string) []string {
	if p == nil || strings.TrimSpace(projectID) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	p.mu.RLock()
	for sid, a := range p.actors {
		if a != nil && a.ProjectID() == projectID {
			seen[sid] = struct{}{}
		}
	}
	p.mu.RUnlock()

	if p.store != nil {
		if recs, _, err := p.store.ListSessionsByProject(ctx, projectID, 0, 0); err == nil {
			for _, rec := range recs {
				if rec != nil && strings.TrimSpace(rec.SessionID) != "" {
					seen[rec.SessionID] = struct{}{}
				}
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for sid := range seen {
		out = append(out, sid)
	}
	sort.Strings(out)
	return out
}

func (p *DaemonCorePool) listUnarchivedSessionIDsForProject(ctx context.Context, projectID string) []string {
	if p == nil || strings.TrimSpace(projectID) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	if p.store != nil {
		if recs, _, err := p.store.ListSessionsByProject(ctx, projectID, 0, 0); err == nil {
			for _, rec := range recs {
				if rec != nil && rec.ArchivedUnixMs == 0 && strings.TrimSpace(rec.SessionID) != "" {
					seen[rec.SessionID] = struct{}{}
				}
			}
		}
	}
	p.mu.RLock()
	for sid, a := range p.actors {
		if a != nil && a.ProjectID() == projectID && !a.IsArchived() {
			seen[sid] = struct{}{}
		}
	}
	p.mu.RUnlock()
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for sid := range seen {
		out = append(out, sid)
	}
	sort.Strings(out)
	return out
}
