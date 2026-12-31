package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	archivePresent            = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT
	archiveMissing            = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED
	archiveRemovedNoSnapshot  = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_REMOVED_WITHOUT_SNAPSHOT
	archiveSnapshotExpired    = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_SNAPSHOT_EXPIRED
	archiveCaptureConcurrency = 4
	archiveSingleRepoTimeout  = 15 * time.Second
)

var captureArchiveRepoFunc = workspace.CaptureArchiveRepo

func (p *DaemonCorePool) archiveRoot() string {
	if p.config == nil {
		return ""
	}
	dir := p.config.Paths().DaemonDir
	if !filepath.IsAbs(dir) {
		return ""
	}
	return filepath.Join(dir, "archives")
}

func (p *DaemonCorePool) resolveArchiveSnapshotRetentionDays(ctx context.Context) uint32 {
	if p.config == nil {
		return contracts.DefaultArchiveSnapshotRetentionDays
	}
	cfg, err := p.config.Settings(ctx)
	if err != nil || cfg == nil {
		return contracts.DefaultArchiveSnapshotRetentionDays
	}
	return contracts.ResolveArchiveSnapshotRetentionDays(cfg.ArchiveSnapshotRetentionDays)
}

func archiveMountLabel(m *contracts.ProjectMountRecord) string {
	if m == nil {
		return ""
	}
	if alias := strings.TrimSpace(m.MountAlias); alias != "" {
		return alias
	}
	if base := strings.TrimSpace(filepath.Base(m.OriginRootPath)); base != "" && base != "." && base != string(filepath.Separator) {
		return base
	}
	return strings.TrimSpace(m.MountID)
}

func buildArchiveMainRepoNotice(ctx context.Context, m *contracts.ProjectMountRecord) *corev1.ArchiveMainRepoNotice {
	st := workspace.InspectMainRepoStatus(ctx, m.OriginRootPath)
	return &corev1.ArchiveMainRepoNotice{
		MountKey:           m.MountID,
		RepoId:             m.RepoID,
		MountAlias:         archiveMountLabel(m),
		OriginRootPath:     m.OriginRootPath,
		CurrentBranch:      st.CurrentBranch,
		IsDirty:            st.IsDirty,
		ChangedFileCount:   st.ChangedFileCount,
		UntrackedFileCount: st.UntrackedFileCount,
		StatusUnavailable:  st.StatusUnavailable,
	}
}

func collectArchiveMainRepoNotices(ctx context.Context, mounts []*contracts.ProjectMountRecord) []*corev1.ArchiveMainRepoNotice {
	if len(mounts) == 0 {
		return nil
	}
	notices := make([]*corev1.ArchiveMainRepoNotice, 0, len(mounts))
	for _, m := range mounts {
		if m == nil || m.IsWorktree || m.IsTempClone() {
			continue
		}
		notices = append(notices, buildArchiveMainRepoNotice(ctx, m))
	}
	return notices
}

func mapArchiveSnapshotError(parentCtx context.Context, mountAlias string, err error) error {
	if parentCtx != nil {
		if errors.Is(parentCtx.Err(), context.Canceled) {
			return status.Error(codes.Canceled, "archive session canceled")
		}
		if errors.Is(parentCtx.Err(), context.DeadlineExceeded) {
			return errorWithReason(codes.DeadlineExceeded, string(contracts.ReasonArchiveBatchTimeout), "archive session timed out before all workspace snapshots completed")
		}
	}
	meta := map[string]string{}
	if mountAlias != "" {
		meta["mount_alias"] = mountAlias
	}
	var snapErr *workspace.ArchiveSnapshotError
	if errors.As(err, &snapErr) {
		if snapErr.Path != "" {
			meta["relative_path"] = snapErr.Path
		}
		code := codes.FailedPrecondition
		if snapErr.Kind == workspace.ArchiveErrTimeout {
			code = codes.DeadlineExceeded
		}
		return errorWithReason(code, string(snapErr.Kind.ErrorReason()), fmt.Sprintf("cannot snapshot %s: %v", mountAlias, err), meta)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errorWithReason(codes.DeadlineExceeded, string(contracts.ReasonArchiveSnapshotTimeout), fmt.Sprintf("snapshot %s timed out: %v", mountAlias, err), meta)
	}
	return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveSnapshotFailed), fmt.Sprintf("cannot snapshot %s: %v", mountAlias, err), meta)
}

func archiveSnapshotSkipReason(err error) string {
	var snapErr *workspace.ArchiveSnapshotError
	if errors.As(err, &snapErr) {
		switch snapErr.Kind {
		case workspace.ArchiveErrPatchTooLarge:
			return "PATCH_TOO_LARGE"
		case workspace.ArchiveErrMergeConflict:
			return "MERGE_CONFLICT"
		case workspace.ArchiveErrUnbornHead:
			return "UNBORN_HEAD"
		case workspace.ArchiveErrNestedRepo:
			return "NESTED_REPO"
		case workspace.ArchiveErrUnsupportedFile:
			return "UNSUPPORTED_FILE"
		case workspace.ArchiveErrMissingDir:
			return "MISSING_DIR"
		}
	}
	return "GIT_ERROR"
}

func isArchiveTimeoutOrCancelErr(parentCtx context.Context, err error) bool {
	if parentCtx != nil && parentCtx.Err() != nil {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var snapErr *workspace.ArchiveSnapshotError
	return errors.As(err, &snapErr) && snapErr.Kind == workspace.ArchiveErrTimeout
}

func isArchiveMissingDirErr(err error) bool {
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	var snapErr *workspace.ArchiveSnapshotError
	return errors.As(err, &snapErr) && snapErr.Kind == workspace.ArchiveErrMissingDir
}

func buildSkippedWorktreeMountSnapshot(
	ctx context.Context,
	r *contracts.SessionRecord,
	m *contracts.ProjectMountRecord,
	state corev1.ArchiveWorktreeState,
	skipReason string,
) *corev1.ArchiveGitMountSnapshot {
	mainBranch := ""
	if st := workspace.InspectMainRepoStatus(ctx, m.OriginRootPath); !st.StatusUnavailable {
		mainBranch = st.CurrentBranch
	}
	wtBranch := strings.TrimSpace(m.ActiveWorktreeBranch)
	if wtBranch == "" && r != nil && sameCleanPath(r.WorktreePath, m.ActiveTargetPath) {
		wtBranch = strings.TrimSpace(r.WorktreeBranch)
	}
	return &corev1.ArchiveGitMountSnapshot{
		MountKey:             m.MountID,
		RepoId:               m.RepoID,
		MountAlias:           archiveMountLabel(m),
		OriginRootPath:       m.OriginRootPath,
		CapturedTargetPath:   m.ActiveTargetPath,
		IsWorktree:           true,
		MainBranch:           mainBranch,
		WorktreeBranch:       wtBranch,
		CurrentWorktreeState: state,
		SnapshotSkipReason:   skipReason,
	}
}

func classifySkippedFilesBlockError(mountAlias, targetPath string, skipped []string) error {
	meta := map[string]string{
		"skipped_count": fmt.Sprintf("%d", len(skipped)),
	}
	if mountAlias != "" {
		meta["mount_alias"] = mountAlias
	}
	for _, entry := range skipped {
		if strings.HasSuffix(entry, "/") {
			meta["relative_path"] = entry
			return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveSnapshotNestedRepo), fmt.Sprintf("cannot snapshot %s: nested repository %s", mountAlias, entry), meta)
		}
	}
	if targetPath != "" {
		for _, entry := range skipped {
			if info, err := os.Lstat(filepath.Join(targetPath, filepath.FromSlash(entry))); err == nil && !info.Mode().IsRegular() {
				meta["relative_path"] = entry
				return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveSnapshotUnsupportedFile), fmt.Sprintf("cannot snapshot %s: unsupported file %s", mountAlias, entry), meta)
			}
		}
	}
	return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveSkippedFilesBlockReclaim), fmt.Sprintf("files not captured in %s: %s", mountAlias, strings.Join(skipped, ", ")), meta)
}

type archiveCaptureKey struct {
	origin string
	target string
}

type archiveCaptureTask struct {
	key        archiveCaptureKey
	mountAlias string
	strict     bool // 任一引用该 (origin, target) 的挂载为 SNAPSHOT_AND_REMOVE 时置 true，遇错快速中止批次
	captured   *workspace.CapturedArchiveRepo
	err        error
}

type archivePreparedEntry struct {
	sessionIdx int
	staged     *workspace.StagedArchiveMount
	metaOnly   *corev1.ArchiveGitMountSnapshot
}

type preparedArchiveBatch struct {
	root           string
	entries        []archivePreparedEntry
	pinOrder       []string
	pinByOrigin    map[string][]*workspace.StagedArchiveMount
	pinAliasByOrig map[string]string
	pinnedGroups   [][]*workspace.StagedArchiveMount
}

func (b *preparedArchiveBatch) cleanup(ctx context.Context) {
	if b == nil {
		return
	}
	for _, group := range b.pinnedGroups {
		for _, st := range group {
			if err := workspace.DeleteArchiveMount(ctx, b.root, st.SessionID(), st.Snapshot); err != nil {
				slog.Warn("archive cleanup incomplete", "session_id", st.SessionID(), "mount", st.Snapshot.GetMountKey(), "error", err)
			}
		}
	}
	for _, entry := range b.entries {
		if entry.staged != nil {
			_ = entry.staged.CleanupFiles()
		}
	}
}

// prepareArchiveBatch 仅针对受管工作树挂载（is_worktree == true）执行去重只读采集与本地暂存，
// 不钉扎 Git Ref、不停止会话 Actor（供正序归档在销毁运行态前完成风险复核，根治 BUG 0185 G1 & G5）。
// 同批次相同 (origin, target) 仅采集一次，跨主仓有界并发、同主仓串行（保留 BUG 0165 语义）。
func (p *DaemonCorePool) prepareArchiveBatch(
	ctx context.Context,
	batch []*contracts.SessionRecord,
	wtMountsBySession [][]*contracts.ProjectMountRecord,
	parentActions map[string]corev1.ArchiveWorktreeAction,
) (*preparedArchiveBatch, error) {
	prep := &preparedArchiveBatch{
		pinByOrigin:    make(map[string][]*workspace.StagedArchiveMount),
		pinAliasByOrig: make(map[string]string),
	}

	// 1. 按 (origin, target) 规划需要执行 CaptureArchiveRepo 的受管工作树采集任务；
	// 物理缺失目录与显式强删无快照挂载跳过采集。
	taskByKey := make(map[archiveCaptureKey]*archiveCaptureTask)
	var originOrder []string
	groupsByOrigin := make(map[string][]*archiveCaptureTask)

	effectiveAction := func(sessionIdx int, m *contracts.ProjectMountRecord) corev1.ArchiveWorktreeAction {
		if sessionIdx == 0 {
			if act, ok := parentActions[m.MountID]; ok && act != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED {
				return act
			}
		}
		return corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE
	}

	needsArchiveRoot := false
	for i, mounts := range wtMountsBySession {
		for _, m := range mounts {
			if m == nil || !m.IsWorktree {
				continue
			}
			act := effectiveAction(i, m)
			if act == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
				continue
			}
			if _, statErr := os.Stat(m.ActiveTargetPath); errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			needsArchiveRoot = true
			key := archiveCaptureKey{origin: m.OriginRootPath, target: m.ActiveTargetPath}
			task, exists := taskByKey[key]
			if !exists {
				task = &archiveCaptureTask{
					key:        key,
					mountAlias: archiveMountLabel(m),
				}
				taskByKey[key] = task
				originKey := filepath.Clean(m.OriginRootPath)
				if _, seen := groupsByOrigin[originKey]; !seen {
					originOrder = append(originOrder, originKey)
				}
				groupsByOrigin[originKey] = append(groupsByOrigin[originKey], task)
			}
			if act == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE {
				task.strict = true
			}
		}
	}

	if needsArchiveRoot {
		root := p.archiveRoot()
		if root == "" {
			return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveDirUnavailable), "daemon archive directory unavailable")
		}
		prep.root = root
	}

	// 2. 跨主仓有界并发、同主仓串行执行只读 CaptureArchiveRepo。
	if len(originOrder) > 0 {
		batchCtx, cancelBatch := context.WithCancel(ctx)
		defer cancelBatch()

		var (
			errMu         sync.Mutex
			fatalErr      error
			fatalErrAlias string
		)
		recordFatal := func(alias string, err error) {
			errMu.Lock()
			defer errMu.Unlock()
			if fatalErr == nil {
				fatalErr = err
				fatalErrAlias = alias
				cancelBatch()
			}
		}

		workers := min(archiveCaptureConcurrency, len(originOrder))
		jobs := make(chan []*archiveCaptureTask, len(originOrder))
		for _, originKey := range originOrder {
			jobs <- groupsByOrigin[originKey]
		}
		close(jobs)

		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for group := range jobs {
					for _, task := range group {
						if batchCtx.Err() != nil {
							return
						}
						repoCtx, cancelRepo := context.WithTimeout(batchCtx, archiveSingleRepoTimeout)
						captured, err := captureArchiveRepoFunc(repoCtx, task.key.origin, task.key.target)
						cancelRepo()
						task.captured = captured
						task.err = err
						if err != nil {
							if isArchiveTimeoutOrCancelErr(ctx, err) {
								recordFatal(task.mountAlias, err)
								return
							}
							if task.strict && !isArchiveMissingDirErr(err) {
								recordFatal(task.mountAlias, err)
								return
							}
						}
					}
				}
			}()
		}
		wg.Wait()

		if fatalErr != nil {
			return nil, mapArchiveSnapshotError(ctx, fatalErrAlias, fatalErr)
		}
		if ctx.Err() != nil {
			return nil, mapArchiveSnapshotError(ctx, "", ctx.Err())
		}
	}

	// 3. 为每个会话与受管工作树挂载物化独立暂存文件或元数据记录；任一步骤失败立即清理已暂存文件。
	succeeded := false
	defer func() {
		if !succeeded {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			defer cancel()
			prep.cleanup(cleanCtx)
		}
	}()

	for i, r := range batch {
		for _, m := range wtMountsBySession[i] {
			if m == nil || !m.IsWorktree {
				continue
			}
			if ctx.Err() != nil {
				return nil, mapArchiveSnapshotError(ctx, archiveMountLabel(m), ctx.Err())
			}
			act := effectiveAction(i, m)

			// 物理目录已缺失：自动标记 REMOVED_WITHOUT_SNAPSHOT + MISSING_DIR，绝不阻断归档。
			if _, statErr := os.Stat(m.ActiveTargetPath); errors.Is(statErr, os.ErrNotExist) {
				prep.entries = append(prep.entries, archivePreparedEntry{
					sessionIdx: i,
					metaOnly:   buildSkippedWorktreeMountSnapshot(ctx, r, m, archiveRemovedNoSnapshot, "MISSING_DIR"),
				})
				continue
			}

			// 显式强制移除（无快照）：跳过采集，先以 PRESENT 落盘，待提交后强删成功再原子更新为 REMOVED_WITHOUT_SNAPSHOT。
			if act == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
				prep.entries = append(prep.entries, archivePreparedEntry{
					sessionIdx: i,
					metaOnly:   buildSkippedWorktreeMountSnapshot(ctx, r, m, archivePresent, "FORCE_REMOVED"),
				})
				continue
			}

			task := taskByKey[archiveCaptureKey{origin: m.OriginRootPath, target: m.ActiveTargetPath}]
			if task == nil {
				continue
			}
			if task.err != nil {
				if isArchiveMissingDirErr(task.err) {
					prep.entries = append(prep.entries, archivePreparedEntry{
						sessionIdx: i,
						metaOnly:   buildSkippedWorktreeMountSnapshot(ctx, r, m, archiveRemovedNoSnapshot, "MISSING_DIR"),
					})
					continue
				}
				if isArchiveTimeoutOrCancelErr(ctx, task.err) || act == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE {
					return nil, mapArchiveSnapshotError(ctx, archiveMountLabel(m), task.err)
				}
				// KEEP_WORKTREE 遇可跳过快照异常（超限/冲突/空仓/嵌套仓等）：不阻断归档，保留 PRESENT 并记录原因码。
				prep.entries = append(prep.entries, archivePreparedEntry{
					sessionIdx: i,
					metaOnly:   buildSkippedWorktreeMountSnapshot(ctx, r, m, archivePresent, archiveSnapshotSkipReason(task.err)),
				})
				continue
			}
			if task.captured == nil {
				continue
			}

			st, err := task.captured.Stage(prep.root, r.SessionID, m.MountID)
			if err != nil {
				return nil, mapArchiveSnapshotError(ctx, archiveMountLabel(m), err)
			}
			st.Snapshot.RepoId = m.RepoID
			st.Snapshot.MountAlias = m.MountAlias

			// SNAPSHOT_AND_REMOVE 下如存在嵌套仓/非常规文件/超 2 MiB 跳过文件，前置拦截以保护运行时完好（G5 & TOCTOU）。
			if act == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE && len(st.Snapshot.SkippedLargeFiles) > 0 {
				_ = st.CleanupFiles()
				return nil, classifySkippedFilesBlockError(archiveMountLabel(m), m.ActiveTargetPath, st.Snapshot.SkippedLargeFiles)
			}

			prep.entries = append(prep.entries, archivePreparedEntry{sessionIdx: i, staged: st})
			orig := st.OriginRootPath()
			if _, seen := prep.pinByOrigin[orig]; !seen {
				prep.pinOrder = append(prep.pinOrder, orig)
				prep.pinAliasByOrig[orig] = archiveMountLabel(m)
			}
			prep.pinByOrigin[orig] = append(prep.pinByOrigin[orig], st)
		}
	}

	succeeded = true
	return prep, nil
}

// pinPreparedArchiveBatch 按主仓合并原子钉扎受管工作树的隐藏 Ref，并回填快照挂载列表与 30 天过期时间戳。
func (p *DaemonCorePool) pinPreparedArchiveBatch(
	ctx context.Context,
	prep *preparedArchiveBatch,
	snapshots []*corev1.SessionArchiveSnapshot,
	snapshotExpiresMs int64,
) error {
	if prep == nil {
		return nil
	}
	for _, orig := range prep.pinOrder {
		if ctx.Err() != nil {
			return mapArchiveSnapshotError(ctx, prep.pinAliasByOrig[orig], ctx.Err())
		}
		group := prep.pinByOrigin[orig]
		pinCtx, cancelPin := context.WithTimeout(ctx, archiveSingleRepoTimeout)
		err := workspace.PinStagedArchiveMounts(pinCtx, orig, group)
		cancelPin()
		if err != nil {
			return mapArchiveSnapshotError(ctx, prep.pinAliasByOrig[orig], err)
		}
		prep.pinnedGroups = append(prep.pinnedGroups, group)
	}

	for _, entry := range prep.entries {
		snap := snapshots[entry.sessionIdx]
		if entry.staged != nil {
			m := entry.staged.Snapshot
			if snapshotExpiresMs > 0 && strings.TrimSpace(m.PinnedHeadRef) != "" {
				m.SnapshotExpiresUnixMs = snapshotExpiresMs
				snap.SnapshotExpiresUnixMs = snapshotExpiresMs
			}
			snap.GitMounts = append(snap.GitMounts, m)
			continue
		}
		if entry.metaOnly != nil {
			snap.GitMounts = append(snap.GitMounts, entry.metaOnly)
		}
	}
	return nil
}

// applyPostArchiveWorktreeActions 在 SQLite 归档提交后，对父会话的独占受管工作树执行移除或显式强删。
// 按 design/0042 §异常与兼容 3，目录被句柄占用导致移除失败时不回滚已提交归档，仅记告警日志并保留 PRESENT。
func (p *DaemonCorePool) applyPostArchiveWorktreeActions(
	ctx context.Context,
	store contracts.SessionArchiveStore,
	rec *contracts.SessionRecord,
	snap *corev1.SessionArchiveSnapshot,
	parentActions map[string]corev1.ArchiveWorktreeAction,
) (bool, *corev1.SessionSummary) {
	if p.workspace == nil || rec == nil || snap == nil || len(snap.GitMounts) == 0 {
		return false, nil
	}
	guard, hasGuard := p.projectManager().(interface{ WithStableArchiveTopology(func() error) error })

	var (
		freedCount       uint64
		registeredLoaded bool
		registeredRepos  []*contracts.RegisteredRepoRecord
	)
	for _, m := range snap.GitMounts {
		if m == nil || !m.IsWorktree || m.CurrentWorktreeState != archivePresent {
			continue
		}
		act := parentActions[m.MountKey]
		switch act {
		case corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE:
			if !hasGuard {
				slog.Warn("archive kept worktree: ownership guard unavailable", "session_id", rec.SessionID, "mount", m.MountKey)
				continue
			}
			err := guard.WithStableArchiveTopology(func() error {
				if err := p.verifyRelease(ctx, rec, m, false); err != nil {
					return err
				}
				if err := p.workspace.RemoveWorktree(ctx, m.OriginRootPath, m.CapturedTargetPath, m.WasDirty || len(m.SkippedLargeFiles) > 0); err != nil {
					return mapDomainError(err)
				}
				m.CurrentWorktreeState = archiveMissing
				return store.UpdateSessionArchiveSnapshot(context.WithoutCancel(ctx), snap)
			})
			if err != nil {
				slog.Warn("archive kept worktree", "session_id", rec.SessionID, "mount", m.MountKey, "error", err)
				continue
			}
			p.settleArchivedRemovedWorktreeEditDiff(ctx, rec.SessionID, m.CapturedTargetPath, m.OriginRootPath)
			freedCount++

		case corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT:
			if !hasGuard {
				slog.Warn("archive force remove skipped: ownership guard unavailable", "session_id", rec.SessionID, "mount", m.MountKey)
				continue
			}
			if !registeredLoaded {
				var err error
				registeredRepos, err = p.store.ListRegisteredRepos(ctx, "")
				if err != nil {
					slog.Warn("archive force remove skipped: list registered repos failed", "session_id", rec.SessionID, "error", err)
					continue
				}
				registeredLoaded = true
			}
			err := guard.WithStableArchiveTopology(func() error {
				if err := p.verifyWorktreeRedLines(ctx, rec, m.MountKey, m.OriginRootPath, m.CapturedTargetPath, m.IsWorktree, registeredRepos); err != nil {
					return err
				}
				if err := p.workspace.RemoveWorktree(ctx, m.OriginRootPath, m.CapturedTargetPath, true); err != nil {
					return mapDomainError(err)
				}
				m.CurrentWorktreeState = archiveRemovedNoSnapshot
				m.SnapshotSkipReason = "FORCE_REMOVED"
				return store.UpdateSessionArchiveSnapshot(context.WithoutCancel(ctx), snap)
			})
			if err != nil {
				slog.Warn("archive force remove worktree failed", "session_id", rec.SessionID, "mount", m.MountKey, "error", err)
				continue
			}
			p.settleArchivedRemovedWorktreeEditDiff(ctx, rec.SessionID, m.CapturedTargetPath, m.OriginRootPath)
			freedCount++
		}
	}
	if freedCount == 0 {
		return false, nil
	}
	if err := p.retireArchiveCheckpoints(ctx, rec.SessionID); err != nil {
		slog.Warn("retire archive checkpoints after worktree removal", "session_id", rec.SessionID, "error", err)
	}
	var updated *corev1.SessionSummary
	if current, err := p.store.GetSession(ctx, rec.SessionID); err == nil {
		updated = p.buildSessionSummary(ctx, current, nil)
	}
	p.archiveNotice(rec, "updated")
	return true, updated
}

func (p *DaemonCorePool) archiveMounts(ctx context.Context, r *contracts.SessionRecord) ([]*contracts.ProjectMountRecord, error) {
	if r.ProjectID != "" {
		mounts, err := p.store.ListProjectMounts(ctx, r.ProjectID, false)
		if err != nil {
			return nil, mapDomainError(err)
		}
		return mounts, nil
	}
	if r.WorkspaceRoot == "" {
		return nil, nil
	}
	path := r.WorktreePath
	if path == "" {
		path = r.WorkspaceRoot
	}
	return []*contracts.ProjectMountRecord{{MountID: "primary", OriginRootPath: r.WorkspaceRoot, ActiveTargetPath: path, ActiveWorktreeBranch: r.WorktreeBranch, IsWorktree: r.WorktreePath != ""}}, nil
}

func (p *DaemonCorePool) discardArchiveAssets(ctx context.Context, snap *corev1.SessionArchiveSnapshot) {
	if snap == nil || len(snap.GitMounts) == 0 {
		return
	}
	store, err := p.archives(snap.SessionId)
	if err != nil {
		return
	}
	current, err := store.GetSessionArchiveSnapshot(ctx, snap.SessionId)
	if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return
	}
	for _, mount := range snap.GitMounts {
		if mount == nil || (strings.TrimSpace(mount.PinnedHeadRef) == "" && strings.TrimSpace(mount.PinnedWorktreeRef) == "") {
			continue
		}
		retained := false
		for _, active := range current.GetGitMounts() {
			if active.PinnedHeadRef == mount.PinnedHeadRef && active.MountKey == mount.MountKey {
				retained = true
				break
			}
		}
		if retained {
			continue
		}
		if err := workspace.DeleteArchiveMount(ctx, p.archiveRoot(), snap.SessionId, mount); err != nil {
			slog.Warn("archive cleanup incomplete", "session_id", snap.SessionId, "mount", mount.MountKey, "error", err)
		}
	}
}

// ==============================
// 导出归档快照查询与工作树回收接口（design/0042）
// ==============================

// GetSessionArchiveSnapshot 默认仅返回元数据，补丁须显式请求，且只能读取当前快照中列出的挂载。
func (p *DaemonCorePool) GetSessionArchiveSnapshot(ctx context.Context, req *corev1.GetSessionArchiveSnapshotRequest) (*corev1.GetSessionArchiveSnapshotResponse, error) {
	store, err := p.archives(req.GetSessionId())
	if err != nil {
		return nil, err
	}
	snap, err := store.GetSessionArchiveSnapshot(ctx, req.SessionId)
	if err != nil {
		return nil, mapDomainError(err)
	}
	_, guarded := p.projectManager().(interface{ WithStableArchiveTopology(func() error) error })
	resp := &corev1.GetSessionArchiveSnapshotResponse{Snapshot: snap, ReclaimSupported: guarded && p.workspace != nil}
	for _, m := range snap.GitMounts {
		if m != nil && m.IsWorktree && m.CurrentWorktreeState == archivePresent {
			if _, err := os.Lstat(m.CapturedTargetPath); errors.Is(err, os.ErrNotExist) {
				if strings.TrimSpace(m.PinnedHeadRef) == "" || m.SnapshotPurgedUnixMs > 0 {
					m.CurrentWorktreeState = archiveRemovedNoSnapshot
				} else {
					m.CurrentWorktreeState = archiveMissing
				}
			}
		}
	}
	if !req.IncludePatches {
		return resp, nil
	}
	resp.CommittedPatches = make(map[string]string)
	resp.UncommittedPatches = make(map[string]string)
	var size int
	matchedMount := false
	for _, m := range snap.GitMounts {
		if m == nil {
			continue
		}
		if req.MountKey != "" && m.MountKey != req.MountKey {
			continue
		}
		matchedMount = true
		if strings.TrimSpace(m.PinnedHeadRef) == "" || m.SnapshotPurgedUnixMs > 0 || m.CurrentWorktreeState == archiveSnapshotExpired {
			if req.MountKey != "" {
				return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveSnapshotExpired), "archive snapshot is expired or unavailable")
			}
			continue
		}
		committed, dirty, err := workspace.ReadArchivePatches(p.archiveRoot(), req.SessionId, m)
		if err != nil {
			return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchivePatchUnavailable), fmt.Sprintf("archive patch unavailable: %v", err))
		}
		size += len(committed) + len(dirty)
		if size > 16<<20 {
			return nil, errorWithReason(codes.ResourceExhausted, string(contracts.ReasonArchivePatchTooLarge), "request archive patches one mount at a time")
		}
		if !utf8.ValidString(committed) || !utf8.ValidString(dirty) {
			return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchivePatchInvalidUTF8), "archive contains a non-UTF-8 patch")
		}
		resp.CommittedPatches[m.MountKey] = committed
		resp.UncommittedPatches[m.MountKey] = dirty
	}
	if req.MountKey != "" && !matchedMount {
		return nil, errorWithReason(codes.NotFound, string(contracts.ReasonArchiveMountNotFound), "unknown archive mount")
	}
	return resp, nil
}

// ReclaimArchivedWorktree 只接受会话 ID，不提供按任意路径删除目录的能力。
func (p *DaemonCorePool) ReclaimArchivedWorktree(ctx context.Context, req *corev1.ReclaimArchivedWorktreeRequest) (resp *corev1.ReclaimArchivedWorktreeResponse, err error) {
	id := req.GetSessionId()
	defer func() {
		if err != nil {
			logArchiveFailure("reclaim_worktree", id, req.GetForceDiscardSkippedLargeFiles(), err)
		}
	}()
	store, err := p.archives(id)
	if err != nil {
		return nil, err
	}
	leave, err := p.archiveGate.enter(id, true)
	if err != nil {
		return nil, err
	}
	defer leave()
	rec, err := p.store.GetSession(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if rec.ArchivedUnixMs == 0 || rec.ParentSessionID != "" {
		return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveParentRequired), "only archived parent sessions can release worktrees")
	}
	snap, err := store.GetSessionArchiveSnapshot(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return p.reclaimArchive(ctx, store, rec, snap, req.ForceDiscardSkippedLargeFiles)
}

// ==============================
// 私有工作树安全回收与红线核验辅助
// ==============================

func (p *DaemonCorePool) reclaimArchive(ctx context.Context, store contracts.SessionArchiveStore, r *contracts.SessionRecord, snap *corev1.SessionArchiveSnapshot, discard bool) (*corev1.ReclaimArchivedWorktreeResponse, error) {
	if p.workspace == nil || snap.ArchivedUnixMs != r.ArchivedUnixMs || snap.FrozenLatestSeq != r.LatestSeq || (r.Pinned && isAutoArchive(ctx)) {
		return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveReclaimNotEligible), "archive not eligible for worktree release")
	}
	var candidates []*corev1.ArchiveGitMountSnapshot
	for _, m := range snap.GitMounts {
		if m == nil || !m.IsWorktree || m.CurrentWorktreeState != archivePresent {
			continue
		}
		if err := p.verifyRelease(ctx, r, m, discard); err != nil {
			return nil, err
		}
		candidates = append(candidates, m)
	}
	resp := &corev1.ReclaimArchivedWorktreeResponse{Session: r.ToSummary()}
	for _, m := range candidates {
		guard, ok := p.projectManager().(interface{ WithStableArchiveTopology(func() error) error })
		if !ok {
			return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveReclaimUnavailable), "worktree ownership guard unavailable")
		}
		err := guard.WithStableArchiveTopology(func() error {
			if err := p.verifyRelease(ctx, r, m, discard); err != nil {
				return err
			}
			if err := p.workspace.RemoveWorktree(ctx, m.OriginRootPath, m.CapturedTargetPath, m.WasDirty || len(m.SkippedLargeFiles) > 0); err != nil {
				return mapDomainError(err)
			}
			m.CurrentWorktreeState = archiveMissing
			return store.UpdateSessionArchiveSnapshot(context.WithoutCancel(ctx), snap)
		})
		if err != nil {
			return nil, mapDomainError(err)
		}
		p.settleArchivedRemovedWorktreeEditDiff(ctx, r.SessionID, m.CapturedTargetPath, m.OriginRootPath)
		resp.FreedWorktreeCount++
	}
	if resp.FreedWorktreeCount > 0 {
		resp.Reclaimed = true
		if err := p.retireArchiveCheckpoints(ctx, r.SessionID); err != nil {
			return nil, err
		}
		if current, err := p.store.GetSession(ctx, r.SessionID); err == nil {
			resp.Session = current.ToSummary()
		}
		p.archiveNotice(r, "updated")
	}
	return resp, nil
}

// settleArchivedRemovedWorktreeEditDiff 在受管工作树被物理移除后，核销该目录对应的活跃编辑差异并摘除隐藏基线引用（design/0098 §4.2）。
func (p *DaemonCorePool) settleArchivedRemovedWorktreeEditDiff(ctx context.Context, sessionID, removedWorktreePath, originRootPath string) {
	if p == nil || p.editDiff == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	settleCtx := context.WithoutCancel(ctx)
	_ = p.editDiff.SettleSessionRepo(settleCtx, sessionID, removedWorktreePath, originRootPath)
	if p.store != nil {
		if children, err := p.store.ListChildSessions(settleCtx, sessionID); err == nil {
			for _, child := range children {
				if child != nil && child.SessionID != "" {
					_ = p.editDiff.SettleSessionRepo(settleCtx, child.SessionID, removedWorktreePath, originRootPath)
				}
			}
		}
	}
}

// verifyWorktreeManagedAndRepoRedLines 校验四道不可豁免安全红线中的前三条：
//  1. 必须为受管工作树（isWorktree == true）；
//  2. 真实路径严格位于 <parent(origin)>/.verdor-worktrees/ 下、不含软链且不等于主仓路径；
//  3. 工作树自身及其子目录不包含任何 registered_repos 已登记仓库。
func verifyWorktreeManagedAndRepoRedLines(origin, wtPath string, isWorktree bool, registered []*contracts.RegisteredRepoRecord) error {
	if !isWorktree || strings.TrimSpace(wtPath) == "" || strings.TrimSpace(origin) == "" {
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeUnmanaged), "not a managed worktree")
	}
	cleanOrigin := filepath.Clean(origin)
	realOrigin := cleanOrigin
	if resolved, err := filepath.EvalSymlinks(cleanOrigin); err == nil {
		realOrigin = resolved
	}
	rawRoot := filepath.Join(filepath.Dir(cleanOrigin), ".verdor-worktrees")
	realRoot := filepath.Join(filepath.Dir(realOrigin), ".verdor-worktrees")

	real, err := filepath.EvalSymlinks(wtPath)
	if err != nil || !sameCleanPath(wtPath, real) ||
		(!sameCleanPath(filepath.Dir(real), rawRoot) && !sameCleanPath(filepath.Dir(real), realRoot)) ||
		sameCleanPath(real, cleanOrigin) || sameCleanPath(real, realOrigin) {
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeUnmanaged), "not a managed worktree")
	}
	cleanReal := filepath.Clean(real)
	prefix := cleanReal + string(filepath.Separator)
	for _, repo := range registered {
		if repo == nil || strings.TrimSpace(repo.OriginRootPath) == "" {
			continue
		}
		repoClean := filepath.Clean(repo.OriginRootPath)
		if sameCleanPath(repoClean, cleanReal) || strings.HasPrefix(repoClean, prefix) {
			return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeContainsRepo), "worktree contains a registered repository")
		}
		if repoReal, rerr := filepath.EvalSymlinks(repoClean); rerr == nil {
			repoRealClean := filepath.Clean(repoReal)
			if sameCleanPath(repoRealClean, cleanReal) || strings.HasPrefix(repoRealClean, prefix) {
				return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeContainsRepo), "worktree contains a registered repository")
			}
		}
	}
	return nil
}

// verifyWorktreeRedLines 执行全部四道不可豁免的工作树移除安全红线校验（受管路径、非主仓、不含注册仓、独占非共享）。
func (p *DaemonCorePool) verifyWorktreeRedLines(
	ctx context.Context,
	r *contracts.SessionRecord,
	mountKey, origin, wtPath string,
	isWorktree bool,
	registered []*contracts.RegisteredRepoRecord,
) error {
	if err := verifyWorktreeManagedAndRepoRedLines(origin, wtPath, isWorktree, registered); err != nil {
		return err
	}
	mounts, err := p.archiveMounts(ctx, r)
	if err != nil {
		return err
	}
	owned := false
	for _, current := range mounts {
		if current == nil || !sameCleanPath(current.ActiveTargetPath, wtPath) {
			continue
		}
		if current.MountID != mountKey || !current.IsWorktree || !sameCleanPath(current.OriginRootPath, origin) {
			return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveMountChanged), "mount ownership changed")
		}
		owned = true
	}
	candidate := *r
	candidate.WorktreePath = wtPath
	if !owned || !p.isSessionWorktreeUnshared(ctx, r.SessionID, &candidate) {
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeShared), "worktree is shared or no longer owned")
	}
	return nil
}

func (p *DaemonCorePool) verifyRelease(ctx context.Context, r *contracts.SessionRecord, m *corev1.ArchiveGitMountSnapshot, discard bool) error {
	registered, err := p.store.ListRegisteredRepos(ctx, "")
	if err != nil {
		return mapDomainError(err)
	}
	if err := p.verifyWorktreeRedLines(ctx, r, m.MountKey, m.OriginRootPath, m.CapturedTargetPath, m.IsWorktree, registered); err != nil {
		return err
	}
	if isAutoArchive(ctx) && (m.WasDirty || len(m.SkippedLargeFiles) != 0) {
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeDirty), "automatic release requires a clean worktree")
	}
	if len(m.SkippedLargeFiles) > 0 && !discard {
		meta := map[string]string{"skipped_count": fmt.Sprintf("%d", len(m.SkippedLargeFiles))}
		if alias := strings.TrimSpace(m.MountAlias); alias != "" {
			meta["mount_alias"] = alias
		}
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveSkippedFilesBlockReclaim), fmt.Sprintf("files not captured: %s", strings.Join(m.SkippedLargeFiles, ", ")), meta)
	}
	verify := workspace.VerifyArchiveMount
	if discard && !isAutoArchive(ctx) {
		verify = workspace.VerifyArchiveMountDiscardSkipped
	}
	if err := verify(ctx, p.archiveRoot(), r.SessionID, m); err != nil {
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveVerifyFailed), fmt.Sprintf("worktree or archive changed: %v", err))
	}
	return nil
}

func (p *DaemonCorePool) retireArchiveCheckpoints(ctx context.Context, id string) error {
	if cleaner, ok := p.store.(interface {
		PurgeArchivedCheckpoints(context.Context, string) error
	}); ok {
		if err := cleaner.PurgeArchivedCheckpoints(ctx, id); err != nil {
			return mapDomainError(err)
		}
		p.notifyPurgeWorker()
	}
	return nil
}
