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

func mapArchiveSnapshotError(parentCtx context.Context, mountAlias string, err error) error {
	if parentCtx != nil {
		if errors.Is(parentCtx.Err(), context.Canceled) {
			return status.Error(codes.Canceled, "archive session canceled")
		}
		if errors.Is(parentCtx.Err(), context.DeadlineExceeded) {
			return errorWithReason(codes.DeadlineExceeded, "ARCHIVE_BATCH_TIMEOUT", "archive session timed out before all workspace snapshots completed")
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
		switch snapErr.Kind {
		case workspace.ArchiveErrNestedRepo:
			return errorWithReason(codes.FailedPrecondition, "ARCHIVE_SNAPSHOT_NESTED_REPO", fmt.Sprintf("cannot snapshot %s: %v", mountAlias, err), meta)
		case workspace.ArchiveErrUnsupportedFile:
			return errorWithReason(codes.FailedPrecondition, "ARCHIVE_SNAPSHOT_UNSUPPORTED_FILE", fmt.Sprintf("cannot snapshot %s: %v", mountAlias, err), meta)
		case workspace.ArchiveErrPatchTooLarge:
			return errorWithReason(codes.FailedPrecondition, "ARCHIVE_SNAPSHOT_PATCH_TOO_LARGE", fmt.Sprintf("cannot snapshot %s: %v", mountAlias, err), meta)
		case workspace.ArchiveErrTimeout:
			return errorWithReason(codes.DeadlineExceeded, "ARCHIVE_SNAPSHOT_TIMEOUT", fmt.Sprintf("snapshot %s timed out: %v", mountAlias, err), meta)
		case workspace.ArchiveErrMissingDir:
			return errorWithReason(codes.FailedPrecondition, "ARCHIVE_SNAPSHOT_MISSING_DIR", fmt.Sprintf("cannot snapshot %s: %v", mountAlias, err), meta)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errorWithReason(codes.DeadlineExceeded, "ARCHIVE_SNAPSHOT_TIMEOUT", fmt.Sprintf("snapshot %s timed out: %v", mountAlias, err), meta)
	}
	return errorWithReason(codes.FailedPrecondition, "ARCHIVE_SNAPSHOT_FAILED", fmt.Sprintf("cannot snapshot %s: %v", mountAlias, err), meta)
}

type archiveCaptureKey struct {
	origin string
	target string
}

type archiveCaptureTask struct {
	key        archiveCaptureKey
	mountAlias string
	captured   *workspace.CapturedArchiveRepo
}

type archiveStagedEntry struct {
	sessionIdx int
	staged     *workspace.StagedArchiveMount
}

// captureArchiveBatch 对单次归档批次中的全部父子会话挂载去重采集 Git 快照并按主仓合并钉扎 Ref。
// 相同 (origin, active_target_path) 仅执行一次只读 Git 现场扫描与补丁压缩，跨不同主仓按有界并发推进，
// 同主仓不同 Worktree 串行采集，且每个会话/挂载仍各自落盘独立目录与独立 Ref（BUG 0165）。
func (p *DaemonCorePool) captureArchiveBatch(ctx context.Context, batch []*contracts.SessionRecord, snapshots []*corev1.SessionArchiveSnapshot) error {
	mountsBySession := make([][]*contracts.ProjectMountRecord, len(batch))
	totalMounts := 0
	for i, r := range batch {
		mounts, err := p.archiveMounts(ctx, r)
		if err != nil {
			return err
		}
		mountsBySession[i] = mounts
		totalMounts += len(mounts)
	}
	if totalMounts == 0 {
		return nil
	}
	root := p.archiveRoot()
	if root == "" {
		return errorWithReason(codes.FailedPrecondition, "ARCHIVE_DIR_UNAVAILABLE", "daemon archive directory unavailable")
	}

	// 1. 按精确 (origin, target) 去重采集任务，并按主仓根路径分组（同主仓串行、跨主仓并发）。
	taskByKey := make(map[archiveCaptureKey]*archiveCaptureTask)
	var originOrder []string
	groupsByOrigin := make(map[string][]*archiveCaptureTask)
	for _, mounts := range mountsBySession {
		for _, m := range mounts {
			key := archiveCaptureKey{origin: m.OriginRootPath, target: m.ActiveTargetPath}
			if _, exists := taskByKey[key]; exists {
				continue
			}
			task := &archiveCaptureTask{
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
	}

	batchCtx, cancelBatch := context.WithCancel(ctx)
	defer cancelBatch()

	var (
		errMu         sync.Mutex
		firstErr      error
		firstErrAlias string
	)
	recordErr := func(alias string, err error) {
		errMu.Lock()
		defer errMu.Unlock()
		if firstErr == nil {
			firstErr = err
			firstErrAlias = alias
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
					if err != nil {
						recordErr(task.mountAlias, err)
						return
					}
					task.captured = captured
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return mapArchiveSnapshotError(ctx, firstErrAlias, firstErr)
	}
	if ctx.Err() != nil {
		return mapArchiveSnapshotError(ctx, "", ctx.Err())
	}

	// 2. 为每个会话与挂载物化独立归档文件，失败时原子回滚未钉扎与已钉扎资产。
	var (
		stagedEntries  []archiveStagedEntry
		pinOrder       []string
		pinByOrigin    = make(map[string][]*workspace.StagedArchiveMount)
		pinAliasByOrig = make(map[string]string)
		pinnedGroups   [][]*workspace.StagedArchiveMount
		completed      = false
	)
	defer func() {
		if completed {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		for _, group := range pinnedGroups {
			for _, st := range group {
				if err := workspace.DeleteArchiveMount(cleanCtx, root, st.SessionID(), st.Snapshot); err != nil {
					slog.Warn("archive cleanup incomplete", "session_id", st.SessionID(), "mount", st.Snapshot.GetMountKey(), "error", err)
				}
			}
		}
		for _, entry := range stagedEntries {
			_ = entry.staged.CleanupFiles()
		}
	}()

	for i, r := range batch {
		for _, m := range mountsBySession[i] {
			if ctx.Err() != nil {
				return mapArchiveSnapshotError(ctx, archiveMountLabel(m), ctx.Err())
			}
			task := taskByKey[archiveCaptureKey{origin: m.OriginRootPath, target: m.ActiveTargetPath}]
			if task == nil || task.captured == nil {
				continue
			}
			st, err := task.captured.Stage(root, r.SessionID, m.MountID)
			if err != nil {
				return mapArchiveSnapshotError(ctx, archiveMountLabel(m), err)
			}
			st.Snapshot.RepoId = m.RepoID
			st.Snapshot.MountAlias = m.MountAlias
			stagedEntries = append(stagedEntries, archiveStagedEntry{sessionIdx: i, staged: st})
			orig := st.OriginRootPath()
			if _, seen := pinByOrigin[orig]; !seen {
				pinOrder = append(pinOrder, orig)
				pinAliasByOrig[orig] = archiveMountLabel(m)
			}
			pinByOrigin[orig] = append(pinByOrigin[orig], st)
		}
	}

	// 3. 按主仓合并执行原子 git update-ref，大幅减少子进程启动次数。
	for _, orig := range pinOrder {
		if ctx.Err() != nil {
			return mapArchiveSnapshotError(ctx, pinAliasByOrig[orig], ctx.Err())
		}
		group := pinByOrigin[orig]
		pinCtx, cancelPin := context.WithTimeout(ctx, archiveSingleRepoTimeout)
		err := workspace.PinStagedArchiveMounts(pinCtx, orig, group)
		cancelPin()
		if err != nil {
			return mapArchiveSnapshotError(ctx, pinAliasByOrig[orig], err)
		}
		pinnedGroups = append(pinnedGroups, group)
	}

	for _, entry := range stagedEntries {
		snapshots[entry.sessionIdx].GitMounts = append(snapshots[entry.sessionIdx].GitMounts, entry.staged.Snapshot)
	}
	completed = true
	return nil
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
	return []*contracts.ProjectMountRecord{{MountID: "primary", OriginRootPath: r.WorkspaceRoot, ActiveTargetPath: path, IsWorktree: r.WorktreePath != ""}}, nil
}

func (p *DaemonCorePool) discardArchiveAssets(ctx context.Context, snap *corev1.SessionArchiveSnapshot) {
	if len(snap.GitMounts) == 0 {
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
		if m.IsWorktree {
			if _, err := os.Lstat(m.CapturedTargetPath); errors.Is(err, os.ErrNotExist) {
				m.CurrentWorktreeState = archiveMissing
			}
		}
	}
	if !req.IncludePatches {
		return resp, nil
	}
	resp.CommittedPatches = make(map[string]string)
	resp.UncommittedPatches = make(map[string]string)
	var size int
	for _, m := range snap.GitMounts {
		if req.MountKey != "" && m.MountKey != req.MountKey {
			continue
		}
		committed, dirty, err := workspace.ReadArchivePatches(p.archiveRoot(), req.SessionId, m)
		if err != nil {
			return nil, errorWithReason(codes.FailedPrecondition, "ARCHIVE_PATCH_UNAVAILABLE", fmt.Sprintf("archive patch unavailable: %v", err))
		}
		size += len(committed) + len(dirty)
		if size > 16<<20 {
			return nil, errorWithReason(codes.ResourceExhausted, "ARCHIVE_PATCH_TOO_LARGE", "request archive patches one mount at a time")
		}
		if !utf8.ValidString(committed) || !utf8.ValidString(dirty) {
			return nil, errorWithReason(codes.FailedPrecondition, "ARCHIVE_PATCH_INVALID_UTF8", "archive contains a non-UTF-8 patch")
		}
		resp.CommittedPatches[m.MountKey] = committed
		resp.UncommittedPatches[m.MountKey] = dirty
	}
	if req.MountKey != "" && len(resp.CommittedPatches) == 0 {
		return nil, errorWithReason(codes.NotFound, "ARCHIVE_MOUNT_NOT_FOUND", "unknown archive mount")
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
		return nil, errorWithReason(codes.FailedPrecondition, "ARCHIVE_PARENT_REQUIRED", "only archived parent sessions can release worktrees")
	}
	snap, err := store.GetSessionArchiveSnapshot(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return p.reclaimArchive(ctx, store, rec, snap, req.ForceDiscardSkippedLargeFiles)
}

func (p *DaemonCorePool) reclaimArchive(ctx context.Context, store contracts.SessionArchiveStore, r *contracts.SessionRecord, snap *corev1.SessionArchiveSnapshot, discard bool) (*corev1.ReclaimArchivedWorktreeResponse, error) {
	if p.workspace == nil || snap.ArchivedUnixMs != r.ArchivedUnixMs || snap.FrozenLatestSeq != r.LatestSeq || (r.Pinned && isAutoArchive(ctx)) {
		return nil, errorWithReason(codes.FailedPrecondition, "ARCHIVE_RECLAIM_NOT_ELIGIBLE", "archive not eligible for worktree release")
	}
	var candidates []*corev1.ArchiveGitMountSnapshot
	for _, m := range snap.GitMounts {
		if !m.IsWorktree || m.CurrentWorktreeState != archivePresent {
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
			return nil, errorWithReason(codes.FailedPrecondition, "ARCHIVE_RECLAIM_UNAVAILABLE", "worktree ownership guard unavailable")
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

func (p *DaemonCorePool) verifyRelease(ctx context.Context, r *contracts.SessionRecord, m *corev1.ArchiveGitMountSnapshot, discard bool) error {
	path := m.CapturedTargetPath
	root := filepath.Join(filepath.Dir(m.OriginRootPath), ".verdor-worktrees")
	real, err := filepath.EvalSymlinks(path)
	if err != nil || !sameCleanPath(path, real) || !sameCleanPath(filepath.Dir(real), root) || sameCleanPath(real, m.OriginRootPath) {
		return errorWithReason(codes.FailedPrecondition, "ARCHIVE_WORKTREE_UNMANAGED", "not a managed worktree")
	}
	mounts, err := p.archiveMounts(ctx, r)
	if err != nil {
		return err
	}
	owned := false
	for _, current := range mounts {
		if !sameCleanPath(current.ActiveTargetPath, path) {
			continue
		}
		if current.MountID != m.MountKey || !current.IsWorktree || !sameCleanPath(current.OriginRootPath, m.OriginRootPath) {
			return errorWithReason(codes.FailedPrecondition, "ARCHIVE_MOUNT_CHANGED", "mount ownership changed")
		}
		owned = true
	}
	registered, err := p.store.ListRegisteredRepos(ctx, "")
	if err != nil {
		return mapDomainError(err)
	}
	for _, repo := range registered {
		if repo == nil {
			continue
		}
		if sameCleanPath(repo.OriginRootPath, path) || strings.HasPrefix(filepath.Clean(repo.OriginRootPath), path+string(filepath.Separator)) {
			return errorWithReason(codes.FailedPrecondition, "ARCHIVE_WORKTREE_CONTAINS_REPO", "worktree contains a registered repository")
		}
	}
	candidate := *r
	candidate.WorktreePath = path
	if !owned || !p.canSafelyRemoveSessionWorktree(ctx, r.SessionID, &candidate) {
		return errorWithReason(codes.FailedPrecondition, "ARCHIVE_WORKTREE_SHARED", "worktree is shared or no longer owned")
	}
	if isAutoArchive(ctx) && (m.WasDirty || len(m.SkippedLargeFiles) != 0) {
		return errorWithReason(codes.FailedPrecondition, "ARCHIVE_WORKTREE_DIRTY", "automatic release requires a clean worktree")
	}
	if len(m.SkippedLargeFiles) > 0 && !discard {
		meta := map[string]string{"skipped_count": fmt.Sprintf("%d", len(m.SkippedLargeFiles))}
		if alias := strings.TrimSpace(m.MountAlias); alias != "" {
			meta["mount_alias"] = alias
		}
		return errorWithReason(codes.FailedPrecondition, "ARCHIVE_SKIPPED_FILES_BLOCK_RECLAIM", fmt.Sprintf("files not captured: %s", strings.Join(m.SkippedLargeFiles, ", ")), meta)
	}
	verify := workspace.VerifyArchiveMount
	if discard && !isAutoArchive(ctx) {
		verify = workspace.VerifyArchiveMountDiscardSkipped
	}
	if err := verify(ctx, p.archiveRoot(), r.SessionID, m); err != nil {
		return errorWithReason(codes.FailedPrecondition, "ARCHIVE_VERIFY_FAILED", fmt.Sprintf("worktree or archive changed: %v", err))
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
