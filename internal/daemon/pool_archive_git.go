package daemon

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	archivePresent = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT
	archiveMissing = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED
)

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

// captureArchive 只按数据库中的实际挂载取快照，永不接受客户端传入的工作区路径。
func (p *DaemonCorePool) captureArchive(ctx context.Context, r *contracts.SessionRecord, snap *corev1.SessionArchiveSnapshot) error {
	// 消息总数、轮次与末轮摘要由存储层在写事务中聚合，避免逐页解码附件。
	mounts, err := p.archiveMounts(ctx, r)
	if err != nil {
		return err
	}
	for _, m := range mounts {
		root := p.archiveRoot()
		if root == "" {
			return status.Error(codes.FailedPrecondition, "daemon archive directory unavailable")
		}
		gitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		frozen, err := workspace.CaptureArchiveMount(gitCtx, root, r.SessionID, m.MountID, m.OriginRootPath, m.ActiveTargetPath)
		cancel()
		if err != nil {
			return status.Errorf(codes.FailedPrecondition, "cannot snapshot %s: %v", m.MountAlias, err)
		}
		if frozen != nil {
			frozen.RepoId = m.RepoID
			frozen.MountAlias = m.MountAlias
			snap.GitMounts = append(snap.GitMounts, frozen)
		}
	}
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
			return nil, status.Errorf(codes.FailedPrecondition, "archive patch unavailable: %v", err)
		}
		size += len(committed) + len(dirty)
		if size > 16<<20 {
			return nil, status.Error(codes.ResourceExhausted, "request archive patches one mount at a time")
		}
		if !utf8.ValidString(committed) || !utf8.ValidString(dirty) {
			return nil, status.Error(codes.FailedPrecondition, "archive contains a non-UTF-8 patch")
		}
		resp.CommittedPatches[m.MountKey] = committed
		resp.UncommittedPatches[m.MountKey] = dirty
	}
	if req.MountKey != "" && len(resp.CommittedPatches) == 0 {
		return nil, status.Error(codes.NotFound, "unknown archive mount")
	}
	return resp, nil
}

// ReclaimArchivedWorktree 只接受会话 ID，不提供按任意路径删除目录的能力。
func (p *DaemonCorePool) ReclaimArchivedWorktree(ctx context.Context, req *corev1.ReclaimArchivedWorktreeRequest) (*corev1.ReclaimArchivedWorktreeResponse, error) {
	store, err := p.archives(req.GetSessionId())
	if err != nil {
		return nil, err
	}
	leave, err := p.archiveGate.enter(req.SessionId, true)
	if err != nil {
		return nil, err
	}
	defer leave()
	rec, err := p.store.GetSession(ctx, req.SessionId)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if rec.ArchivedUnixMs == 0 || rec.ParentSessionID != "" {
		return nil, status.Error(codes.FailedPrecondition, "only archived parent sessions can release worktrees")
	}
	snap, err := store.GetSessionArchiveSnapshot(ctx, req.SessionId)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return p.reclaimArchive(ctx, store, rec, snap, req.ForceDiscardSkippedLargeFiles)
}

func (p *DaemonCorePool) reclaimArchive(ctx context.Context, store contracts.SessionArchiveStore, r *contracts.SessionRecord, snap *corev1.SessionArchiveSnapshot, discard bool) (*corev1.ReclaimArchivedWorktreeResponse, error) {
	if p.workspace == nil || snap.ArchivedUnixMs != r.ArchivedUnixMs || snap.FrozenLatestSeq != r.LatestSeq || (r.Pinned && isAutoArchive(ctx)) {
		return nil, status.Error(codes.FailedPrecondition, "archive not eligible for worktree release")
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
			return nil, status.Error(codes.FailedPrecondition, "worktree ownership guard unavailable")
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
		return status.Error(codes.FailedPrecondition, "not a managed worktree")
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
			return status.Error(codes.FailedPrecondition, "mount ownership changed")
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
			return status.Error(codes.FailedPrecondition, "worktree contains a registered repository")
		}
	}
	candidate := *r
	candidate.WorktreePath = path
	if !owned || !p.canSafelyRemoveSessionWorktree(ctx, r.SessionID, &candidate) {
		return status.Error(codes.FailedPrecondition, "worktree is shared or no longer owned")
	}
	if isAutoArchive(ctx) && (m.WasDirty || len(m.SkippedLargeFiles) != 0) {
		return status.Error(codes.FailedPrecondition, "automatic release requires a clean worktree")
	}
	if len(m.SkippedLargeFiles) > 0 && !discard {
		return status.Errorf(codes.FailedPrecondition, "files not captured: %s", strings.Join(m.SkippedLargeFiles, ", "))
	}
	verify := workspace.VerifyArchiveMount
	if discard && !isAutoArchive(ctx) {
		verify = workspace.VerifyArchiveMountDiscardSkipped
	}
	if err := verify(ctx, p.archiveRoot(), r.SessionID, m); err != nil {
		return status.Errorf(codes.FailedPrecondition, "worktree or archive changed: %v", err)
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
