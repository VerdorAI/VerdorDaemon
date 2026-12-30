package daemon

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (p *DaemonCorePool) archiveOrphanProjection(ctx context.Context, id string) {
	pm, ok := p.projectManager().(contracts.ProjectProjectionManager)
	if !ok || id == "" {
		return
	}
	_, active, err := p.store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{ProjectID: id, Limit: 1, IncludeSubsessions: true})
	if err != nil || active != 0 {
		return
	}
	if err := pm.ArchiveProjectProjection(ctx, id); err != nil {
		slog.Warn("archive project projection retained", "project_id", id, "error", err)
		return
	}
	p.noticeBus.PublishProjectTopologyChanged(id, "archived", "", "", "", "", "")
}

func isArchiveMountSnapshotUnavailable(m *corev1.ArchiveGitMountSnapshot) bool {
	if m == nil {
		return true
	}
	switch m.CurrentWorktreeState {
	case archiveRemovedNoSnapshot, archiveSnapshotExpired:
		return true
	}
	return m.SnapshotPurgedUnixMs > 0 || strings.TrimSpace(m.PinnedHeadRef) == ""
}

// ==============================
// 导出归档会话恢复入口（design/0042）
// ==============================

// UnarchiveSession 恢复归档时的项目投影与受管工作树，不唤醒引擎或改写会话排序时间。
//
// 遵循 design/0042 §4.2 恢复降级收敛：
//   - 无受管工作树（自由对话 / 仅直挂主仓，含历史旧版 is_worktree == false 挂载）或目录仍在磁盘（PRESENT）时零阻力原位恢复；
//   - REMOVED_WITHOUT_SNAPSHOT / SNAPSHOT_EXPIRED 挂载拒绝 RESTORE_EXACT_SNAPSHOT_WORKTREE（返回 ARCHIVE_SNAPSHOT_EXPIRED），
//     支持 RECREATE_ON_MAIN_WITH_SNAPSHOT（基于最新主分支新建干净工作树）与 ATTACH_MAIN_BRANCH_DIRECTLY。
func (p *DaemonCorePool) UnarchiveSession(ctx context.Context, req *corev1.UnarchiveSessionRequest) (resp *corev1.UnarchiveSessionResponse, err error) {
	id := req.GetSessionId()
	defer func() {
		if err != nil {
			logArchiveFailure("unarchive", id, false, err)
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
	resp = &corev1.UnarchiveSessionResponse{AppliedRecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_KEEP_EXISTING}
	if rec.ArchivedUnixMs == 0 {
		resp.Session = p.buildSessionSummary(ctx, rec, nil)
		return resp, nil
	}
	if rec.ParentSessionID != "" {
		return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveParentRequired), "restore the parent session instead")
	}
	children, err := p.store.ListChildSessions(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	batch := []*contracts.SessionRecord{rec}
	for _, child := range children {
		if child.ArchivedUnixMs != rec.ArchivedUnixMs {
			continue
		}
		done, err := p.archiveGate.enter(child.SessionID, true)
		if err != nil {
			return nil, err
		}
		defer done()
		batch = append(batch, child)
	}
	// 先准备所有新目录，在恢复成功之前不触碰任何现有分支或投影。
	projects := map[string]map[string]string{}
	recovered := map[string]string{}
	for _, r := range batch {
		if err := p.closeArchiveActor(ctx, r.SessionID); err != nil {
			return nil, err
		}
		snap, err := store.GetSessionArchiveSnapshot(ctx, r.SessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if r.ProjectID != "" && projects[r.ProjectID] == nil {
			projects[r.ProjectID] = make(map[string]string)
		}
		changed := false
		for _, m := range snap.GitMounts {
			// 历史旧版与当前直挂主仓（is_worktree == false）一律跳过，绝不触碰目录或执行重置。
			if m == nil || !m.IsWorktree {
				continue
			}
			if info, err := os.Lstat(m.CapturedTargetPath); err == nil {
				if !info.IsDir() || m.CurrentWorktreeState != archivePresent {
					return nil, status.Error(codes.FailedPrecondition, "worktree path was replaced")
				}
				if _, _, err := workspace.RestoreArchiveMount(ctx, p.archiveRoot(), r.SessionID, m, respKeepExisting, ""); err != nil {
					return nil, status.Errorf(codes.FailedPrecondition, "invalid worktree: %v", err)
				}
				continue
			} else if !errors.Is(err, os.ErrNotExist) {
				return nil, mapDomainError(err)
			}
			mode := req.RecoveryMode
			if mode == corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_UNSPECIFIED {
				mode = corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT
			}
			if mode == respKeepExisting {
				return nil, errorWithReason(codes.FailedPrecondition, "WORKTREE_MISSING", "original worktree is missing; select a recovery mode")
			}
			if mode == corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE && isArchiveMountSnapshotUnavailable(m) {
				return nil, errorWithReason(
					codes.FailedPrecondition,
					string(contracts.ReasonArchiveSnapshotExpired),
					"archive snapshot is expired or unavailable; exact snapshot restore is not possible",
				)
			}
			path := recovered[m.CapturedTargetPath]
			if path == "" {
				target, conflicts, err := workspace.RestoreArchiveMount(ctx, p.archiveRoot(), r.SessionID, m, mode, req.TargetBranch)
				if err != nil {
					var ce *contracts.CodedError
					if errors.As(err, &ce) {
						return nil, mapDomainError(err)
					}
					return nil, status.Errorf(codes.FailedPrecondition, "restore %s failed (retained path %q): %v", m.MountKey, target, err)
				}
				path = target
				recovered[m.CapturedTargetPath] = path
				resp.ConflictFiles = append(resp.ConflictFiles, conflicts...)
			}
			if r.ProjectID != "" {
				projects[r.ProjectID][m.MountKey] = path
			}
			if sameCleanPath(r.WorktreePath, m.CapturedTargetPath) {
				r.WorktreePath = path
				r.WorktreeBranch = ""
				if sameCleanPath(path, m.OriginRootPath) {
					r.WorktreePath = ""
				} else if p.workspace != nil {
					trees, err := p.workspace.ListWorktrees(ctx, m.OriginRootPath)
					if err != nil {
						return nil, mapDomainError(err)
					}
					for _, tree := range trees {
						if sameCleanPath(tree.Path, path) {
							r.WorktreeBranch = tree.Branch
							break
						}
					}
				}
				if r.ProjectID == "" {
					r.EffectiveCWD = path
				}
			}
			if resp.RecoveredWorktreePath == "" {
				resp.RecoveredWorktreePath = path
			}
			if p.editDiff != nil {
				if mode == corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_ATTACH_MAIN_BRANCH_DIRECTLY || (m.IsWorktree && sameCleanPath(path, m.OriginRootPath)) {
					_ = p.editDiff.SettleSessionRepo(ctx, r.SessionID, m.CapturedTargetPath, m.OriginRootPath)
				} else if path != "" && !sameCleanPath(m.CapturedTargetPath, path) {
					_ = p.editDiff.MigrateSessionRepoRoot(ctx, r.SessionID, m.CapturedTargetPath, path)
				}
			}
			resp.AppliedRecoveryMode = mode
			changed = true
		}
		if changed {
			if err := p.retireArchiveCheckpoints(ctx, r.SessionID); err != nil {
				return nil, err
			}
			r.UndoCount = 0
			r.RedoCount = 0
			r.RedoStackJSON = "[]"
			if err := p.store.UpdateSessionMeta(ctx, r); err != nil {
				return nil, mapDomainError(err)
			}
		}
	}
	for projectID, targets := range projects {
		pm, ok := p.projectManager().(contracts.ProjectProjectionManager)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "project recovery unavailable")
		}
		if err := pm.RestoreProjectProjection(ctx, projectID, targets); err != nil {
			return nil, mapDomainError(err)
		}
	}
	if len(recovered) > 0 {
		label := "已恢复归档工作区"
		if len(resp.ConflictFiles) > 0 {
			label += "，请处理合并冲突：" + strings.Join(resp.ConflictFiles, ", ")
		}
		if err := p.store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{DeltaID: uuid.NewString(), SessionID: id, Category: "project", Op: "add", TargetKey: "archive:" + id, DisplayLabel: label, CreatedUnixMs: time.Now().UnixMilli()}); err != nil {
			return nil, mapDomainError(err)
		}
	}
	if err := store.UnarchiveSession(ctx, id); err != nil {
		return nil, mapDomainError(err)
	}
	p.invalidateUnarchivedTopLevelCount()
	for projectID := range projects {
		p.noticeBus.PublishProjectTopologyChanged(projectID, "unarchived", "", "", "", "", "")
	}
	for _, r := range batch {
		p.archiveNotice(r, "unarchived")
		p.ScheduleEditDiffReconcileSession(r.SessionID, 0)
	}
	current, err := p.store.GetSession(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	resp.Session = p.buildSessionSummary(ctx, current, nil)
	return resp, nil
}

// ==============================
// 私有恢复模式常量
// ==============================

const respKeepExisting = corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_KEEP_EXISTING
