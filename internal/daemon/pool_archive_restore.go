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

// UnarchiveSession 恢复归档时的项目投影，不唤醒引擎或改写会话排序时间。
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
		return nil, errorWithReason(codes.FailedPrecondition, "ARCHIVE_PARENT_REQUIRED", "restore the parent session instead")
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
			if !m.IsWorktree {
				continue
			}
			if info, err := os.Lstat(m.CapturedTargetPath); err == nil {
				if !info.IsDir() || m.CurrentWorktreeState == archiveMissing {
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
			path := recovered[m.CapturedTargetPath]
			if path == "" {
				target, conflicts, err := workspace.RestoreArchiveMount(ctx, p.archiveRoot(), r.SessionID, m, mode, req.TargetBranch)
				if err != nil {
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
	for projectID := range projects {
		p.noticeBus.PublishProjectTopologyChanged(projectID, "unarchived", "", "", "", "", "")
	}
	for _, r := range batch {
		p.archiveNotice(r, "unarchived")
	}
	current, err := p.store.GetSession(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	resp.Session = p.buildSessionSummary(ctx, current, nil)
	return resp, nil
}

const respKeepExisting = corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_KEEP_EXISTING
