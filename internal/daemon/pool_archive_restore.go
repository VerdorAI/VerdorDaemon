package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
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
	var parentSnap *corev1.SessionArchiveSnapshot
	for _, r := range batch {
		if err := p.closeArchiveActor(ctx, r.SessionID); err != nil {
			return nil, err
		}
		snap, err := store.GetSessionArchiveSnapshot(ctx, r.SessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if r.SessionID == id {
			parentSnap = snap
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
	restoredProjects := make([]string, 0, len(projects))
	for projectID, targets := range projects {
		pm, ok := p.projectManager().(contracts.ProjectProjectionManager)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "project recovery unavailable")
		}
		if err := pm.RestoreProjectProjection(ctx, projectID, targets); err != nil {
			return nil, mapDomainError(err)
		}
		restoredProjects = append(restoredProjects, projectID)
	}

	// 当调用方勾选 reclone_temp_clones 且归档快照中存在已清理的 temp_clone 挂载时，
	// 按快照元数据重建实体临时克隆（先尝试精确 HeadCommitSha，不可达时降级 CloneRef / ActiveBranch / 默认分支，design/0105 §2.6）。
	var (
		recloneOutcomes []reclonedTempCloneOutcome
		rollbackReclone func()
	)
	rollbackUnarchiveSideEffects := func() {
		if rollbackReclone != nil {
			rollbackReclone()
		}
		if len(restoredProjects) > 0 {
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if projMgr, ok := p.projectManager().(contracts.ProjectProjectionManager); ok {
				for _, pid := range restoredProjects {
					_ = projMgr.ArchiveProjectProjection(rollbackCtx, pid)
				}
			}
		}
	}

	if req.GetRecloneTempClones() && rec.ProjectID != "" && parentSnap != nil {
		var recloneErr error
		recloneOutcomes, rollbackReclone, recloneErr = p.recloneArchivedTempClones(ctx, rec.ProjectID, parentSnap.GetTempCloneMounts())
		if recloneErr != nil {
			rollbackUnarchiveSideEffects()
			return nil, recloneErr
		}
	}

	if len(recovered) > 0 || len(recloneOutcomes) > 0 {
		label := formatUnarchiveContextDeltaLabel(len(recovered) > 0, recloneOutcomes, resp.ConflictFiles)
		if err := p.store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{DeltaID: uuid.NewString(), SessionID: id, Category: "project", Op: "add", TargetKey: "archive:" + id, DisplayLabel: label, CreatedUnixMs: time.Now().UnixMilli()}); err != nil {
			rollbackUnarchiveSideEffects()
			return nil, mapDomainError(err)
		}
	}
	if err := store.UnarchiveSession(ctx, id); err != nil {
		rollbackUnarchiveSideEffects()
		return nil, mapDomainError(err)
	}
	p.invalidateUnarchivedTopLevelCount()
	if p.noticeBus != nil {
		for projectID := range projects {
			p.noticeBus.PublishProjectTopologyChanged(projectID, "unarchived", "", "", "", "", "")
		}
		if rec.ProjectID != "" {
			for _, oc := range recloneOutcomes {
				if oc.Reused || oc.Mount == nil {
					continue
				}
				p.noticeBus.PublishProjectTopologyChangedWithMeta(
					rec.ProjectID,
					contracts.MountRevisionActionAttachTempClone,
					oc.Mount.MountID,
					oc.Mount.MountAlias,
					oc.Mount.ActiveTargetPath,
					oc.Mount.ActiveWorktreeBranch,
					oc.LayoutMode,
					false,
					contracts.MountKindTempClone,
					oc.Mount.RemoteURL,
				)
			}
		}
	}
	for _, r := range batch {
		p.archiveNotice(r, "unarchived")
		p.ScheduleEditDiffReconcileSession(r.SessionID, 0)
	}
	p.SyncWorktreeDiscovery(context.Background())
	current, err := p.store.GetSession(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	resp.Session = p.buildSessionSummary(ctx, current, nil)
	return resp, nil
}

type reclonedTempCloneOutcome struct {
	Mount        *contracts.ProjectMountRecord
	LayoutMode   string
	MountAlias   string
	RequestedSHA string
	ActualSHA    string
	AppliedRef   string
	FellBack     bool
	Reused       bool
}

func formatUnarchiveContextDeltaLabel(hasRecoveredWorktree bool, outcomes []reclonedTempCloneOutcome, conflictFiles []string) string {
	label := "已恢复归档工作区"
	if !hasRecoveredWorktree && len(outcomes) > 0 {
		label = "已重新克隆归档时清理的临时远端仓库"
	}
	var fallbackAliases []string
	for _, oc := range outcomes {
		if !oc.FellBack {
			continue
		}
		alias := strings.TrimSpace(oc.MountAlias)
		if alias == "" && oc.Mount != nil {
			alias = strings.TrimSpace(oc.Mount.MountAlias)
		}
		if alias == "" {
			alias = "临时仓库"
		}
		fallbackAliases = append(fallbackAliases, alias)
	}
	if len(fallbackAliases) > 0 {
		formatted := "「" + strings.Join(fallbackAliases, "」、「") + "」"
		label += fmt.Sprintf("（其中%s归档时的原提交已不在远端，已恢复至最新可用版本）", formatted)
	}
	if len(conflictFiles) > 0 {
		label += "，请处理合并冲突：" + strings.Join(conflictFiles, ", ")
	}
	return label
}

// recloneArchivedTempClones 在解档会话时按归档快照元数据重克已清理的 temp_clone 挂载；
// 入口先检查同别名同远端活跃挂载实现幂等复用，优先尝试精确 HeadCommitSha，远端不可达时依次降级
// CloneRef、ActiveBranch 与远端默认分支；不在内部提前广播拓扑，由调用方在 UnarchiveSession 提交后统一广播，
// 并在后续落库失败时经返回的 rollbackFn 逆序回滚本轮新建项。
func (p *DaemonCorePool) recloneArchivedTempClones(
	ctx context.Context,
	projectID string,
	snaps []*corev1.ArchiveTempCloneSnapshot,
) ([]reclonedTempCloneOutcome, func(), error) {
	var targets []*corev1.ArchiveTempCloneSnapshot
	for _, tc := range snaps {
		if tc == nil || !tc.GetDirectoryCleaned() || strings.TrimSpace(tc.GetRemoteUrl()) == "" {
			continue
		}
		targets = append(targets, tc)
	}
	if len(targets) == 0 {
		return nil, nil, nil
	}
	tcm, ok := p.projectManager().(contracts.TempCloneAndWorktreeManager)
	if !ok {
		return nil, nil, status.Error(codes.Unimplemented, "temp clone reclone unavailable")
	}

	var (
		existingMounts []*contracts.ProjectMountRecord
		existingLayout string
	)
	if pm := p.projectManager(); pm != nil {
		if projDetails, gErr := pm.GetProject(ctx, projectID); gErr == nil && projDetails != nil {
			existingMounts = projDetails.Mounts
			if projDetails.Project != nil {
				existingLayout = projDetails.Project.LayoutMode
			}
		}
	}

	var (
		createdMountIDs []string
		outcomes        = make([]reclonedTempCloneOutcome, 0, len(targets))
		rollbackOnce    sync.Once
	)
	rollbackCreated := func() {
		rollbackOnce.Do(func() {
			if len(createdMountIDs) == 0 {
				return
			}
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancel()
			for i := len(createdMountIDs) - 1; i >= 0; i-- {
				_, _ = tcm.DetachProjectMountWithOptions(cleanCtx, projectID, createdMountIDs[i], true, true)
			}
		})
	}

	for _, tc := range targets {
		wantAlias := strings.TrimSpace(tc.GetMountAlias())
		wantRemote := strings.TrimSpace(tc.GetRemoteUrl())

		var reused *contracts.ProjectMountRecord
		for _, em := range existingMounts {
			if em == nil || em.Status == contracts.MountStatusDetached || !em.IsTempClone() {
				continue
			}
			if wantAlias != "" && strings.TrimSpace(em.MountAlias) == wantAlias && strings.TrimSpace(em.RemoteURL) == wantRemote {
				cp := *em
				reused = &cp
				break
			}
		}
		if reused != nil {
			outcomes = append(outcomes, reclonedTempCloneOutcome{
				Mount:        reused,
				LayoutMode:   existingLayout,
				MountAlias:   reused.MountAlias,
				RequestedSHA: strings.TrimSpace(tc.GetHeadCommitSha()),
				Reused:       true,
			})
			continue
		}

		fullClone := tc.GetCloneDepth() == 0
		depth := tc.GetCloneDepth()

		candidateRefs := buildTempCloneRecloneCandidateRefs(tc)
		var (
			attachedRes *contracts.AttachTempCloneMountResult
			appliedRef  string
			lastErr     error
		)
		for idx, ref := range candidateRefs {
			if ctx != nil && ctx.Err() != nil {
				rollbackCreated()
				return nil, nil, rpcerr.ToStatus(ctx, ctx.Err())
			}
			res, err := tcm.AttachTempCloneMount(ctx, contracts.AttachTempCloneMountInput{
				ProjectID: projectID,
				Spec: contracts.TempCloneSpec{
					RemoteURL:  wantRemote,
					CloneRef:   ref,
					Depth:      depth,
					FullClone:  fullClone,
					MountAlias: wantAlias,
				},
				OnProgress: func(ev contracts.TempCloneProgressEvent) {
					if p.noticeBus != nil {
						p.noticeBus.PublishTempCloneProgress(tempCloneProgressEventToProto(ev))
					}
				},
			})
			if err == nil && res != nil {
				attachedRes = res
				appliedRef = ref
				if idx > 0 {
					slog.Info("unarchive temp_clone reclone succeeded with fallback ref",
						"project_id", projectID,
						"mount_alias", tc.GetMountAlias(),
						"requested_sha", tc.GetHeadCommitSha(),
						"applied_ref", ref,
					)
				}
				break
			}
			lastErr = err
		}
		if attachedRes == nil {
			rollbackCreated()
			return nil, nil, rpcerr.ToStatus(ctx, lastErr)
		}

		requestedSHA := strings.TrimSpace(tc.GetHeadCommitSha())
		actualSHA := strings.TrimSpace(attachedRes.HeadCommitSHA)
		fellBack := requestedSHA != "" && !strings.EqualFold(actualSHA, requestedSHA)
		layoutMode := ""
		if attachedRes.Project != nil && attachedRes.Project.Project != nil {
			layoutMode = attachedRes.Project.Project.LayoutMode
		}
		if attachedRes.Mount != nil {
			createdMountIDs = append(createdMountIDs, attachedRes.Mount.MountID)
		}
		outcomes = append(outcomes, reclonedTempCloneOutcome{
			Mount:        attachedRes.Mount,
			LayoutMode:   layoutMode,
			MountAlias:   wantAlias,
			RequestedSHA: requestedSHA,
			ActualSHA:    actualSHA,
			AppliedRef:   appliedRef,
			FellBack:     fellBack,
			Reused:       false,
		})
	}
	return outcomes, rollbackCreated, nil
}

func buildTempCloneRecloneCandidateRefs(tc *corev1.ArchiveTempCloneSnapshot) []string {
	var refs []string
	seen := make(map[string]struct{}, 4)
	add := func(v string) {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return
		}
		if _, dup := seen[trimmed]; dup {
			return
		}
		seen[trimmed] = struct{}{}
		refs = append(refs, trimmed)
	}
	add(tc.GetHeadCommitSha())
	add(tc.GetCloneRef())
	add(tc.GetActiveBranch())
	// 末尾保底空串，表示退回远端默认分支。
	refs = append(refs, "")
	return refs
}

// ==============================
// 私有恢复模式常量
// ==============================

const respKeepExisting = corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_KEEP_EXISTING
