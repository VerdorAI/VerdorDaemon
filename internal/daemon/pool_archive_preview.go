package daemon

import (
	"context"
	"errors"
	"strings"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const archivePreviewConcurrency = 4

// ==============================
// 四阶段只读归档风险预检（design/0042）
// ==============================

// PreviewArchiveSession 对单条或批量顶层会话执行零副作用的四阶段只读归档风险预检。
//
// 约束：
//   - 不占 sessionArchiveGate 独占锁、不中止运行中回合、不写 SQLite、不写磁盘或 Git Ref；
//   - 单条请求目标不存在返回 NOT_FOUND、子会话返回 ARCHIVE_PARENT_REQUIRED；
//   - 批量请求自动去重保序并跳过不存在/已删/子会话项，仅保留有效顶层会话条目。
func (p *DaemonCorePool) PreviewArchiveSession(ctx context.Context, req *corev1.PreviewArchiveSessionRequest) (*corev1.PreviewArchiveSessionResponse, error) {
	if _, ok := p.store.(contracts.SessionArchiveStore); !ok {
		return nil, status.Error(codes.Unimplemented, "session archives unavailable")
	}

	ids := dedupeArchivePreviewIDs(req.GetSessionIds())
	if len(ids) == 0 {
		return nil, status.Error(codes.InvalidArgument, "session_ids is required")
	}

	retentionDays := p.resolveArchiveSnapshotRetentionDays(ctx)
	registeredRepos, regErr := p.store.ListRegisteredRepos(ctx, "")
	isSingle := len(ids) == 1

	results := make([]*corev1.ArchiveSessionPreviewItem, len(ids))
	errs := make([]error, len(ids))

	workers := min(archivePreviewConcurrency, len(ids))
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for i, sid := range ids {
		wg.Add(1)
		go func(idx int, sessionID string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs[idx] = mapDomainError(ctx.Err())
				return
			}
			item, err := p.previewArchiveSingleSession(ctx, sessionID, isSingle, registeredRepos, regErr)
			results[idx] = item
			errs[idx] = err
		}(i, sid)
	}
	wg.Wait()

	if isSingle {
		if errs[0] != nil {
			return nil, errs[0]
		}
		if results[0] == nil {
			return nil, mapDomainError(contracts.ErrNotFound)
		}
		return &corev1.PreviewArchiveSessionResponse{
			Items:                 []*corev1.ArchiveSessionPreviewItem{results[0]},
			SnapshotRetentionDays: retentionDays,
		}, nil
	}

	if ctx.Err() != nil {
		return nil, mapDomainError(ctx.Err())
	}
	items := make([]*corev1.ArchiveSessionPreviewItem, 0, len(ids))
	for i, item := range results {
		if errs[i] != nil {
			if errors.Is(errs[i], context.Canceled) || errors.Is(errs[i], context.DeadlineExceeded) {
				return nil, mapDomainError(errs[i])
			}
			continue
		}
		if item != nil {
			items = append(items, item)
		}
	}
	return &corev1.PreviewArchiveSessionResponse{
		Items:                 items,
		SnapshotRetentionDays: retentionDays,
	}, nil
}

// ==============================
// 单会话四阶段只读评估与风险分级辅助
// ==============================

func dedupeArchivePreviewIDs(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		id := strings.TrimSpace(s)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func (p *DaemonCorePool) previewArchiveSingleSession(
	ctx context.Context,
	sessionID string,
	isSingle bool,
	registeredRepos []*contracts.RegisteredRepoRecord,
	regErr error,
) (*corev1.ArchiveSessionPreviewItem, error) {
	if ctx.Err() != nil {
		return nil, mapDomainError(ctx.Err())
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) && !isSingle {
			return nil, nil
		}
		return nil, mapDomainError(err)
	}
	if rec.ParentSessionID != "" || rec.SubSessionDepth > 0 {
		if !isSingle {
			return nil, nil
		}
		return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveParentRequired), "archive the parent session instead")
	}

	item := &corev1.ArchiveSessionPreviewItem{
		SessionId:       rec.SessionID,
		Title:           rec.Title,
		Pinned:          rec.Pinned,
		AlreadyArchived: rec.ArchivedUnixMs != 0,
		HighestRisk:     corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE,
	}
	if rec.ArchivedUnixMs != 0 {
		return item, nil
	}

	children, err := p.store.ListChildSessions(ctx, rec.SessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	batch := make([]*contracts.SessionRecord, 0, 1+len(children))
	batch = append(batch, rec)
	for _, child := range children {
		if child != nil && child.ArchivedUnixMs == 0 {
			batch = append(batch, child)
		}
	}
	item.TotalSubsessionCount = uint32(len(batch) - 1)

	// 阶段 1 · 对话与队列状态（运行态、活跃子会话、待审批、待发投递队列）。
	p.populateArchivePreviewStage1(ctx, batch, item)

	// 阶段 2 · 运行时与后台任务（TASK_SCOPE_SESSION 后台任务与受控内置浏览器）。
	p.populateArchivePreviewStage2(ctx, batch, item)

	// 阶段 3、阶段 4 & 阶段 5 · 三路分流：远端临时克隆（temp_clone）、受管工作树（is_worktree）与直挂主项目提醒（design/0105 §2.6）。
	mounts, err := p.archiveMounts(ctx, rec)
	if err == nil {
		for _, m := range mounts {
			if m == nil {
				continue
			}
			if m.IsTempClone() {
				item.TempCloneMounts = append(item.TempCloneMounts, p.buildArchiveTempClonePreview(ctx, rec.ProjectID, m))
				continue
			}
			if !m.IsWorktree {
				// 主项目直挂仓仅做 3s 只读探测提醒，绝不阻断归档。
				item.MainRepos = append(item.MainRepos, buildArchiveMainRepoNotice(ctx, m))
				continue
			}
			// 受管工作树只读就绪度探测与四道安全红线评估。
			wt := p.buildArchiveWorktreePreview(ctx, rec, m, registeredRepos, regErr)
			item.Worktrees = append(item.Worktrees, wt)
		}
	}

	// 汇总最高风险等级：DANGER > WARNING > NOTICE > SAFE。
	item.HighestRisk = computeArchivePreviewHighestRisk(item)
	return item, nil
}

func (p *DaemonCorePool) populateArchivePreviewStage1(
	ctx context.Context,
	batch []*contracts.SessionRecord,
	item *corev1.ArchiveSessionPreviewItem,
) {
	if len(batch) == 0 {
		return
	}
	parent := batch[0]
	if p.isSessionActivelyRunning(parent) {
		item.IsRunning = true
	}

	deliveryStore, hasDeliveryStore := p.store.(contracts.DeliveryStore)
	for i, r := range batch {
		if r == nil {
			continue
		}
		var pendingApprovals int
		if approvals, err := p.store.ListPendingApprovals(ctx, r.SessionID); err == nil {
			pendingApprovals = len(approvals)
			item.PendingApprovalCount += uint32(pendingApprovals)
		}
		if i > 0 {
			if p.isSessionActivelyRunning(r) ||
				r.SubSessionState == contracts.SubSessionStateRunning ||
				r.SubSessionState == contracts.SubSessionStateWaitingApproval ||
				pendingApprovals > 0 {
				item.ActiveSubsessionCount++
			}
		}

		var pendingDeliveries uint32
		if hasDeliveryStore {
			if rows, err := deliveryStore.ListDeliveries(ctx, r.SessionID); err == nil {
				for _, row := range rows {
					if row.State == "pending" || row.State == "dispatching" {
						pendingDeliveries++
					}
				}
			}
		}
		if a := p.liveActor(r.SessionID); a != nil {
			if memQueued := a.queuedTurnCount.Load(); memQueued > 0 {
				pendingDeliveries += uint32(memQueued)
			}
		}
		item.PendingDeliveryCount += pendingDeliveries
	}
}

func (p *DaemonCorePool) populateArchivePreviewStage2(
	ctx context.Context,
	batch []*contracts.SessionRecord,
	item *corev1.ArchiveSessionPreviewItem,
) {
	bb := p.BrowserBackend()
	bgSink := p.backgroundSink()
	for _, r := range batch {
		if r == nil {
			continue
		}
		if p.background != nil {
			if resp, err := p.background.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
				SessionId: r.SessionID,
				Scope:     corev1.TaskScope_TASK_SCOPE_SESSION,
			}); err == nil && resp != nil {
				item.SessionBackgroundTaskCount += uint32(len(resp.GetTasks()))
			}
		} else if bgSink != nil {
			if tasks, err := bgSink.ListSessionTasks(ctx, r.SessionID, false, false); err == nil {
				for _, t := range tasks {
					if t != nil && t.GetScope() == corev1.TaskScope_TASK_SCOPE_SESSION && background.IsTaskStatusActive(t.GetStatus()) {
						item.SessionBackgroundTaskCount++
					}
				}
			}
		}
		if !item.HasBrowserSession && bb != nil {
			if st := bb.Status(ctx, r.SessionID); len(st.SessionTabs) > 0 {
				item.HasBrowserSession = true
			}
		}
	}
}

func (p *DaemonCorePool) inspectTempCloneForArchive(
	ctx context.Context,
	projectID string,
	m *contracts.ProjectMountRecord,
) *contracts.TempCloneInspectResult {
	fallback := &contracts.TempCloneInspectResult{
		MountID:           m.MountID,
		RemoteURL:         m.RemoteURL,
		ActiveBranch:      m.ActiveWorktreeBranch,
		InspectFailed:     true,
		HasUnsavedChanges: true,
	}
	if tcm, ok := p.projectManager().(contracts.TempCloneAndWorktreeManager); ok && projectID != "" {
		res, err := tcm.InspectTempCloneMount(ctx, projectID, m.MountID)
		if err == nil && res != nil {
			return res
		}
		return fallback
	}
	if wsOps, ok := p.workspace.(contracts.TempCloneWorkspaceOps); ok && wsOps != nil && strings.TrimSpace(m.ActiveTargetPath) != "" {
		res, err := wsOps.InspectTempClone(ctx, m.ActiveTargetPath)
		if err == nil && res != nil {
			res.MountID = m.MountID
			if res.RemoteURL == "" {
				res.RemoteURL = m.RemoteURL
			}
			return res
		}
	}
	return fallback
}

func (p *DaemonCorePool) buildArchiveTempClonePreview(
	ctx context.Context,
	projectID string,
	m *contracts.ProjectMountRecord,
) *corev1.ArchiveTempClonePreview {
	inspect := p.inspectTempCloneForArchive(ctx, projectID, m)
	activeBranch := strings.TrimSpace(inspect.ActiveBranch)
	if activeBranch == "" {
		activeBranch = strings.TrimSpace(m.ActiveWorktreeBranch)
	}
	remoteURL := strings.TrimSpace(inspect.RemoteURL)
	if remoteURL == "" {
		remoteURL = strings.TrimSpace(m.RemoteURL)
	}

	riskLevel := corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE
	recommendedAction := corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_CLEANUP_IF_CLEAN
	if inspect.InspectFailed || inspect.HasUnsavedChanges {
		riskLevel = corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_DANGER
		recommendedAction = corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_KEEP_DIRECTORY
	}

	return &corev1.ArchiveTempClonePreview{
		MountId:             m.MountID,
		MountAlias:          archiveMountLabel(m),
		RemoteUrl:           remoteURL,
		CloneRef:            m.CloneRef,
		CloneDepth:          m.CloneDepth,
		ActiveBranch:        activeBranch,
		HeadCommitSha:       inspect.HeadCommitSHA,
		DirtyFileCount:      inspect.DirtyFileCount,
		UnpushedCommitCount: inspect.UnpushedCommitCount,
		StashCount:          inspect.StashCount,
		InspectFailed:       inspect.InspectFailed,
		HasUnsavedChanges:   inspect.HasUnsavedChanges,
		DiskUsageBytes:      inspect.DiskUsageBytes,
		RiskLevel:           riskLevel,
		RecommendedAction:   recommendedAction,
	}
}

func (p *DaemonCorePool) buildArchiveWorktreePreview(
	ctx context.Context,
	rec *contracts.SessionRecord,
	m *contracts.ProjectMountRecord,
	registeredRepos []*contracts.RegisteredRepoRecord,
	regErr error,
) *corev1.ArchiveWorktreePreview {
	readiness := workspace.InspectWorktreeReadiness(ctx, m.OriginRootPath, m.ActiveTargetPath)

	candidate := *rec
	candidate.WorktreePath = m.ActiveTargetPath
	isShared := !p.isSessionWorktreeUnshared(ctx, rec.SessionID, &candidate)

	canForceRemove := false
	if !readiness.DirMissing && !isShared && regErr == nil {
		if err := verifyWorktreeManagedAndRepoRedLines(m.OriginRootPath, m.ActiveTargetPath, m.IsWorktree, registeredRepos); err == nil {
			canForceRemove = true
		}
	}

	branch := readiness.WorktreeBranch
	if branch == "" {
		branch = strings.TrimSpace(m.ActiveWorktreeBranch)
	}
	if branch == "" && sameCleanPath(rec.WorktreePath, m.ActiveTargetPath) {
		branch = strings.TrimSpace(rec.WorktreeBranch)
	}

	var (
		riskLevel         corev1.ArchiveRiskLevel
		recommendedAction corev1.ArchiveWorktreeAction
	)
	switch {
	case readiness.DirMissing:
		riskLevel = corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE
		recommendedAction = corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE
	case isShared:
		riskLevel = corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE
		recommendedAction = corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE
	case readiness.CanSnapshot:
		if readiness.IsDirty {
			riskLevel = corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE
		} else {
			riskLevel = corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE
		}
		if canForceRemove {
			recommendedAction = corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE
		} else {
			recommendedAction = corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE
		}
	default:
		riskLevel = corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_DANGER
		recommendedAction = corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE
	}

	return &corev1.ArchiveWorktreePreview{
		MountKey:           m.MountID,
		RepoId:             m.RepoID,
		MountAlias:         archiveMountLabel(m),
		OriginRootPath:     m.OriginRootPath,
		WorktreePath:       m.ActiveTargetPath,
		WorktreeBranch:     branch,
		MainBranch:         readiness.MainBranch,
		AheadCount:         readiness.AheadCount,
		BehindCount:        readiness.BehindCount,
		IsDirty:            readiness.IsDirty,
		ChangedFileCount:   readiness.ChangedFileCount,
		UntrackedFileCount: readiness.UntrackedFileCount,
		IsShared:           isShared,
		DirMissing:         readiness.DirMissing,
		CanSnapshot:        readiness.CanSnapshot,
		CanForceRemove:     canForceRemove,
		RiskLevel:          riskLevel,
		RiskReasonCode:     readiness.RiskReasonCode,
		RiskDetail:         readiness.RiskDetail,
		SkippedEntries:     readiness.SkippedEntries,
		RecommendedAction:  recommendedAction,
	}
}

func (p *DaemonCorePool) liveActor(sessionID string) *SessionActor {
	p.mu.RLock()
	a := p.actors[sessionID]
	p.mu.RUnlock()
	return a
}

func (p *DaemonCorePool) isSessionActivelyRunning(r *contracts.SessionRecord) bool {
	if r == nil {
		return false
	}
	if r.ActiveTurnID != "" || r.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING {
		return true
	}
	if a := p.liveActor(r.SessionID); a != nil && a.ActiveTurnID() != "" {
		return true
	}
	return false
}

func computeArchivePreviewHighestRisk(item *corev1.ArchiveSessionPreviewItem) corev1.ArchiveRiskLevel {
	highest := corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE
	if item == nil {
		return highest
	}
	for _, wt := range item.Worktrees {
		if wt != nil {
			highest = maxArchiveRiskLevel(highest, wt.RiskLevel)
		}
	}
	for _, tc := range item.TempCloneMounts {
		if tc != nil {
			highest = maxArchiveRiskLevel(highest, tc.RiskLevel)
		}
	}
	if item.IsRunning || item.ActiveSubsessionCount > 0 || item.PendingApprovalCount > 0 || item.PendingDeliveryCount > 0 {
		highest = maxArchiveRiskLevel(highest, corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_WARNING)
	}
	if item.SessionBackgroundTaskCount > 0 || item.HasBrowserSession {
		highest = maxArchiveRiskLevel(highest, corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_WARNING)
	}
	for _, mr := range item.MainRepos {
		if mr != nil && mr.IsDirty {
			highest = maxArchiveRiskLevel(highest, corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE)
		}
	}
	return highest
}

func maxArchiveRiskLevel(a, b corev1.ArchiveRiskLevel) corev1.ArchiveRiskLevel {
	if archiveRiskRank(b) > archiveRiskRank(a) {
		return b
	}
	return a
}

func archiveRiskRank(level corev1.ArchiveRiskLevel) int {
	switch level {
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_DANGER:
		return 4
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_WARNING:
		return 3
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE:
		return 2
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE:
		return 1
	default:
		return 0
	}
}
