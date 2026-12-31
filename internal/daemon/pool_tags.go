package daemon

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出标签定义与会话元数据管理方法
// ==============================

// ListTagDefinitions 列举全局可复用的会话标签定义列表。
func (p *DaemonCorePool) ListTagDefinitions(ctx context.Context, _ *corev1.ListTagDefinitionsRequest) (*corev1.ListTagDefinitionsResponse, error) {
	if p.store == nil {
		return &corev1.ListTagDefinitionsResponse{}, nil
	}
	defs, err := p.store.ListTagDefinitions(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	out := make([]*corev1.SessionTagDefinition, 0, len(defs))
	for _, d := range defs {
		if d != nil {
			out = append(out, d.ToProto())
		}
	}
	return &corev1.ListTagDefinitionsResponse{Tags: out}, nil
}

// UpsertTagDefinition 创建（tag_id 为空）或编辑（tag_id 非空）一条全局标签定义（同时服务于对话与项目，design/0082）。
func (p *DaemonCorePool) UpsertTagDefinition(ctx context.Context, req *corev1.UpsertTagDefinitionRequest) (*corev1.UpsertTagDefinitionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	isEdit := strings.TrimSpace(req.GetTagId()) != ""
	saved, err := p.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		TagID:      strings.TrimSpace(req.GetTagId()),
		Name:       req.GetName(),
		Icon:       req.GetIcon(),
		ColorToken: req.GetColorToken(),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			Action: "tag_definition_upserted",
		})
		if isEdit && saved.RepoCount > 0 {
			p.noticeBus.PublishRepoLibraryChanged("", "updated")
		}
	}
	return &corev1.UpsertTagDefinitionResponse{Tag: saved.ToProto()}, nil
}

// DeleteTagDefinition 删除全局标签定义并级联清理所有会话与项目绑定，同时广播刷新通知（design/0082）。
func (p *DaemonCorePool) DeleteTagDefinition(ctx context.Context, req *corev1.DeleteTagDefinitionRequest) (*corev1.DeleteTagDefinitionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetTagId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "tag_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	if err := p.store.DeleteTagDefinition(ctx, strings.TrimSpace(req.GetTagId())); err != nil {
		return nil, mapDomainError(err)
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			Action: "tag_definition_deleted",
		})
		p.noticeBus.PublishRepoLibraryChanged("", "updated")
	}
	return &corev1.DeleteTagDefinitionResponse{}, nil
}

// BatchDeleteTagDefinitions 在单事务内批量删除全局标签定义（上限 MaxBatchTagDefs=100），
// 级联清理会话与项目标签绑定、同步刷新受影响项目 tags_json 镜像并广播刷新通知（design/0082）。
func (p *DaemonCorePool) BatchDeleteTagDefinitions(
	ctx context.Context,
	req *corev1.BatchDeleteTagDefinitionsRequest,
) (*corev1.BatchDeleteTagDefinitionsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	res, err := p.store.BatchDeleteTagDefinitions(ctx, req.GetTagIds())
	if err != nil {
		return nil, mapDomainError(err)
	}
	if p.noticeBus != nil && res.DeletedCount > 0 {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			Action: "tag_definitions_changed",
		})
		if res.AffectedRepoCount > 0 {
			p.noticeBus.PublishRepoLibraryChanged("", "updated")
		}
	}
	return &corev1.BatchDeleteTagDefinitionsResponse{
		DeletedCount:         res.DeletedCount,
		AffectedSessionCount: res.AffectedSessionCount,
		AffectedRepoCount:    res.AffectedRepoCount,
	}, nil
}

// MergeTagDefinitions 在单事务内将多个源标签原子合并至目标保留标签（design/0082）：
// 安全迁移会话（含 8 标签满载会话）与项目绑定、删除源标签、同步刷新项目 tags_json 镜像并广播全局刷新通知。
func (p *DaemonCorePool) MergeTagDefinitions(
	ctx context.Context,
	req *corev1.MergeTagDefinitionsRequest,
) (*corev1.MergeTagDefinitionsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	res, err := p.store.MergeTagDefinitions(ctx, req.GetSourceTagIds(), req.GetTargetTagId())
	if err != nil {
		return nil, mapDomainError(err)
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			Action: "tag_definitions_changed",
		})
		if res.AffectedRepoCount > 0 {
			p.noticeBus.PublishRepoLibraryChanged("", "updated")
		}
	}
	return &corev1.MergeTagDefinitionsResponse{
		TargetTag:            res.TargetTag.ToProto(),
		MergedTagCount:       res.MergedSourceCount,
		AffectedSessionCount: res.AffectedSessionCount,
		AffectedRepoCount:    res.AffectedRepoCount,
	}, nil
}

// BatchUpdateSessionTags 批量为多条对话追加或移除全局标签（上限 MaxBatchTargets=200，design/0082）。
// 跳过不存在、已归档或正在归档/删除生命周期中的会话；单会话触及 MaxSessionTags（8）上限时跳过追加并计数；
// 对每条发生净变更的会话同步写入 session_context_deltas，并在移除 AI 标注或撤回 AI 移除时遵循 design/0067 静默后续自动改标。
func (p *DaemonCorePool) BatchUpdateSessionTags(
	ctx context.Context,
	req *corev1.BatchUpdateSessionTagsRequest,
) (*corev1.BatchUpdateSessionTagsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}

	uniqueSessions := utility.UniqueTrimmed(req.GetSessionIds()...)
	if len(uniqueSessions) == 0 {
		return nil, status.Error(codes.InvalidArgument, "session_ids is required")
	}
	if len(uniqueSessions) > contracts.MaxBatchTargets {
		return nil, status.Errorf(codes.InvalidArgument, "session_ids exceeds maximum batch size of %d", contracts.MaxBatchTargets)
	}

	// 对每条目标会话尝试获取非独占归档门禁，防止与在途归档/删除生命周期并发交错。
	eligibleSessions := make([]string, 0, len(uniqueSessions))
	leaves := make([]func(), 0, len(uniqueSessions))
	var gateSkipped uint32
	for _, sid := range uniqueSessions {
		leave, gErr := p.archiveGate.enter(sid, false)
		if gErr != nil {
			gateSkipped++
			continue
		}
		leaves = append(leaves, leave)
		eligibleSessions = append(eligibleSessions, sid)
	}
	defer func() {
		for _, leave := range leaves {
			leave()
		}
	}()

	if len(eligibleSessions) == 0 {
		for _, tid := range utility.UniqueTrimmed(req.GetAddTagIds()...) {
			if _, err := p.store.GetTagDefinition(ctx, tid); err != nil {
				return nil, mapDomainError(err)
			}
		}
		return &corev1.BatchUpdateSessionTagsResponse{
			SkippedArchivedCount: gateSkipped,
		}, nil
	}

	res, err := p.store.BatchUpdateSessionTags(ctx, eligibleSessions, req.GetAddTagIds(), req.GetRemoveTagIds())
	if err != nil {
		return nil, mapDomainError(err)
	}

	for _, ch := range res.Changes {
		if ch == nil {
			continue
		}
		if err := p.applySessionTagDeltaAndAutoTagGuard(ctx, ch.SessionID, ch.Added, ch.Removed); err != nil {
			return nil, mapDomainError(err)
		}
	}

	if p.noticeBus != nil && res.UpdatedCount > 0 {
		// 小批次逐会话推送 tags_updated；大批次收敛为单条广播防止撑爆 256 槽订阅者通道。
		if len(res.Changes) <= 16 {
			for _, ch := range res.Changes {
				if ch == nil {
					continue
				}
				p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
					SessionId: ch.SessionID,
					Action:    "tags_updated",
				})
			}
		} else {
			p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				Action: "tags_updated",
			})
		}
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			Action: "tag_definitions_changed",
		})
	}

	return &corev1.BatchUpdateSessionTagsResponse{
		UpdatedCount:         res.UpdatedCount,
		SkippedArchivedCount: res.SkippedArchivedCount + gateSkipped,
		SkippedLimitCount:    res.SkippedLimitCount,
	}, nil
}

// UpdateSessionMetadata 一站式更新会话的标题、置顶状态、已读位点、多选关联项目与标签绑定。
//
// 行为约束：
//   - title / pinned / last_read_seq 变更绝不写入上下文变更队列；
//   - update_tags 与 update_mounted_repos 产生的实际净差异经 [contracts.Store.RecordContextDelta] 入队（带同轮反向抵消）；
//   - 当 update_mounted_repos=true 且 repo_ids 为空数组时，卸载全部仓库切回无项目自由对话；
//   - 落盘后同步内存活跃 [SessionActor]、发布全局变更通知并返回完整 [corev1.SessionSummary]。
func (p *DaemonCorePool) UpdateSessionMetadata(ctx context.Context, req *corev1.UpdateSessionMetadataRequest) (*corev1.UpdateSessionMetadataResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())

	leave, err := p.archiveGate.enter(sessionID, false)
	if err != nil {
		return nil, err
	}
	defer leave()
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, mapSessionLookupError(ctx, sessionID, err)
	}
	if rec.ArchivedUnixMs != 0 {
		return nil, archivedSessionReadOnlyError(ctx, "archived session is read-only")
	}

	var basicUpd contracts.SessionBasicMetadataUpdate
	effectiveTitle := rec.Title
	if req.Title != nil {
		trimmedTitle := strings.TrimSpace(req.GetTitle())
		if trimmedTitle == "" {
			return nil, status.Error(codes.InvalidArgument, "title cannot be empty")
		}
		userRenamed := true
		basicUpd.Title = &trimmedTitle
		basicUpd.UserRenamed = &userRenamed
		effectiveTitle = trimmedTitle
	}
	if req.Pinned != nil {
		pinned := req.GetPinned()
		basicUpd.Pinned = &pinned
	}
	if req.LastReadSeq != nil {
		seq := req.GetLastReadSeq()
		basicUpd.LastReadSeq = &seq
	}

	// 1. 多选关联项目更新（先于标签与基础字段写盘，避免无效路径导致半更新）。
	var (
		latestProjDetails *contracts.ProjectDetails
		projectDeltas     []*contracts.ContextDeltaRecord
		projectChanged    bool
		newProjectID      = rec.ProjectID
	)
	if req.GetUpdateMountedRepos() {
		projRes, pErr := p.syncSessionMountedRepos(ctx, rec, effectiveTitle, utility.UniqueTrimmed(req.GetRepoIds()...))
		if pErr != nil {
			return nil, pErr
		}
		latestProjDetails = projRes.details
		projectDeltas = projRes.deltas
		projectChanged = projRes.changed
		newProjectID = projRes.projectID
		if projRes.projectIDChanged {
			pid := projRes.projectID
			basicUpd.ProjectID = &pid
		}
		if projRes.workspaceRootChanged {
			ws := projRes.workspaceRoot
			basicUpd.WorkspaceRoot = &ws
		}
		if projRes.effectiveCWDChanged {
			cwd := projRes.effectiveCWD
			basicUpd.EffectiveCWD = &cwd
		}
	}

	// 2. 标签绑定集合更新，并将净新增/净移除写入上下文变更队列。
	if req.GetUpdateTags() {
		addedTags, removedTags, _, tErr := p.store.ReplaceUserSessionTags(ctx, sessionID, req.GetTagIds())
		if tErr != nil {
			return nil, mapDomainError(tErr)
		}
		if err := p.applySessionTagDeltaAndAutoTagGuard(ctx, sessionID, addedTags, removedTags); err != nil {
			return nil, mapDomainError(err)
		}
	}

	// 3. 记录项目关联净差异 delta。
	for _, d := range projectDeltas {
		if err := p.store.RecordContextDelta(ctx, d); err != nil {
			return nil, mapDomainError(err)
		}
	}

	// 4. 持久化会话基础元数据变更。
	if basicUpd.Title != nil || basicUpd.Pinned != nil || basicUpd.LastReadSeq != nil ||
		basicUpd.ProjectID != nil || basicUpd.WorkspaceRoot != nil || basicUpd.EffectiveCWD != nil {
		if err := p.store.UpdateSessionBasicMetadata(ctx, sessionID, basicUpd); err != nil {
			return nil, mapDomainError(err)
		}
	}

	// 4.5 当会话标题更新时，若该会话独占其绑定的虚拟项目，则同步刷新 projects.display_name 与 .verdor-project.json。
	if basicUpd.Title != nil && strings.TrimSpace(newProjectID) != "" {
		if renamedDetails, ok := syncOwnedProjectDisplayName(
			ctx,
			p.store,
			p.projectManager(),
			p.noticeBus,
			sessionID,
			newProjectID,
			*basicUpd.Title,
		); ok && latestProjDetails == nil && renamedDetails != nil {
			latestProjDetails = renamedDetails
		}
	}

	// 5. 同步内存活跃 Actor 镜像与沙盒白名单。
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		if basicUpd.Title != nil {
			actor.MarkUserTitleUpdated(*basicUpd.Title)
		}
		if req.GetUpdateMountedRepos() {
			actor.SyncProjectState(newProjectID, latestProjDetails)
		}
	}

	// 若关联项目拓扑发生变化，同步刷新会话 Skill 投影并广播拓扑变更。
	if projectChanged {
		projDir := ""
		wsRoot := ""
		layoutMode := ""
		if latestProjDetails != nil && latestProjDetails.Project != nil {
			projDir = latestProjDetails.Project.ProjectionDir
			layoutMode = latestProjDetails.Project.LayoutMode
			if primary := primaryActiveMount(latestProjDetails.Mounts); primary != nil {
				wsRoot = primary.OriginRootPath
			}
		}
		p.prepareSessionSkills(ctx, sessionID, newProjectID, wsRoot, projDir)
		if p.noticeBus != nil && newProjectID != "" {
			p.noticeBus.PublishProjectTopologyChanged(newProjectID, "mounts_updated", "", "", "", "", layoutMode)
		}
	}

	onlyLastReadSeqUpdated := req.Title == nil &&
		req.Pinned == nil &&
		!req.GetUpdateMountedRepos() &&
		!req.GetUpdateTags() &&
		req.LastReadSeq != nil

	latestRec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	summary := p.buildSessionSummaryWithOpts(ctx, latestRec, sessionSummaryBuildOpts{
		preloadedProject: latestProjDetails,
		fastListMode:     onlyLastReadSeqUpdated,
	})

	if p.noticeBus != nil {
		// 仅推进 last_read_seq 时使用轻量专用 action，避免客户端把它当全量元数据变更触发 ListSessions 回声风暴。
		action := "metadata_updated"
		if onlyLastReadSeqUpdated {
			action = "read_seq_updated"
		}
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  sessionID,
			Action:     action,
			Title:      summary.GetTitle(),
			TurnStatus: summary.GetTurnStatus(),
			LatestSeq:  summary.GetLatestSeq(),
		})
	}
	return &corev1.UpdateSessionMetadataResponse{Session: summary}, nil
}

// ResolveSessionTagMeta 解析指定会话当前使用的模型 ID，供 `verdor_manage_session_tags` 填充 tagged_by_model。
func (p *DaemonCorePool) ResolveSessionTagMeta(ctx context.Context, sessionID string) (string, error) {
	if p == nil || p.store == nil {
		return "", nil
	}
	rec, err := p.store.GetSession(ctx, strings.TrimSpace(sessionID))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(rec.ModelID), nil
}

// NotifySessionTagsChanged 在 AI 通过内建 MCP 工具修改会话标签后向全局总线广播刷新通知。
func (p *DaemonCorePool) NotifySessionTagsChanged(ctx context.Context, sessionID string) {
	if p == nil || p.noticeBus == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	notice := &corev1.SessionChangedNotice{
		SessionId: sid,
		Action:    "tags_updated",
	}
	if p.store != nil {
		if rec, err := p.store.GetSession(ctx, sid); err == nil && rec != nil {
			notice.Title = rec.Title
			notice.TurnStatus = rec.TurnStatus
			notice.LatestSeq = rec.LatestSeq
		}
	}
	p.noticeBus.PublishSessionChanged(notice)
}

// ==============================
// 导出前置上下文变更提示格式化助手
// ==============================

// FormatContextDeltaPrefix 按固定维度顺序（project -> tag -> file -> skill）将未消费上下文变更列表
// 组装为紧凑自然语言中文前缀（上限 12 条，超出合并为「其余 N 项变更」）。
// 当 deltas 为空时返回空字符串。
func FormatContextDeltaPrefix(deltas []*contracts.ContextDeltaRecord) string {
	if len(deltas) == 0 {
		return ""
	}
	ordered := make([]*contracts.ContextDeltaRecord, 0, len(deltas))
	for _, d := range deltas {
		if d != nil {
			ordered = append(ordered, d)
		}
	}
	if len(ordered) == 0 {
		return ""
	}

	sort.SliceStable(ordered, func(i, j int) bool {
		pi := contextDeltaCategoryOrder(ordered[i].Category)
		pj := contextDeltaCategoryOrder(ordered[j].Category)
		if pi != pj {
			return pi < pj
		}
		return ordered[i].CreatedUnixMs < ordered[j].CreatedUnixMs
	})

	limit := len(ordered)
	overflow := 0
	if limit > contracts.MaxContextDeltaInjectEntries {
		overflow = limit - contracts.MaxContextDeltaInjectEntries
		limit = contracts.MaxContextDeltaInjectEntries
	}

	parts := make([]string, 0, limit+1)
	for i := 0; i < limit; i++ {
		if phrase := formatSingleContextDelta(ordered[i]); phrase != "" {
			parts = append(parts, phrase)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	if overflow > 0 {
		parts = append(parts, fmt.Sprintf("其余 %d 项变更", overflow))
	}
	return "【本轮上下文变更：用户" + strings.Join(parts, "、") + "】"
}

// ==============================
// 私有项目挂载差异同步、标签变更守卫与文案辅助
// ==============================

// applySessionTagDeltaAndAutoTagGuard 将用户触发的标签净增删写入 session_context_deltas，
// 并在移除 AI 标注或撤回 AI 移除后遵循 design/0067 静默该会话后续自动改标。
func (p *DaemonCorePool) applySessionTagDeltaAndAutoTagGuard(
	ctx context.Context,
	sessionID string,
	addedTags []*contracts.SessionTagBindingRecord,
	removedTags []*contracts.SessionTagBindingRecord,
) error {
	for _, b := range addedTags {
		if b == nil {
			continue
		}
		if err := p.store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
			SessionID:    sessionID,
			Category:     contracts.ContextDeltaCategoryTag,
			Op:           contracts.ContextDeltaOpAdd,
			TargetKey:    b.TagID,
			DisplayLabel: b.Name,
		}); err != nil {
			return err
		}
	}
	removedAITag := false
	for _, b := range removedTags {
		if b == nil {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(b.Origin), contracts.TagOriginAI) {
			removedAITag = true
		}
		if err := p.store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
			SessionID:    sessionID,
			Category:     contracts.ContextDeltaCategoryTag,
			Op:           contracts.ContextDeltaOpRemove,
			TargetKey:    b.TagID,
			DisplayLabel: b.Name,
		}); err != nil {
			return err
		}
	}
	restoredAIRemovedTag := false
	if !removedAITag && len(addedTags) > 0 {
		if snap, sErr := p.store.GetSnapshotData(ctx, sessionID, 0); sErr == nil && snap != nil && snap.Recap != nil {
			removedByAI := make(map[string]struct{})
			for _, ch := range snap.Recap.GetAppliedTagChanges() {
				if ch != nil && strings.EqualFold(strings.TrimSpace(ch.GetAction()), "remove") {
					removedByAI[strings.TrimSpace(ch.GetTagId())] = struct{}{}
				}
			}
			for _, b := range addedTags {
				if b != nil {
					if _, hit := removedByAI[strings.TrimSpace(b.TagID)]; hit {
						restoredAIRemovedTag = true
						break
					}
				}
			}
		}
	}
	if removedAITag || restoredAIRemovedTag {
		// 用户手动移除 AI 标签或撤回 AI 移除操作后，静默该会话后续自动改标（design/0067）。
		if enhStore, ok := p.store.(contracts.SessionPlatformEnhancementStore); ok {
			if err := enhStore.SetSessionAutoTagState(ctx, sessionID, 2); err != nil {
				return err
			}
		}
		p.autoTagger.cancel(sessionID)
	}
	return nil
}

// syncOwnedProjectDisplayName 在会话独占其关联虚拟项目时，将最新会话标题同步写回
// projects.display_name 与投影目录 .verdor-project.json，并广播 project_topology_changed(renamed)。
// 若多个会话共享同一虚拟项目（例如 Fork 分叉或旧版单仓兼容项目），保持共享项目原名不被单会话覆盖。
func syncOwnedProjectDisplayName(
	ctx context.Context,
	store contracts.Store,
	pm contracts.ProjectManager,
	noticeBus *NoticeBus,
	sessionID string,
	projectID string,
	newTitle string,
) (*contracts.ProjectDetails, bool) {
	sid := strings.TrimSpace(sessionID)
	pid := strings.TrimSpace(projectID)
	title := strings.TrimSpace(newTitle)
	if sid == "" || pid == "" || title == "" || store == nil || pm == nil {
		return nil, false
	}

	existing, err := pm.GetProject(ctx, pid)
	if err != nil || existing == nil || existing.Project == nil || existing.Project.ArchivedUnixMs != 0 {
		return nil, false
	}
	if strings.TrimSpace(existing.Project.DisplayName) == title {
		return nil, false
	}

	peers, _, err := store.ListSessionsByProject(ctx, pid, 0, 0)
	if err != nil {
		return nil, false
	}
	for _, peer := range peers {
		if peer != nil && strings.TrimSpace(peer.SessionID) != sid {
			return nil, false
		}
	}

	details, err := pm.RenameProject(ctx, pid, title)
	if err != nil {
		return nil, false
	}
	if noticeBus != nil {
		layoutMode := existing.Project.LayoutMode
		if details != nil && details.Project != nil && details.Project.LayoutMode != "" {
			layoutMode = details.Project.LayoutMode
		}
		noticeBus.PublishProjectTopologyChanged(pid, "renamed", "", "", "", "", layoutMode)
	}
	return details, true
}

type mountedReposSyncResult struct {
	details              *contracts.ProjectDetails
	deltas               []*contracts.ContextDeltaRecord
	changed              bool
	projectID            string
	projectIDChanged     bool
	workspaceRoot        string
	workspaceRootChanged bool
	effectiveCWD         string
	effectiveCWDChanged  bool
}

func (p *DaemonCorePool) syncSessionMountedRepos(
	ctx context.Context,
	rec *contracts.SessionRecord,
	effectiveTitle string,
	desiredRepoIDs []string,
) (mountedReposSyncResult, error) {
	var res mountedReposSyncResult
	res.projectID = rec.ProjectID

	pm := p.projectManager()
	if pm == nil {
		if len(desiredRepoIDs) > 0 {
			return res, status.Error(codes.FailedPrecondition, "project manager unavailable")
		}
		if rec.ProjectID != "" || rec.WorkspaceRoot != "" {
			res.projectID = ""
			res.projectIDChanged = rec.ProjectID != ""
			res.workspaceRoot = ""
			res.workspaceRootChanged = rec.WorkspaceRoot != ""
			res.changed = true
			if rec.WorkspaceRoot != "" {
				res.deltas = append(res.deltas, &contracts.ContextDeltaRecord{
					SessionID:    rec.SessionID,
					Category:     contracts.ContextDeltaCategoryProject,
					Op:           contracts.ContextDeltaOpRemove,
					TargetKey:    rec.WorkspaceRoot,
					DisplayLabel: filepath.Base(rec.WorkspaceRoot),
				})
			}
		}
		return res, nil
	}

	// 读取项目库登记表以解析可读名称。
	repoDisplayByID := make(map[string]string)
	if repos, rErr := pm.ListRegisteredRepos(ctx, ""); rErr == nil {
		for _, r := range repos {
			if r != nil && r.RepoID != "" {
				name := strings.TrimSpace(r.DisplayName)
				if name == "" {
					name = filepath.Base(r.OriginRootPath)
				}
				repoDisplayByID[r.RepoID] = name
			}
		}
	}

	// 收集变更前已挂载仓库集合。
	type repoEntry struct {
		key   string
		label string
	}
	beforeByKey := make(map[string]repoEntry)
	var beforeOrder []string
	var curDetails *contracts.ProjectDetails
	if rec.ProjectID != "" {
		if d, derr := pm.GetProject(ctx, rec.ProjectID); derr == nil && d != nil {
			curDetails = d
			for _, m := range d.Mounts {
				if m == nil || m.Status == contracts.MountStatusDetached || m.IsTempClone() {
					continue
				}
				key := strings.TrimSpace(m.RepoID)
				if key == "" {
					key = m.MountID
				}
				label := repoDisplayByID[key]
				if label == "" {
					label = strings.TrimSpace(m.MountAlias)
				}
				if label == "" && m.OriginRootPath != "" {
					label = filepath.Base(m.OriginRootPath)
				}
				if _, dup := beforeByKey[key]; !dup {
					beforeByKey[key] = repoEntry{key: key, label: label}
					beforeOrder = append(beforeOrder, key)
				}
			}
		}
	}

	desiredSet := make(map[string]struct{}, len(desiredRepoIDs))
	for _, rid := range desiredRepoIDs {
		desiredSet[rid] = struct{}{}
	}

	// 检查当前挂载集合是否已经与 desiredRepoIDs 完全一致。
	alreadyEqual := len(beforeByKey) == len(desiredSet)
	if alreadyEqual {
		for rid := range desiredSet {
			if _, ok := beforeByKey[rid]; !ok {
				alreadyEqual = false
				break
			}
		}
	}
	if alreadyEqual {
		res.details = curDetails
		return res, nil
	}

	// 若尚未绑定虚拟项目，或当前虚拟项目被多个会话共享，则新建独立虚拟项目避免误影响其他会话。
	needsNewProject := rec.ProjectID == "" || curDetails == nil
	if !needsNewProject && p.store != nil {
		if peers, _, pErr := p.store.ListSessionsByProject(ctx, rec.ProjectID, 0, 0); pErr == nil {
			for _, peer := range peers {
				if peer != nil && peer.SessionID != rec.SessionID {
					needsNewProject = true
					break
				}
			}
		}
	}

	if needsNewProject {
		created, cErr := pm.CreateProject(ctx, effectiveTitle, append([]string(nil), desiredRepoIDs...))
		if cErr != nil {
			return res, mapDomainError(cErr)
		}
		res.details = created
		if created != nil && created.Project != nil {
			res.projectID = created.Project.ProjectID
			res.projectIDChanged = res.projectID != rec.ProjectID
			res.effectiveCWD = created.Project.ProjectionDir
			res.effectiveCWDChanged = res.effectiveCWD != rec.EffectiveCWD
		}
	} else {
		// 独占项目：先新增缺失挂载（校验目标目录存在），再卸载取消勾选的挂载。
		latest := curDetails
		for _, rid := range desiredRepoIDs {
			if _, exists := beforeByKey[rid]; exists {
				continue
			}
			d, _, aErr := pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
				ProjectID: rec.ProjectID,
				RepoID:    rid,
			})
			if aErr != nil {
				return res, mapDomainError(aErr)
			}
			latest = d
		}
		if curDetails != nil {
			for _, m := range curDetails.Mounts {
				if m == nil || m.Status == contracts.MountStatusDetached || m.IsTempClone() {
					continue
				}
				if m.RepoID != "" {
					if _, keep := desiredSet[m.RepoID]; keep {
						continue
					}
				}
				d, dErr := pm.DetachProjectMount(ctx, rec.ProjectID, m.MountID, true)
				if dErr != nil {
					return res, mapDomainError(dErr)
				}
				latest = d
			}
		}
		res.details = latest
	}

	// 同步主工作区根目录字段（0 挂载切回自由对话时清空 workspace_root）。
	nextWS := ""
	if res.details != nil {
		if primary := primaryActiveMount(res.details.Mounts); primary != nil {
			nextWS = primary.OriginRootPath
		}
	}
	res.workspaceRoot = nextWS
	res.workspaceRootChanged = nextWS != rec.WorkspaceRoot
	res.changed = true

	// 根据前后差异生成项目维度上下文变更记录。
	for _, rid := range desiredRepoIDs {
		if _, existed := beforeByKey[rid]; existed {
			continue
		}
		label := repoDisplayByID[rid]
		if label == "" && res.details != nil {
			for _, m := range res.details.Mounts {
				if m != nil && m.RepoID == rid && m.Status != contracts.MountStatusDetached {
					label = strings.TrimSpace(m.MountAlias)
					if label == "" {
						label = filepath.Base(m.OriginRootPath)
					}
					break
				}
			}
		}
		if label == "" {
			label = rid
		}
		res.deltas = append(res.deltas, &contracts.ContextDeltaRecord{
			SessionID:    rec.SessionID,
			Category:     contracts.ContextDeltaCategoryProject,
			Op:           contracts.ContextDeltaOpAdd,
			TargetKey:    rid,
			DisplayLabel: label,
		})
	}
	for _, key := range beforeOrder {
		if _, keep := desiredSet[key]; keep {
			continue
		}
		entry := beforeByKey[key]
		res.deltas = append(res.deltas, &contracts.ContextDeltaRecord{
			SessionID:    rec.SessionID,
			Category:     contracts.ContextDeltaCategoryProject,
			Op:           contracts.ContextDeltaOpRemove,
			TargetKey:    entry.key,
			DisplayLabel: entry.label,
		})
	}

	return res, nil
}

func contextDeltaCategoryOrder(category string) int {
	switch strings.ToLower(strings.TrimSpace(category)) {
	case contracts.ContextDeltaCategoryProject:
		return 0
	case contracts.ContextDeltaCategoryTag:
		return 1
	case contracts.ContextDeltaCategoryFile:
		return 2
	case contracts.ContextDeltaCategorySkill:
		return 3
	case contracts.ContextDeltaCategoryWorkspace:
		return 4
	case contracts.ContextDeltaCategorySubSession:
		return 5
	default:
		return 6
	}
}

func formatSingleContextDelta(d *contracts.ContextDeltaRecord) string {
	if d == nil {
		return ""
	}
	label := strings.TrimSpace(d.DisplayLabel)
	if label == "" {
		label = strings.TrimSpace(d.TargetKey)
	}
	if label == "" {
		return ""
	}
	cat := strings.ToLower(strings.TrimSpace(d.Category))
	op := strings.ToLower(strings.TrimSpace(d.Op))
	switch cat {
	case contracts.ContextDeltaCategoryProject:
		if op == contracts.ContextDeltaOpRemove {
			return fmt.Sprintf("移除了项目「%s」", label)
		}
		return fmt.Sprintf("关联了项目「%s」", label)
	case contracts.ContextDeltaCategoryTag:
		if op == contracts.ContextDeltaOpRemove {
			return fmt.Sprintf("移除了标签「%s」", label)
		}
		return fmt.Sprintf("添加了标签「%s」", label)
	case contracts.ContextDeltaCategoryFile:
		if op == contracts.ContextDeltaOpRemove {
			return fmt.Sprintf("移除了文件「%s」", label)
		}
		return fmt.Sprintf("附加了文件「%s」", label)
	case contracts.ContextDeltaCategorySkill:
		if op == contracts.ContextDeltaOpRemove {
			return fmt.Sprintf("停用了技能「%s」", label)
		}
		return fmt.Sprintf("启用了技能「%s」", label)
	case contracts.ContextDeltaCategoryWorkspace:
		if op == contracts.ContextDeltaOpRemove {
			return ""
		}
		return label
	case contracts.ContextDeltaCategorySubSession:
		if op == contracts.ContextDeltaOpRemove {
			return ""
		}
		return label
	default:
		return ""
	}
}
