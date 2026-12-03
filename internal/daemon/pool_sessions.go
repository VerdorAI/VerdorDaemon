package daemon

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 会话生命周期、快照与路由方法
// ==============================

// CreateSession 校验或创建虚拟项目空间（当注入 [contracts.ProjectManager] 时支持复用 project_id、
// 勾选 repo_ids、0 挂载空沙盒或兼容旧 workspace_root 自动包装）、解析全局指令快照、
// 打开底层 [contracts.HarnessSession]、持久化会话记录并启动对应的 [SessionActor]。
//
// 当 req 为 nil 时返回 [codes.InvalidArgument]；当请求自动创建 Worktree 而工作区管理器未配置时返回
// [codes.FailedPrecondition]；若池已关闭则返回 [codes.Unavailable] 并回滚关闭新建的 Actor。
func (p *DaemonCorePool) CreateSession(ctx context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	harnessKind := req.GetHarnessKind()
	if harnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		harnessKind = corev1.HarnessKind_HARNESS_KIND_BAMBOO
	}

	pm := p.projectManager()
	var (
		projectID     string
		projectionDir string
		projDetails   *contracts.ProjectDetails
		wsRoot        string
		effectiveCWD  string
		wtPath        string
		wtBranch      string
		reposSummary  string
		sandboxPaths  []string
	)

	if pm != nil {
		reqProjectID := strings.TrimSpace(req.GetProjectId())
		reqRepoIDs := req.GetRepoIds()
		reqWSRoot := strings.TrimSpace(req.GetWorkspaceRoot())

		switch {
		case reqProjectID != "":
			details, err := pm.GetProject(ctx, reqProjectID)
			if err != nil {
				return nil, mapDomainError(err)
			}
			projDetails = details

		case len(reqRepoIDs) > 0 || (reqWSRoot == "" && reqProjectID == ""):
			// 三者全空时创建 0 挂载空沙盒（layout_mode = 'empty'），绝不退回 os.Getwd()。
			details, err := pm.CreateProject(ctx, strings.TrimSpace(req.GetTitle()), append([]string(nil), reqRepoIDs...))
			if err != nil {
				return nil, mapDomainError(err)
			}
			projDetails = details

		default:
			// 旧客户端仅传 workspace_root：先按原规则校验根与 Worktree，再兼容包装为单挂载虚拟项目。
			resolvedRoot, err := p.resolveLegacyWorkspaceRoot(ctx, reqWSRoot)
			if err != nil {
				return nil, err
			}
			wtPath, wtBranch, _, err = p.resolveLegacyWorktree(ctx, resolvedRoot, req)
			if err != nil {
				return nil, err
			}
			details, err := pm.EnsureLegacyWorkspaceProject(ctx, resolvedRoot, wtPath, wtBranch)
			if err != nil {
				return nil, mapDomainError(err)
			}
			projDetails = details
		}

		if projDetails == nil || projDetails.Project == nil {
			return nil, status.Error(codes.Internal, "project manager returned nil project details")
		}
		projectID = projDetails.Project.ProjectID
		projectionDir = projDetails.Project.ProjectionDir
		effectiveCWD = projectionDir
		if primary := primaryActiveMount(projDetails.Mounts); primary != nil {
			wsRoot = primary.OriginRootPath
			if wtPath == "" && primary.IsWorktree {
				wtPath = primary.ActiveTargetPath
				wtBranch = primary.ActiveWorktreeBranch
			}
		} else {
			wsRoot = ""
		}
		sandboxPaths = collectSandboxAllowedPaths(projDetails)
		reposSummary, _ = pm.BuildRegisteredReposSummary(ctx)
	} else {
		// 老单测或未启用 ProjectManager 场景：严格保持原单仓逻辑 100% 兼容。
		rawWS := req.GetWorkspaceRoot()
		if rawWS == "" {
			rawWS, _ = os.Getwd()
		}
		resolvedRoot, err := p.resolveLegacyWorkspaceRoot(ctx, rawWS)
		if err != nil {
			return nil, err
		}
		wsRoot = resolvedRoot
		effectiveCWD = wsRoot
		var wtCWD string
		wtPath, wtBranch, wtCWD, err = p.resolveLegacyWorktree(ctx, wsRoot, req)
		if err != nil {
			return nil, err
		}
		if wtCWD != "" {
			effectiveCWD = wtCWD
		}
	}

	var instruction contracts.InstructionSnapshot
	if p.config != nil {
		snap, err := p.config.ResolveInstruction(ctx)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if snap != nil {
			instruction = *snap
		}
	} else {
		instruction.Source = corev1.InstructionSource_INSTRUCTION_SOURCE_NONE
	}

	modelProvider := req.GetModelProvider()
	modelID := req.GetModelId()
	if (modelProvider == "" || modelID == "") && p.config != nil {
		if settings, err := p.config.Settings(ctx); err == nil && settings != nil {
			if modelProvider == "" {
				modelProvider = settings.DefaultProvider
			}
			if modelID == "" {
				modelID = settings.DefaultModel
			}
		}
	}

	sessionID := "sess_" + uuid.NewString()
	title := strings.TrimSpace(req.GetTitle())
	if title == "" {
		switch {
		case projDetails != nil && projDetails.Project != nil && strings.TrimSpace(projDetails.Project.DisplayName) != "":
			title = strings.TrimSpace(projDetails.Project.DisplayName)
		case wsRoot != "":
			title = filepath.Base(wsRoot)
		case pm != nil:
			title = "New Chat"
		default:
			title = filepath.Base(effectiveCWD)
		}
	}

	// 建会握手期登记只读上下文，确保外部 ACP 在 session/new 回调 verdor-mcp-bridge tools/list 时可解析尚未落库的会话。
	p.mu.Lock()
	if p.openingSessions == nil {
		p.openingSessions = make(map[string]openingSessionContext)
	}
	p.openingSessions[sessionID] = openingSessionContext{
		projectID:     projectID,
		workspaceRoot: wsRoot,
		projectionDir: projectionDir,
	}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.openingSessions, sessionID)
		p.mu.Unlock()
	}()

	p.prepareSessionSkills(ctx, sessionID, projectID, wsRoot, projectionDir)

	var hSess contracts.HarnessSession
	var caps *corev1.HarnessCapabilities
	var extSessionID string
	var mcpSpec *contracts.MCPBridgeSpec
	if p.harnesses != nil {
		isolationMode := p.resolveHarnessIsolationMode(ctx, harnessKind)
		var bridgeErr error
		mcpSpec, bridgeErr = p.issueMCPBridgeForSession(sessionID)
		if bridgeErr != nil {
			p.cleanupSessionRuntime(ctx, sessionID, projectID, projectionDir)
			return nil, mapDomainError(bridgeErr)
		}

		pluginTools, pluginRT := p.composeSessionTools(ctx, wsRoot, pm)
		var err error
		hSess, err = p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
			SessionID:              sessionID,
			ProjectID:              projectID,
			WorkspaceRoot:          wsRoot,
			EffectiveCWD:           effectiveCWD,
			HarnessKind:            harnessKind,
			ModelProvider:          modelProvider,
			ModelID:                modelID,
			Instruction:            instruction,
			RegisteredReposSummary: reposSummary,
			SandboxAllowedPaths:    sandboxPaths,
			HarnessOptions:         req.GetHarnessOptions(),
			PluginTools:            pluginTools,
			PluginRuntime:          pluginRT,
			IsolationMode:          isolationMode,
			MCPBridge:              mcpSpec,
		})
		if err != nil {
			p.cleanupSessionRuntime(ctx, sessionID, projectID, projectionDir)
			return nil, mapDomainError(err)
		}
		caps = hSess.Capabilities()
		extSessionID = hSess.ExternalSessionID()
	} else {
		// 即使未挂载真实 Harness（如单测场景），若已配置 MCPBridge 也照常签发会话令牌。
		var bridgeErr error
		mcpSpec, bridgeErr = p.issueMCPBridgeForSession(sessionID)
		if bridgeErr != nil {
			p.cleanupSessionRuntime(ctx, sessionID, projectID, projectionDir)
			return nil, mapDomainError(bridgeErr)
		}
		_ = mcpSpec
	}

	nowMs := currentUnixMs()
	rec := &contracts.SessionRecord{
		SessionID:           sessionID,
		ProjectID:           projectID,
		Title:               title,
		WorkspaceRoot:       wsRoot,
		EffectiveCWD:        effectiveCWD,
		WorktreePath:        wtPath,
		WorktreeBranch:      wtBranch,
		HarnessKind:         harnessKind,
		HarnessCapabilities: caps,
		ExternalSessionID:   extSessionID,
		Instruction:         instruction,
		ModelProvider:       modelProvider,
		ModelID:             modelID,
		TurnStatus:          corev1.TurnStatus_TURN_STATUS_UNSPECIFIED,
		CreatedUnixMs:       nowMs,
		UpdatedUnixMs:       nowMs,
	}

	if p.store != nil {
		if err := p.store.CreateSession(ctx, rec); err != nil {
			if hSess != nil {
				_ = hSess.Close(ctx)
			}
			p.cleanupSessionRuntime(ctx, sessionID, projectID, projectionDir)
			return nil, mapDomainError(err)
		}
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:                rec,
		Harness:                hSess,
		Store:                  p.store,
		Approvals:              p.approvals,
		NoticeBus:              p.noticeBus,
		Projects:               pm,
		Skills:                 p.SkillRegistry(),
		ProjectionDir:          projectionDir,
		OnResolveMountApproval: p.resolveExternalToolApproval,
		DaemonEpoch:            p.daemonEpoch,
		HeartbeatInterval:      p.heartbeatInterval,
		SubscriberBufSize:      p.subscriberBufSize,
	})

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = actor.Close(ctx)
		p.cleanupSessionRuntime(ctx, sessionID, projectID, projectionDir)
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	p.actors[sessionID] = actor
	p.mu.Unlock()

	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  sessionID,
			Action:     "created",
			Title:      title,
			TurnStatus: rec.TurnStatus,
			LatestSeq:  rec.LatestSeq,
		})
	}

	return &corev1.CreateSessionResponse{Session: p.buildSessionSummary(ctx, rec, projDetails)}, nil
}

// ListSessions 从持久化存储分页列举已保存会话；当指定 project_id 时按虚拟项目过滤，
// 并借助 [contracts.ProjectManager] 填充会话摘要中的 project_hash 与 mounted_repos。
func (p *DaemonCorePool) ListSessions(ctx context.Context, req *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error) {
	if p.store == nil {
		return &corev1.ListSessionsResponse{}, nil
	}
	var wsRoot, projectID string
	var limit, offset uint32
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
		projectID = strings.TrimSpace(req.GetProjectId())
		limit = req.GetLimit()
		offset = req.GetOffset()
	}

	var (
		recs  []*contracts.SessionRecord
		total uint32
		err   error
	)
	if projectID != "" {
		recs, total, err = p.store.ListSessionsByProject(ctx, projectID, limit, offset)
	} else {
		recs, total, err = p.store.ListSessions(ctx, wsRoot, limit, offset)
	}
	if err != nil {
		return nil, mapDomainError(err)
	}
	summaries := make([]*corev1.SessionSummary, 0, len(recs))
	for _, r := range recs {
		summaries = append(summaries, p.buildSessionSummary(ctx, r, nil))
	}
	return &corev1.ListSessionsResponse{
		Sessions: summaries,
		Total:    total,
	}, nil
}

// GetSessionSnapshot 从持久化存储读取一致的会话元数据、最新序列号、历史消息、待审批记录与近期有序事件帧，
// 并在绑定虚拟项目时自动将虚拟投影路径按消息时间戳还原为原始物理路径。
//
// 当请求或 session_id 为空时返回 [codes.InvalidArgument]；store 为 nil 时返回 [codes.FailedPrecondition]；
// 会话不存在时返回 [codes.NotFound]。
func (p *DaemonCorePool) GetSessionSnapshot(ctx context.Context, req *corev1.GetSessionSnapshotRequest) (*corev1.GetSessionSnapshotResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	snap, err := p.store.GetSnapshotData(ctx, req.GetSessionId(), req.GetRecentEventLimit())
	if err != nil {
		return nil, mapDomainError(err)
	}
	if snap == nil || snap.Session == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", req.GetSessionId())
	}

	pm := p.projectManager()
	var projDetails *contracts.ProjectDetails
	projectionDir := ""
	if pm != nil && snap.Session.ProjectID != "" {
		if d, derr := pm.GetProject(ctx, snap.Session.ProjectID); derr == nil && d != nil {
			projDetails = d
			if d.Project != nil {
				projectionDir = d.Project.ProjectionDir
			}
		}
	}
	if projectionDir == "" && snap.Session.ProjectID != "" {
		projectionDir = snap.Session.EffectiveCWD
	}

	msgs := make([]*corev1.StoredMessage, 0, len(snap.Messages))
	for _, m := range snap.Messages {
		pmMsg := m.ToProto()
		if pm != nil && snap.Session.ProjectID != "" {
			pmMsg = translateStoredMessageForClient(ctx, pm, snap.Session.ProjectID, projectionDir, pmMsg)
		}
		msgs = append(msgs, pmMsg)
	}
	approvals := make([]*corev1.PendingApproval, 0, len(snap.PendingApprovals))
	for _, a := range snap.PendingApprovals {
		pa := a.ToPendingProto()
		if pm != nil && snap.Session.ProjectID != "" && pa != nil {
			pa.InputJson = translateJSONVirtualPaths(ctx, pm, snap.Session.ProjectID, projectionDir, pa.InputJson, pa.CreatedUnixMs)
			pa.Reason = translateFreeTextVirtualPaths(ctx, pm, snap.Session.ProjectID, projectionDir, pa.Reason, pa.CreatedUnixMs)
		}
		approvals = append(approvals, pa)
	}
	recent := make([]*corev1.SessionServerFrame, 0, len(snap.RecentEvents))
	for _, ev := range snap.RecentEvents {
		if f := storedEventToFrame(ev); f != nil {
			if pm != nil && snap.Session.ProjectID != "" {
				f = translateSessionFrameForClient(ctx, pm, snap.Session.ProjectID, projectionDir, f)
			}
			recent = append(recent, f)
		}
	}

	return &corev1.GetSessionSnapshotResponse{
		Session:          p.buildSessionSummary(ctx, snap.Session, projDetails),
		LatestSeq:        snap.LatestSeq,
		Messages:         msgs,
		PendingApprovals: approvals,
		RecentEvents:     recent,
	}, nil
}

// DeleteSession 执行完整的会话删除与级联清理流程：
//
//   - 若请求清理 Worktree，先检查其是否存在未提交变更（未设 ForceDirtyWorktree 时返回 [codes.FailedPrecondition]）；
//   - 分离并关闭对应 [SessionActor] 与底层 Harness 会话，同时清理会话级待审批缓存；
//   - 通过后台管理器仅级联终止 TASK_SCOPE_SESSION 任务组，保留 TASK_SCOPE_WORKSPACE 用户终端；
//   - 按需移除 Git Worktree、删除持久化会话行，并向全局总线发布 deleted 通知。
func (p *DaemonCorePool) DeleteSession(ctx context.Context, req *corev1.DeleteSessionRequest) (*corev1.DeleteSessionResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sessionID := req.GetSessionId()

	var rec *contracts.SessionRecord
	if p.store != nil {
		var err error
		rec, err = p.store.GetSession(ctx, sessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
	}

	// 在销毁会话资源前预检 Worktree 脏状态，避免部分清理后才失败。
	if req.GetCleanupWorktree() && rec != nil && rec.WorktreePath != "" && p.workspace != nil {
		dirty, err := p.workspace.IsDirty(ctx, rec.WorktreePath)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if dirty && !req.GetForceDirtyWorktree() {
			return nil, status.Errorf(codes.FailedPrecondition, "worktree %q has uncommitted changes; pass force_dirty_worktree=true to force removal", rec.WorktreePath)
		}
	}

	// 1. 分离并关闭 SessionActor 及其 HarnessSession。
	p.mu.Lock()
	actor := p.actors[sessionID]
	delete(p.actors, sessionID)
	p.mu.Unlock()

	var projectID, projectionDir string
	if actor != nil {
		projectID = actor.ProjectID()
		projectionDir = actor.currentProjectionDir()
		_ = actor.Close(ctx)
	}
	if rec != nil {
		if projectID == "" {
			projectID = rec.ProjectID
		}
		if projectionDir == "" && projectID != "" {
			projectionDir = rec.EffectiveCWD
		}
	}
	if p.approvals != nil {
		p.approvals.ClearSession(sessionID)
	}
	p.cancelSessionMountApprovals(sessionID)
	p.cancelSessionPluginApprovals(sessionID)
	p.cancelSessionExternalMCPApprovals(sessionID)
	p.cleanupSessionRuntime(ctx, sessionID, projectID, projectionDir)

	// 2. 级联终止 TASK_SCOPE_SESSION 后台任务组（-pgid / Job Object），保留 TASK_SCOPE_WORKSPACE 用户终端。
	var killedTasks uint32
	if p.background != nil {
		n, err := p.background.KillBySession(sessionID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "kill session background tasks: %v", err)
		}
		killedTasks = n
	}

	// 3. 如请求清理则移除关联的 Git Worktree。
	worktreeRemoved := false
	if req.GetCleanupWorktree() && rec != nil && rec.WorktreePath != "" && p.workspace != nil {
		if err := p.workspace.RemoveWorktree(ctx, rec.WorkspaceRoot, rec.WorktreePath, req.GetForceDirtyWorktree()); err != nil {
			return nil, mapDomainError(err)
		}
		worktreeRemoved = true
	}

	// 4. 删除持久化存储中的会话记录。
	if p.store != nil {
		if err := p.store.DeleteSession(ctx, sessionID); err != nil {
			return nil, mapDomainError(err)
		}
	}

	// 5. 向全局订阅者广播会话删除通知。
	if p.noticeBus != nil {
		title := ""
		if rec != nil {
			title = rec.Title
		}
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId: sessionID,
			Action:    "deleted",
			Title:     title,
		})
	}

	return &corev1.DeleteSessionResponse{
		Deleted:         true,
		WorktreeRemoved: worktreeRemoved,
		KilledTaskCount: killedTasks,
	}, nil
}

// WatchSession 附着到活跃的或按需懒加载恢复的 [SessionActor] 上订阅会话实时事件流。
func (p *DaemonCorePool) WatchSession(req *corev1.WatchSessionRequest, stream corev1.SessionService_WatchSessionServer) error {
	if req == nil || req.GetSessionId() == "" {
		return status.Error(codes.InvalidArgument, "session_id is required")
	}
	actor, err := p.getOrRestoreActor(stream.Context(), req.GetSessionId())
	if err != nil {
		return err
	}
	return actor.WatchSession(req.GetAfterSeq(), stream)
}

// SendSessionCommand 提取调用方身份并将控制指令路由到目标会话 [SessionActor] 的串行邮箱。
func (p *DaemonCorePool) SendSessionCommand(ctx context.Context, req *corev1.SendSessionCommandRequest) (*corev1.SendSessionCommandResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	actor, err := p.getOrRestoreActor(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	return actor.SendCommand(ctx, req, ExtractClientIdentity(ctx))
}

// ListCommandsForSession 返回按目标会话 [corev1.HarnessCapabilities] 过滤后的内置斜杠命令列表。
//
// 当 sessionID 为空时，按默认开启检查点撤销能力返回全量内置命令说明；
// 会话不存在时返回 [codes.NotFound]。
func (p *DaemonCorePool) ListCommandsForSession(ctx context.Context, sessionID string) ([]*corev1.SlashCommandInfo, error) {
	if sessionID == "" {
		return ListSlashCommandsForCapabilities(&corev1.HarnessCapabilities{SupportsCheckpointUndo: true}), nil
	}
	if p.store != nil {
		rec, err := p.store.GetSession(ctx, sessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		return ListSlashCommandsForCapabilities(rec.HarnessCapabilities), nil
	}
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}
	return ListSlashCommandsForCapabilities(actor.capabilities()), nil
}

// ResolveSessionSkillContext 根据 sessionID 解析该会话关联的虚拟项目 ID、工作区根目录与投影目录路径。
// 若会话不存在则返回 [codes.NotFound]。
func (p *DaemonCorePool) ResolveSessionSkillContext(ctx context.Context, sessionID string) (projectID, workspaceRoot, projectionDir string, err error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return "", "", "", status.Error(codes.InvalidArgument, "session_id is required")
	}

	p.mu.RLock()
	actor := p.actors[sessionID]
	opening, isOpening := p.openingSessions[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		projectID = actor.ProjectID()
		workspaceRoot = actor.WorkspaceRoot()
		projectionDir = actor.currentProjectionDir()
		if projectID != "" && projectionDir == "" {
			if pm := p.projectManager(); pm != nil {
				if details, derr := pm.GetProject(ctx, projectID); derr == nil && details != nil && details.Project != nil {
					projectionDir = details.Project.ProjectionDir
				}
			}
		}
		return projectID, workspaceRoot, projectionDir, nil
	}
	if isOpening {
		return opening.projectID, opening.workspaceRoot, opening.projectionDir, nil
	}

	if p.store == nil {
		return "", "", "", status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return "", "", "", mapDomainError(err)
	}
	projectID = rec.ProjectID
	workspaceRoot = rec.WorkspaceRoot
	if projectID != "" {
		projectionDir = rec.EffectiveCWD
		if pm := p.projectManager(); pm != nil {
			if details, derr := pm.GetProject(ctx, projectID); derr == nil && details != nil && details.Project != nil && details.Project.ProjectionDir != "" {
				projectionDir = details.Project.ProjectionDir
			}
		}
	}
	return projectID, workspaceRoot, projectionDir, nil
}

// UpdateSessionSkills 更新指定会话的动态 Skill 启停名单，并在绑定虚拟项目时立即同步刷新通道 A 软链投射。
func (p *DaemonCorePool) UpdateSessionSkills(ctx context.Context, req *corev1.UpdateSessionSkillsRequest) (*corev1.UpdateSessionSkillsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	reg := p.SkillRegistry()
	if reg == nil {
		return nil, status.Error(codes.Unimplemented, "skill registry unavailable")
	}

	sessionID := strings.TrimSpace(req.GetSessionId())
	projectID, workspaceRoot, projectionDir, err := p.ResolveSessionSkillContext(ctx, sessionID)
	if err != nil {
		return nil, err
	}

	type sessionSkillSnapshotter interface {
		SnapshotSessionSkillState(sessionID string) (any, bool)
		RestoreSessionSkillState(sessionID string, snap any, existed bool)
	}
	var (
		snapshotter sessionSkillSnapshotter
		prevSnap    any
		prevExisted bool
	)
	if s, ok := reg.(sessionSkillSnapshotter); ok {
		snapshotter = s
		prevSnap, prevExisted = s.SnapshotSessionSkillState(sessionID)
	}

	active, err := reg.UpdateSessionSkills(
		ctx,
		sessionID,
		projectID,
		workspaceRoot,
		req.GetEnabledSkillNames(),
		req.GetDisabledSkillNames(),
	)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if projectID != "" && projectionDir != "" {
		if _, projErr := reg.ProjectSessionSkills(ctx, sessionID, projectID, projectionDir); projErr != nil {
			if snapshotter != nil {
				snapshotter.RestoreSessionSkillState(sessionID, prevSnap, prevExisted)
			}
			return nil, mapDomainError(projErr)
		}
	}
	return &corev1.UpdateSessionSkillsResponse{
		ActiveSkills: skillRecordsToProto(active),
	}, nil
}

// ==============================
// 私有会话创建、隔离、网关与摘要富化辅助
// ==============================

func (p *DaemonCorePool) prepareSessionSkills(ctx context.Context, sessionID, projectID, workspaceRoot, projectionDir string) {
	reg := p.SkillRegistry()
	if reg == nil {
		return
	}
	_, _ = reg.ResolveSessionSkills(ctx, sessionID, projectID, workspaceRoot)
	if projectID != "" && projectionDir != "" {
		_, _ = reg.ProjectSessionSkills(ctx, sessionID, projectID, projectionDir)
	}
}

func (p *DaemonCorePool) cleanupSessionRuntime(ctx context.Context, sessionID, projectID, projectionDir string) {
	if bridge := p.MCPBridge(); bridge != nil {
		bridge.RevokeSession(sessionID)
	}
	if reg := p.SkillRegistry(); reg != nil {
		hasSibling := projectID != "" && p.hasOtherActiveSessionOnProject(projectID, sessionID)
		cleanupDir := ""
		if projectID != "" && projectionDir != "" && !hasSibling {
			cleanupDir = projectionDir
		}
		_ = reg.CleanupSessionSkills(ctx, sessionID, cleanupDir)
		// 同项目仍有活跃兄弟会话时，按剩余兄弟会话并集刷新投影，保留其所需软链并摘除已无人引用的软链。
		if hasSibling && projectionDir != "" {
			if refresher, ok := reg.(interface {
				RefreshProjectProjection(ctx context.Context, projectID, projectionDir string) error
			}); ok {
				_ = refresher.RefreshProjectProjection(ctx, projectID, projectionDir)
			}
		}
	}
}

func (p *DaemonCorePool) hasOtherActiveSessionOnProject(projectID, excludeSessionID string) bool {
	if projectID == "" {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	for sid, a := range p.actors {
		if a != nil && sid != excludeSessionID && a.ProjectID() == projectID {
			return true
		}
	}
	return false
}

func (p *DaemonCorePool) resolveHarnessIsolationMode(ctx context.Context, kind corev1.HarnessKind) string {
	if p.config == nil {
		return contracts.HarnessIsolationModeVerdorManaged
	}
	settings, err := p.config.Settings(ctx)
	if err != nil || settings == nil || len(settings.Harnesses) == 0 {
		return contracts.HarnessIsolationModeVerdorManaged
	}
	key := harnessKindSettingsKey(kind)
	if key == "" {
		return contracts.HarnessIsolationModeVerdorManaged
	}
	if entry, ok := settings.Harnesses[key]; ok {
		return contracts.NormalizeHarnessIsolationMode(entry.IsolationMode)
	}
	for k, entry := range settings.Harnesses {
		if strings.EqualFold(strings.TrimSpace(k), key) {
			return contracts.NormalizeHarnessIsolationMode(entry.IsolationMode)
		}
	}
	return contracts.HarnessIsolationModeVerdorManaged
}

func harnessKindSettingsKey(kind corev1.HarnessKind) string {
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "bamboo"
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		return "acp"
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "antigravity"
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "pi"
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "claude_code"
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "codex"
	default:
		return ""
	}
}

func (p *DaemonCorePool) issueMCPBridgeForSession(sessionID string) (*contracts.MCPBridgeSpec, error) {
	bridge := p.MCPBridge()
	if bridge == nil {
		return nil, nil
	}
	spec, err := bridge.IssueSession(sessionID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(spec.ServerName) == "" {
		spec.ServerName = contracts.DefaultMCPBridgeServerName
	}
	if strings.TrimSpace(spec.SessionID) == "" {
		spec.SessionID = sessionID
	}
	if strings.TrimSpace(spec.EndpointURL) == "" {
		spec.EndpointURL = strings.TrimSpace(bridge.EndpointURL())
	}
	if strings.TrimSpace(spec.ShimCommand) == "" {
		spec.ShimCommand = p.resolveShimBinaryPath()
	}
	if len(spec.ShimArgs) == 0 {
		spec.ShimArgs = []string{"mcp-bridge", "--session", sessionID}
	}
	if spec.ShimEnv == nil {
		spec.ShimEnv = make(map[string]string, 3)
	}
	if spec.EndpointURL != "" {
		spec.ShimEnv[contracts.EnvMCPBridgeEndpoint] = spec.EndpointURL
	}
	if spec.Token != "" {
		spec.ShimEnv[contracts.EnvMCPBridgeToken] = spec.Token
	}
	spec.ShimEnv[contracts.EnvMCPBridgeSessionID] = sessionID
	return &spec, nil
}

func skillRecordsToProto(records []contracts.SkillRecord) []*corev1.SkillInfo {
	out := make([]*corev1.SkillInfo, 0, len(records))
	for _, r := range records {
		out = append(out, r.ToProto())
	}
	return out
}

func (p *DaemonCorePool) resolveLegacyWorkspaceRoot(ctx context.Context, rawWS string) (string, error) {
	if p.workspace != nil {
		resolved, err := p.workspace.ValidateRoot(ctx, rawWS)
		if err != nil {
			return "", mapDomainError(err)
		}
		return resolved, nil
	}
	if abs, err := filepath.Abs(rawWS); err == nil {
		return abs, nil
	}
	return rawWS, nil
}

func (p *DaemonCorePool) resolveLegacyWorktree(
	ctx context.Context,
	wsRoot string,
	req *corev1.CreateSessionRequest,
) (wtPath, wtBranch, effectiveCWD string, err error) {
	switch req.GetWorktreeMode() {
	case corev1.WorktreeMode_WORKTREE_MODE_AUTO:
		if p.workspace == nil {
			return "", "", "", status.Error(codes.FailedPrecondition, "workspace manager unavailable for worktree creation")
		}
		branch := req.GetWorktreeBranch()
		if branch == "" {
			branch = "verdor/" + uuid.NewString()[:8]
		}
		wtInfo, createErr := p.workspace.CreateWorktree(ctx, wsRoot, branch, "", "")
		if createErr != nil {
			return "", "", "", mapDomainError(createErr)
		}
		wtPath = wtInfo.GetPath()
		wtBranch = wtInfo.GetBranch()
		if wtPath != "" {
			effectiveCWD = wtPath
		}
	case corev1.WorktreeMode_WORKTREE_MODE_EXISTING:
		if req.GetWorktreeBranch() != "" && p.workspace != nil {
			wts, listErr := p.workspace.ListWorktrees(ctx, wsRoot)
			if listErr != nil {
				return "", "", "", mapDomainError(listErr)
			}
			for _, wt := range wts {
				if wt.GetBranch() == req.GetWorktreeBranch() || wt.GetPath() == req.GetWorktreeBranch() {
					wtPath = wt.GetPath()
					wtBranch = wt.GetBranch()
					effectiveCWD = wtPath
					break
				}
			}
			if wtPath == "" {
				return "", "", "", status.Errorf(codes.NotFound, "existing worktree %q not found", req.GetWorktreeBranch())
			}
		}
	}
	return wtPath, wtBranch, effectiveCWD, nil
}

func (p *DaemonCorePool) buildSessionSummary(
	ctx context.Context,
	rec *contracts.SessionRecord,
	preloaded *contracts.ProjectDetails,
) *corev1.SessionSummary {
	if rec == nil {
		return nil
	}
	summary := rec.ToSummary()
	if rec.ProjectID == "" {
		return summary
	}
	details := preloaded
	if details == nil {
		if pm := p.projectManager(); pm != nil {
			if d, err := pm.GetProject(ctx, rec.ProjectID); err == nil {
				details = d
			}
		}
	}
	if details == nil || details.Project == nil {
		return summary
	}
	summary.ProjectId = details.Project.ProjectID
	summary.ProjectHash = details.Project.ProjectHash
	summary.MountedRepos = activeProtoMounts(details.Mounts)
	if primary := primaryActiveMount(details.Mounts); primary != nil {
		summary.WorkspaceRoot = primary.OriginRootPath
		if primary.IsWorktree {
			summary.WorktreePath = primary.ActiveTargetPath
			summary.WorktreeBranch = primary.ActiveWorktreeBranch
		}
	} else {
		summary.WorkspaceRoot = ""
	}
	return summary
}
