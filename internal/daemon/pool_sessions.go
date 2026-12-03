package daemon

import (
	"context"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 会话生命周期、快照与路由方法
// ==============================

// CreateSession 校验工作区路径、按需建立或定位 Git Worktree、解析全局指令快照、
// 打开底层 [contracts.HarnessSession]、持久化会话记录并启动对应的 [SessionActor]。
//
// 当 req 为 nil 时返回 [codes.InvalidArgument]；当请求自动创建 Worktree 而工作区管理器未配置时返回
// [codes.FailedPrecondition]；若池已关闭则返回 [codes.Unavailable] 并回滚关闭新建的 Actor。
func (p *DaemonCorePool) CreateSession(ctx context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	wsRoot := req.GetWorkspaceRoot()
	if wsRoot == "" {
		wsRoot, _ = os.Getwd()
	}
	if p.workspace != nil {
		resolved, err := p.workspace.ValidateRoot(ctx, wsRoot)
		if err != nil {
			return nil, mapDomainError(err)
		}
		wsRoot = resolved
	} else {
		if abs, err := filepath.Abs(wsRoot); err == nil {
			wsRoot = abs
		}
	}

	harnessKind := req.GetHarnessKind()
	if harnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		harnessKind = corev1.HarnessKind_HARNESS_KIND_BAMBOO
	}

	effectiveCWD := wsRoot
	var wtPath, wtBranch string
	switch req.GetWorktreeMode() {
	case corev1.WorktreeMode_WORKTREE_MODE_AUTO:
		if p.workspace == nil {
			return nil, status.Error(codes.FailedPrecondition, "workspace manager unavailable for worktree creation")
		}
		branch := req.GetWorktreeBranch()
		if branch == "" {
			branch = "zephyr/" + uuid.NewString()[:8]
		}
		wtInfo, err := p.workspace.CreateWorktree(ctx, wsRoot, branch, "", "")
		if err != nil {
			return nil, mapDomainError(err)
		}
		wtPath = wtInfo.GetPath()
		wtBranch = wtInfo.GetBranch()
		if wtPath != "" {
			effectiveCWD = wtPath
		}
	case corev1.WorktreeMode_WORKTREE_MODE_EXISTING:
		if req.GetWorktreeBranch() != "" && p.workspace != nil {
			wts, err := p.workspace.ListWorktrees(ctx, wsRoot)
			if err != nil {
				return nil, mapDomainError(err)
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
				return nil, status.Errorf(codes.NotFound, "existing worktree %q not found", req.GetWorktreeBranch())
			}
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
	title := req.GetTitle()
	if title == "" {
		title = filepath.Base(effectiveCWD)
	}

	var hSess contracts.HarnessSession
	var caps *corev1.HarnessCapabilities
	var extSessionID string
	if p.harnesses != nil {
		var pluginTools []contracts.PluginToolSpec
		pluginRT := p.pluginRuntime()
		if pluginRT != nil {
			pluginTools, _ = pluginRT.ListAITools(ctx, wsRoot)
		}
		var err error
		hSess, err = p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
			SessionID:      sessionID,
			WorkspaceRoot:  wsRoot,
			EffectiveCWD:   effectiveCWD,
			HarnessKind:    harnessKind,
			ModelProvider:  modelProvider,
			ModelID:        modelID,
			Instruction:    instruction,
			HarnessOptions: req.GetHarnessOptions(),
			PluginTools:    pluginTools,
			PluginRuntime:  pluginRT,
		})
		if err != nil {
			return nil, mapDomainError(err)
		}
		caps = hSess.Capabilities()
		extSessionID = hSess.ExternalSessionID()
	}

	nowMs := currentUnixMs()
	rec := &contracts.SessionRecord{
		SessionID:           sessionID,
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
			return nil, mapDomainError(err)
		}
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:           rec,
		Harness:           hSess,
		Store:             p.store,
		Approvals:         p.approvals,
		NoticeBus:         p.noticeBus,
		DaemonEpoch:       p.daemonEpoch,
		HeartbeatInterval: p.heartbeatInterval,
		SubscriberBufSize: p.subscriberBufSize,
	})

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = actor.Close(ctx)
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

	return &corev1.CreateSessionResponse{Session: rec.ToSummary()}, nil
}

// ListSessions 从持久化存储分页列举已保存会话；当 store 为 nil 时返回空列表。
func (p *DaemonCorePool) ListSessions(ctx context.Context, req *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error) {
	if p.store == nil {
		return &corev1.ListSessionsResponse{}, nil
	}
	var wsRoot string
	var limit, offset uint32
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
		limit = req.GetLimit()
		offset = req.GetOffset()
	}
	recs, total, err := p.store.ListSessions(ctx, wsRoot, limit, offset)
	if err != nil {
		return nil, mapDomainError(err)
	}
	summaries := make([]*corev1.SessionSummary, 0, len(recs))
	for _, r := range recs {
		summaries = append(summaries, r.ToSummary())
	}
	return &corev1.ListSessionsResponse{
		Sessions: summaries,
		Total:    total,
	}, nil
}

// GetSessionSnapshot 从持久化存储读取一致的会话元数据、最新序列号、历史消息、待审批记录与近期有序事件帧。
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

	msgs := make([]*corev1.StoredMessage, 0, len(snap.Messages))
	for _, m := range snap.Messages {
		msgs = append(msgs, m.ToProto())
	}
	approvals := make([]*corev1.PendingApproval, 0, len(snap.PendingApprovals))
	for _, a := range snap.PendingApprovals {
		approvals = append(approvals, a.ToPendingProto())
	}
	recent := make([]*corev1.SessionServerFrame, 0, len(snap.RecentEvents))
	for _, ev := range snap.RecentEvents {
		if f := storedEventToFrame(ev); f != nil {
			recent = append(recent, f)
		}
	}

	return &corev1.GetSessionSnapshotResponse{
		Session:          snap.Session.ToSummary(),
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

	if actor != nil {
		_ = actor.Close(ctx)
	}
	if p.approvals != nil {
		p.approvals.ClearSession(sessionID)
	}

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
