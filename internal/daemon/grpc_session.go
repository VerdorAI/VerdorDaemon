package daemon

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SessionServer 将 [DaemonCorePool] 适配为 [corev1.SessionServiceServer]。
//
// 所有 RPC 在 pool 为 nil 时统一返回 [codes.Unavailable]，否则直接转发至对应的池方法。
type SessionServer struct {
	corev1.UnimplementedSessionServiceServer
	pool *DaemonCorePool // 核心会话运行时池
}

// NewSessionServer 构造基于 pool 的 [SessionServer] 实例。
func NewSessionServer(pool *DaemonCorePool) *SessionServer {
	return &SessionServer{pool: pool}
}

// CreateSession 创建新会话并启动对应 [SessionActor]，委托给 [DaemonCorePool.CreateSession]。
func (s *SessionServer) CreateSession(ctx context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.CreateSession(ctx, req)
}

// CreateSessionStream 以服务端流式响应逐步推送会话初始化各阶段状态，完成后下发就绪摘要或授权引导事件，
// 委托给 [DaemonCorePool.CreateSessionStream]。
func (s *SessionServer) CreateSessionStream(req *corev1.CreateSessionRequest, stream corev1.SessionService_CreateSessionStreamServer) error {
	if s.pool == nil {
		return status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.CreateSessionStream(req, stream)
}

// ListSessions 分页列举已持久化会话，委托给 [DaemonCorePool.ListSessions]。
func (s *SessionServer) ListSessions(ctx context.Context, req *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ListSessions(ctx, req)
}

// GetSessionSnapshot 查询一致的会话快照，委托给 [DaemonCorePool.GetSessionSnapshot]。
func (s *SessionServer) GetSessionSnapshot(ctx context.Context, req *corev1.GetSessionSnapshotRequest) (*corev1.GetSessionSnapshotResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	resp, err := s.pool.GetSessionSnapshot(ctx, req)
	if err != nil && !isCanceledRPCError(err) {
		slog.Warn("GetSessionSnapshot failed",
			"session_id", req.GetSessionId(),
			"code", status.Code(err).String(),
			"error", err,
		)
	}
	return resp, err
}

// ListSessionMessages 按游标向前分页拉取更早期历史消息，委托给 [DaemonCorePool.ListSessionMessages]。
func (s *SessionServer) ListSessionMessages(ctx context.Context, req *corev1.ListSessionMessagesRequest) (*corev1.ListSessionMessagesResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	resp, err := s.pool.ListSessionMessages(ctx, req)
	if err != nil && !isCanceledRPCError(err) {
		slog.Warn("ListSessionMessages failed",
			"session_id", req.GetSessionId(),
			"before_seq", req.GetBeforeSeq(),
			"code", status.Code(err).String(),
			"error", err,
		)
	}
	return resp, err
}

// DeleteSession 销毁会话并清理关联资源，委托给 [DaemonCorePool.DeleteSession]。
func (s *SessionServer) DeleteSession(ctx context.Context, req *corev1.DeleteSessionRequest) (*corev1.DeleteSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.DeleteSession(ctx, req)
}

// WatchSession 订阅指定会话的有序增量事件流，委托给 [DaemonCorePool.WatchSession]。
func (s *SessionServer) WatchSession(req *corev1.WatchSessionRequest, stream corev1.SessionService_WatchSessionServer) error {
	if s.pool == nil {
		return status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	err := s.pool.WatchSession(req, stream)
	if err != nil && !isCanceledRPCError(err) {
		slog.Warn("WatchSession stream ended with error",
			"session_id", req.GetSessionId(),
			"after_seq", req.GetAfterSeq(),
			"code", status.Code(err).String(),
			"error", err,
		)
	}
	return err
}

// SendSessionCommand 向目标会话投递幂等控制指令，委托给 [DaemonCorePool.SendSessionCommand]。
func (s *SessionServer) SendSessionCommand(ctx context.Context, req *corev1.SendSessionCommandRequest) (*corev1.SendSessionCommandResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	resp, err := s.pool.SendSessionCommand(ctx, req)
	if err != nil && !isCanceledRPCError(err) {
		slog.Warn("SendSessionCommand failed",
			"session_id", req.GetSessionId(),
			"command", sessionCommandKindName(req),
			"code", status.Code(err).String(),
			"error", sanitizeLogError(err),
		)
	}
	return resp, err
}

// GetSessionCommandResult 按 client_cmd_id 查询权威命令受理与执行状态，委托给 [DaemonCorePool.GetSessionCommandResult]。
func (s *SessionServer) GetSessionCommandResult(ctx context.Context, req *corev1.GetSessionCommandResultRequest) (*corev1.GetSessionCommandResultResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.GetSessionCommandResult(ctx, req)
}

// UpdateSessionMetadata 更新会话标题、置顶状态、已读位点、多选关联项目或标签绑定，委托给 [DaemonCorePool.UpdateSessionMetadata]。
func (s *SessionServer) UpdateSessionMetadata(ctx context.Context, req *corev1.UpdateSessionMetadataRequest) (*corev1.UpdateSessionMetadataResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.UpdateSessionMetadata(ctx, req)
}

// ListTagDefinitions 列举全局可复用的会话标签定义，委托给 [DaemonCorePool.ListTagDefinitions]。
func (s *SessionServer) ListTagDefinitions(ctx context.Context, req *corev1.ListTagDefinitionsRequest) (*corev1.ListTagDefinitionsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ListTagDefinitions(ctx, req)
}

// UpsertTagDefinition 创建或编辑全局会话标签定义，委托给 [DaemonCorePool.UpsertTagDefinition]。
func (s *SessionServer) UpsertTagDefinition(ctx context.Context, req *corev1.UpsertTagDefinitionRequest) (*corev1.UpsertTagDefinitionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.UpsertTagDefinition(ctx, req)
}

// DeleteTagDefinition 删除全局标签定义并级联清理绑定，委托给 [DaemonCorePool.DeleteTagDefinition]。
func (s *SessionServer) DeleteTagDefinition(ctx context.Context, req *corev1.DeleteTagDefinitionRequest) (*corev1.DeleteTagDefinitionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.DeleteTagDefinition(ctx, req)
}

// BatchDeleteTagDefinitions 批量删除全局标签定义并级联清理会话与项目绑定，委托给 [DaemonCorePool.BatchDeleteTagDefinitions]（design/0082）。
func (s *SessionServer) BatchDeleteTagDefinitions(ctx context.Context, req *corev1.BatchDeleteTagDefinitionsRequest) (*corev1.BatchDeleteTagDefinitionsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.BatchDeleteTagDefinitions(ctx, req)
}

// MergeTagDefinitions 将多个源标签原子合并至目标保留标签，委托给 [DaemonCorePool.MergeTagDefinitions]（design/0082）。
func (s *SessionServer) MergeTagDefinitions(ctx context.Context, req *corev1.MergeTagDefinitionsRequest) (*corev1.MergeTagDefinitionsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.MergeTagDefinitions(ctx, req)
}

// BatchUpdateSessionTags 批量追加或移除多条对话的全局标签绑定，委托给 [DaemonCorePool.BatchUpdateSessionTags]（design/0082）。
func (s *SessionServer) BatchUpdateSessionTags(ctx context.Context, req *corev1.BatchUpdateSessionTagsRequest) (*corev1.BatchUpdateSessionTagsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.BatchUpdateSessionTags(ctx, req)
}

// ListSessionForkPoints 查询指定会话当前可分叉的历史用户消息锚点列表，委托给 [DaemonCorePool.ListSessionForkPoints]。
func (s *SessionServer) ListSessionForkPoints(ctx context.Context, req *corev1.ListSessionForkPointsRequest) (*corev1.ListSessionForkPointsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ListSessionForkPoints(ctx, req)
}

// ForkSession 从指定历史锚点（为空时克隆分支末梢）创建顶层平行分叉会话，委托给 [DaemonCorePool.ForkSession]。
func (s *SessionServer) ForkSession(ctx context.Context, req *corev1.ForkSessionRequest) (*corev1.ForkSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ForkSession(ctx, req)
}

// RollbackSession 执行零上下文丢失原位对话回退，委托给 [DaemonCorePool.RollbackSession]。
func (s *SessionServer) RollbackSession(ctx context.Context, req *corev1.RollbackSessionRequest) (*corev1.RollbackSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.RollbackSession(ctx, req)
}

// RedoSession 恢复最近一次对话回退（原位重做），委托给 [DaemonCorePool.RedoSession]。
func (s *SessionServer) RedoSession(ctx context.Context, req *corev1.RedoSessionRequest) (*corev1.RedoSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.RedoSession(ctx, req)
}

// ListTurnCheckpoints 查询目标会话的回合检查点列表、累计变更统计与外部手改漂移，委托给 [DaemonCorePool.ListTurnCheckpoints]。
func (s *SessionServer) ListTurnCheckpoints(ctx context.Context, req *corev1.ListTurnCheckpointsRequest) (*corev1.ListTurnCheckpointsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ListTurnCheckpoints(ctx, req)
}

// GetTurnCheckpointDetail 按需查询目标会话单个指定检查点的累计变更统计与文件明细清单，委托给 [DaemonCorePool.GetTurnCheckpointDetail]。
func (s *SessionServer) GetTurnCheckpointDetail(ctx context.Context, req *corev1.GetTurnCheckpointDetailRequest) (*corev1.GetTurnCheckpointDetailResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.GetTurnCheckpointDetail(ctx, req)
}

// GetTurnCheckpointDiff 查询指定回合检查点相对当前实时工作区的 Unified Diff，委托给 [DaemonCorePool.GetTurnCheckpointDiff]。
func (s *SessionServer) GetTurnCheckpointDiff(ctx context.Context, req *corev1.GetTurnCheckpointDiffRequest) (*corev1.GetTurnCheckpointDiffResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.GetTurnCheckpointDiff(ctx, req)
}

// PrepareContinuation 在本机只读一致性事务中提取历史、净化脱敏、评估预算并生成短期预览令牌，委托给 [DaemonCorePool.PrepareContinuation]。
func (s *SessionServer) PrepareContinuation(ctx context.Context, req *corev1.PrepareContinuationRequest) (*corev1.PrepareContinuationResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.PrepareContinuation(ctx, req)
}

// ReadContinuationPreview 分页读取与实际外发完全同源的净化历史预览记录，委托给 [DaemonCorePool.ReadContinuationPreview]。
func (s *SessionServer) ReadContinuationPreview(ctx context.Context, req *corev1.ReadContinuationPreviewRequest) (*corev1.ReadContinuationPreviewResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ReadContinuationPreview(ctx, req)
}

// GenerateContinuationSummary 基于已绑定预览与平台摘要指纹锁流式生成跨渠道接续摘要，委托给 [DaemonCorePool.GenerateContinuationSummary]。
func (s *SessionServer) GenerateContinuationSummary(req *corev1.GenerateContinuationSummaryRequest, stream corev1.SessionService_GenerateContinuationSummaryServer) error {
	if s.pool == nil {
		return status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.GenerateContinuationSummary(req, stream)
}

// CommitContinuation 执行串行原子跨渠道换段与首轮投递，委托给 [DaemonCorePool.CommitContinuation]。
func (s *SessionServer) CommitContinuation(ctx context.Context, req *corev1.CommitContinuationRequest) (*corev1.CommitContinuationResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.CommitContinuation(ctx, req)
}

// GetContinuation 查询指定或最新未终结接续操作状态，委托给 [DaemonCorePool.GetContinuation]。
func (s *SessionServer) GetContinuation(ctx context.Context, req *corev1.GetContinuationRequest) (*corev1.GetContinuationResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.GetContinuation(ctx, req)
}

// CancelContinuation 释放未使用的预览缓存、取消未投递换段或结束人工核对态，委托给 [DaemonCorePool.CancelContinuation]。
func (s *SessionServer) CancelContinuation(ctx context.Context, req *corev1.CancelContinuationRequest) (*corev1.CancelContinuationResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.CancelContinuation(ctx, req)
}

// RegenerateSessionTitle 基于顶层主会话最近最多 3 轮可见问答按需重新生成建议标题（不直接写库，design/0067）。
func (s *SessionServer) RegenerateSessionTitle(ctx context.Context, req *corev1.RegenerateSessionTitleRequest) (*corev1.RegenerateSessionTitleResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.RegenerateSessionTitle(ctx, req)
}

// ==============================
// 平台高阶能力标题重生成实现
// ==============================

type sessionTitleContextSuggester interface {
	SuggestSessionTitleWithContext(ctx context.Context, turns []platformai.VisibleTurn, trigger string) (string, error)
}

type platformActivityRecorder interface {
	RecordActivity(rec platformai.ActivityRecord)
}

// RegenerateSessionTitle 基于顶层主会话最近最多 3 轮可见问答调用平台内置高阶能力返回候选标题（不写库，design/0067）。
//
// 当 session_id 为空时返回 [codes.InvalidArgument]；子会话、已归档会话、无可见问答或未启用 auto_title 时返回 [codes.FailedPrecondition]。
func (p *DaemonCorePool) RegenerateSessionTitle(ctx context.Context, req *corev1.RegenerateSessionTitleRequest) (*corev1.RegenerateSessionTitleResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"session_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("session_id", contracts.ReasonInvalidArgument, nil)))
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	if p.titleSuggester == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrCapabilityDisabled,
			contracts.ReasonConfigCapabilityDisabled,
			"session title generator unavailable",
			nil,
		))
	}
	sid := strings.TrimSpace(req.GetSessionId())
	rec, err := p.store.GetSession(ctx, sid)
	if err != nil {
		return nil, mapSessionLookupError(ctx, sid, err)
	}
	if rec.ParentSessionID != "" || rec.SubSessionDepth != 0 {
		return nil, status.Error(codes.FailedPrecondition, "subsession title regeneration is not supported")
	}
	if rec.ArchivedUnixMs != 0 {
		return nil, archivedSessionReadOnlyError(ctx, "archived session is read-only")
	}
	refreshStore, ok := p.store.(contracts.SessionRecapRefreshStore)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "session history reader unavailable")
	}
	rawTurns, err := refreshStore.LoadRecentVisibleTurns(ctx, sid, 3)
	if err != nil {
		return nil, mapDomainError(err)
	}
	visibleTurns := toPlatformVisibleTurns(rawTurns)
	if len(visibleTurns) == 0 {
		if recorder, ok := p.titleSuggester.(platformActivityRecorder); ok {
			recorder.RecordActivity(platformai.ActivityRecord{
				Feature:   platformai.FeatureAutoTitle,
				Status:    "skipped",
				Trigger:   "manual",
				ErrorCode: "material_empty",
				Message:   "当前对话尚无可见消息，无法生成标题",
			})
		}
		return nil, status.Error(codes.FailedPrecondition, "session has no visible conversation turns")
	}

	var suggested string
	if ctxSuggester, ok := p.titleSuggester.(sessionTitleContextSuggester); ok {
		suggested, err = ctxSuggester.SuggestSessionTitleWithContext(ctx, visibleTurns, "manual")
	} else {
		fallbackPrompt := ""
		for _, t := range visibleTurns {
			if strings.TrimSpace(t.User) != "" {
				fallbackPrompt = t.User
				break
			}
		}
		if fallbackPrompt == "" {
			fallbackPrompt = visibleTurns[0].Assistant
		}
		suggested, err = p.titleSuggester.SuggestSessionTitle(ctx, fallbackPrompt)
	}
	if err != nil {
		if errors.Is(err, contracts.ErrCapabilityDisabled) {
			return nil, rpcerr.ToStatus(ctx, contracts.WrapCodedError(
				contracts.ErrCapabilityDisabled,
				contracts.ReasonConfigCapabilityDisabled,
				err,
				"auto_title capability is disabled or model is not ready",
				nil,
			))
		}
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.RegenerateSessionTitleResponse{
		SuggestedTitle: strings.TrimSpace(suggested),
	}, nil
}

// sessionCommandKindName 返回仅包含指令枚举名的脱敏标识，用于错误日志排障且严禁泄露提示词或凭据内容。
func sessionCommandKindName(req *corev1.SendSessionCommandRequest) string {
	if req == nil {
		return "nil"
	}
	switch req.Command.(type) {
	case *corev1.SendSessionCommandRequest_SubmitTurn:
		return "submit_turn"
	case *corev1.SendSessionCommandRequest_DeliverTurn:
		return "deliver_turn"
	case *corev1.SendSessionCommandRequest_ManageDelivery:
		return "manage_delivery"
	case *corev1.SendSessionCommandRequest_Steer:
		return "steer"
	case *corev1.SendSessionCommandRequest_FollowUp:
		return "follow_up"
	case *corev1.SendSessionCommandRequest_ClearQueue:
		return "clear_queue"
	case *corev1.SendSessionCommandRequest_Interrupt:
		return "interrupt"
	case *corev1.SendSessionCommandRequest_ResolveApproval:
		return "resolve_approval"
	case *corev1.SendSessionCommandRequest_SlashCommand:
		return "slash_command"
	case *corev1.SendSessionCommandRequest_SetConfigOption:
		return "set_config_option"
	case *corev1.SendSessionCommandRequest_CancelSubagent:
		return "cancel_subagent"
	case *corev1.SendSessionCommandRequest_TakeoverSession:
		return "takeover_session"
	case *corev1.SendSessionCommandRequest_ReleaseSessionControl:
		return "release_session_control"
	case *corev1.SendSessionCommandRequest_CancelPendingArchive:
		return "cancel_pending_archive"
	case *corev1.SendSessionCommandRequest_RunQuickShell:
		return "run_quick_shell"
	case *corev1.SendSessionCommandRequest_ContinueQuickShell:
		return "continue_quick_shell"
	default:
		return "unspecified"
	}
}
