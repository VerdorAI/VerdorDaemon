package daemon

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出 SessionActor 双轨三模回退、重做与检查点审阅入口（design/0040 & design/0043）
// ==============================

type rollbackSessionRequest struct {
	ctx    context.Context
	req    *corev1.RollbackSessionRequest
	respCh chan rollbackSessionResult
}

type rollbackSessionResult struct {
	resp *corev1.RollbackSessionResponse
	err  error
}

type redoSessionRequest struct {
	ctx    context.Context
	req    *corev1.RedoSessionRequest
	respCh chan redoSessionResult
}

type redoSessionResult struct {
	resp *corev1.RedoSessionResponse
	err  error
}

// RollbackSession 经由单线程 [SessionActor] 主循环串行执行原位回退（仅对话 / 仅文件 / 对话与文件）。
// 当请求模式为 `ROLLBACK_MODE_FILES_ONLY` 时，即使底层引擎处于休眠态亦无需唤醒外部子进程。
func (a *SessionActor) RollbackSession(ctx context.Context, req *corev1.RollbackSessionRequest) (*corev1.RollbackSessionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if a.ControlMode() == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return nil, status.Error(codes.FailedPrecondition, "session is AI-managed; take over control before modifying conversation history")
	}

	needsHarness := a.rollback == nil || a.rollback.NeedsHarnessForRollback(req.GetMode())
	for attempt := 0; attempt < 2; attempt++ {
		if needsHarness && a.currentHarness() == nil && a.onEnsureHarness != nil {
			if err := a.EnsureHarness(ctx); err != nil {
				return nil, err
			}
		}

		respCh := make(chan rollbackSessionResult, 1)
		select {
		case a.rollbackCh <- rollbackSessionRequest{ctx: ctx, req: req, respCh: respCh}:
		case <-a.doneCh:
			return nil, status.Error(codes.Unavailable, "session actor closed")
		case <-ctx.Done():
			return nil, mapDomainError(ctx.Err())
		}

		select {
		case res := <-respCh:
			if errors.Is(res.err, errHarnessDormant) && a.onEnsureHarness != nil && attempt == 0 {
				needsHarness = true
				continue
			}
			return res.resp, res.err
		case <-a.doneCh:
			return nil, status.Error(codes.Unavailable, "session actor closed")
		case <-ctx.Done():
			return nil, mapDomainError(ctx.Err())
		}
	}
	return nil, status.Error(codes.FailedPrecondition, "harness session is dormant")
}

// RedoSession 经由单线程 [SessionActor] 主循环串行执行对称原位重做（撤销最近回退）。
// 当待重做的栈顶步骤全部属于 `ROLLBACK_MODE_FILES_ONLY` 时，休眠态会话零子进程唤醒直接完成文件恢复。
func (a *SessionActor) RedoSession(ctx context.Context, req *corev1.RedoSessionRequest) (*corev1.RedoSessionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if a.ControlMode() == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return nil, status.Error(codes.FailedPrecondition, "session is AI-managed; take over control before modifying conversation history")
	}

	needsHarness := a.rollback == nil || a.rollback.NeedsHarnessForRedo(ctx, req.GetSteps())
	for attempt := 0; attempt < 2; attempt++ {
		if needsHarness && a.currentHarness() == nil && a.onEnsureHarness != nil {
			if err := a.EnsureHarness(ctx); err != nil {
				return nil, err
			}
		}

		respCh := make(chan redoSessionResult, 1)
		select {
		case a.redoCh <- redoSessionRequest{ctx: ctx, req: req, respCh: respCh}:
		case <-a.doneCh:
			return nil, status.Error(codes.Unavailable, "session actor closed")
		case <-ctx.Done():
			return nil, mapDomainError(ctx.Err())
		}

		select {
		case res := <-respCh:
			if errors.Is(res.err, errHarnessDormant) && a.onEnsureHarness != nil && attempt == 0 {
				needsHarness = true
				continue
			}
			return res.resp, res.err
		case <-a.doneCh:
			return nil, status.Error(codes.Unavailable, "session actor closed")
		case <-ctx.Done():
			return nil, mapDomainError(ctx.Err())
		}
	}
	return nil, status.Error(codes.FailedPrecondition, "harness session is dormant")
}

func (a *SessionActor) patchDormantConversationRollback(
	ctx context.Context,
	checkpoints []*corev1.TurnCheckpointSummary,
	firstTurnID string,
) {
	if a.currentHarness() != nil || len(checkpoints) == 0 {
		return
	}
	caps := a.capabilities()
	if !caps.GetSupportsConversationRollback() {
		return
	}
	hk := a.HarnessKind()
	requiresPreCapture := hk != corev1.HarnessKind_HARNESS_KIND_BAMBOO &&
		hk != corev1.HarnessKind_HARNESS_KIND_PI &&
		hk != corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE &&
		hk != corev1.HarnessKind_HARNESS_KIND_CODEX
	convAllowed := !requiresPreCapture || (a.resolveEffectiveMaxCheckpoints() > 0 && a.resolveEffectiveHeavyPreForkMaxCheckpoints() > 0)
	if !convAllowed {
		return
	}
	var anchorHasConv map[string]bool
	if requiresPreCapture && a.store != nil {
		if anchors, aErr := a.store.ListTurnCheckpoints(ctx, a.sessionID, contracts.TurnCheckpointStatusActive); aErr == nil {
			anchorHasConv = make(map[string]bool, len(anchors))
			for _, anc := range anchors {
				if strings.TrimSpace(anc.PreTurnExternalID) != "" || strings.TrimSpace(anc.PreTurnExternalPath) != "" {
					anchorHasConv[anc.TurnID] = true
				}
			}
		}
	}
	for _, cp := range checkpoints {
		if cp == nil || cp.GetCanRollbackConversation() {
			continue
		}
		if !requiresPreCapture || (firstTurnID != "" && cp.GetTurnId() == firstTurnID) || anchorHasConv[cp.GetTurnId()] {
			cp.CanRollbackConversation = true
		}
	}
}

// ListTurnCheckpoints 查询当前会话活跃时间轴上的检查点列表、累计变更文件统计与外部手改漂移状态（零外部进程唤醒）。
func (a *SessionActor) ListTurnCheckpoints(ctx context.Context, includeFileList bool) (*corev1.ListTurnCheckpointsResponse, error) {
	return a.ListTurnCheckpointsWithOptions(ctx, contracts.ListCheckpointsOptions{
		IncludeFileList: includeFileList,
	})
}

// ListTurnCheckpointsWithOptions 按指定粒度查询当前会话活跃时间轴上的检查点列表（支持 SummaryOnly 纯 SQLite 概览，零外部进程唤醒）。
func (a *SessionActor) ListTurnCheckpointsWithOptions(
	ctx context.Context,
	opts contracts.ListCheckpointsOptions,
) (*corev1.ListTurnCheckpointsResponse, error) {
	if a == nil || a.rollback == nil {
		return &corev1.ListTurnCheckpointsResponse{}, nil
	}
	if a.evictingFlag.Load() {
		return nil, errActorEvicting
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()
	resp, err := a.rollback.ListCheckpointsWithOptions(ctx, opts)
	if err != nil {
		return nil, mapDomainError(err)
	}
	// 若底层引擎当前处于休眠态，使用持久化的 capsMirror、生效窗口配额与已存锚点修正对话可回退标记，
	// 严格遵守 max_checkpoints=0 时诚实关闭对话回退的契约（BUG 0197 P1-5）。
	if resp != nil && len(resp.GetCheckpoints()) > 0 {
		firstTurnID := ""
		if first := resp.GetCheckpoints()[0]; first != nil {
			firstTurnID = first.GetTurnId()
		}
		a.patchDormantConversationRollback(ctx, resp.GetCheckpoints(), firstTurnID)
	}
	return resp, nil
}

// GetTurnCheckpointDetail 按需查询单个指定轮次检查点的累计变更统计、文件明细清单与外部手改漂移状态（零外部进程唤醒）。
func (a *SessionActor) GetTurnCheckpointDetail(
	ctx context.Context,
	req *corev1.GetTurnCheckpointDetailRequest,
) (*corev1.GetTurnCheckpointDetailResponse, error) {
	if a == nil || a.rollback == nil {
		return nil, status.Error(codes.Unimplemented, "workspace checkpoints are not available")
	}
	if a.evictingFlag.Load() {
		return nil, errActorEvicting
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()
	resp, err := a.rollback.GetCheckpointDetail(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if resp != nil && resp.GetCheckpoint() != nil && a.currentHarness() == nil && !resp.GetCheckpoint().GetCanRollbackConversation() {
		firstTurnID := ""
		if headerLister, ok := a.store.(contracts.ActiveUserTurnHeaderLister); ok {
			if headers, hErr := headerLister.ListActiveUserTurnHeaders(ctx, a.sessionID); hErr == nil && len(headers) > 0 {
				firstTurnID = headers[0].TurnID
			}
		}
		a.patchDormantConversationRollback(ctx, []*corev1.TurnCheckpointSummary{resp.GetCheckpoint()}, firstTurnID)
	}
	return resp, nil
}

// GetTurnCheckpointDiff 查询指定回合检查点相对当前实时磁盘工作区的单文件或合并 Unified Diff（零外部进程唤醒）。
func (a *SessionActor) GetTurnCheckpointDiff(ctx context.Context, req *corev1.GetTurnCheckpointDiffRequest) (*corev1.GetTurnCheckpointDiffResponse, error) {
	if a == nil || a.rollback == nil {
		return nil, status.Error(codes.Unimplemented, "workspace checkpoints are not available")
	}
	if a.evictingFlag.Load() {
		return nil, errActorEvicting
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()
	resp, err := a.rollback.GetCheckpointDiff(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

// ActiveRollbackStrategy 返回当前活跃底层 Harness 挂载的回退策略（若休眠或不支持则返回 nil）。
func (a *SessionActor) ActiveRollbackStrategy() contracts.RollbackStrategy {
	return extractRollbackStrategy(a.currentHarness())
}

// ==============================
// 私有 Actor 主循环回退接线（零 HarnessKind 分支）
// ==============================

func extractRollbackStrategy(h contracts.HarnessSession) contracts.RollbackStrategy {
	if h == nil {
		return nil
	}
	if capable, ok := h.(contracts.RollbackCapableSession); ok {
		return capable.RollbackStrategy()
	}
	return nil
}

func (a *SessionActor) resolveEffectiveMaxCheckpoints() int {
	if a != nil && a.onResolveMaxCheckpoints != nil {
		return a.onResolveMaxCheckpoints()
	}
	return contracts.DefaultMaxRollbackCheckpoints
}

func (a *SessionActor) resolveEffectiveHeavyPreForkMaxCheckpoints() int {
	if a != nil && a.onResolveHeavyPreForkMaxCheckpoints != nil {
		return a.onResolveHeavyPreForkMaxCheckpoints()
	}
	return a.resolveEffectiveMaxCheckpoints()
}

func (a *SessionActor) applyEffectiveRollbackLimits() {
	if a == nil || a.rollback == nil {
		return
	}
	a.rollback.SetMaxCheckpoints(a.resolveEffectiveMaxCheckpoints())
	if a.onResolveHeavyPreForkMaxCheckpoints != nil {
		a.rollback.SetHeavyPreForkMaxCheckpoints(a.onResolveHeavyPreForkMaxCheckpoints())
	}
}

func buildActorWorkspaceScope(rec contracts.SessionRecord) contracts.WorkspaceScope {
	return contracts.WorkspaceScope{
		SessionID:     rec.SessionID,
		ProjectID:     strings.TrimSpace(rec.ProjectID),
		WorkspaceRoot: strings.TrimSpace(rec.WorkspaceRoot),
		EffectiveCWD:  strings.TrimSpace(rec.EffectiveCWD),
		IsWorktree:    strings.TrimSpace(rec.WorktreePath) != "",
	}
}

func (a *SessionActor) refreshRollbackWorkspaceBinding() {
	if a == nil || a.rollback == nil {
		return
	}
	a.metaMu.RLock()
	pid := strings.TrimSpace(a.projectID)
	wsRoot := strings.TrimSpace(a.workspaceRoot)
	projDir := strings.TrimSpace(a.projectionDir)
	a.metaMu.RUnlock()

	effCWD := projDir
	if effCWD == "" {
		effCWD = wsRoot
	}
	a.rollback.SetWorkspace(contracts.WorkspaceScope{
		SessionID:     a.sessionID,
		ProjectID:     pid,
		WorkspaceRoot: wsRoot,
		EffectiveCWD:  effCWD,
		IsWorktree:    strings.TrimSpace(a.session.WorktreePath) != "",
	}, a.workspaceCheckpointer)
}

func (a *SessionActor) syncRollbackCoordinator(h contracts.HarnessSession) {
	if a == nil || a.rollback == nil {
		return
	}
	a.rollback.SetStrategy(extractRollbackStrategy(h))
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()
}

type redoStackStager interface {
	StageDiscardedRedoStack(rawJSON string)
}

func stageDiscardedRedoStack(coord contracts.SessionRollbackCoordinator, rawJSON string) {
	if coord == nil {
		return
	}
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "[]" {
		return
	}
	if stager, ok := coord.(redoStackStager); ok {
		stager.StageDiscardedRedoStack(trimmed)
	}
}

func (a *SessionActor) stagePendingRedoStackBeforeCommit(ctx context.Context) {
	if a == nil || a.store == nil || a.rollback == nil {
		return
	}
	if a.session.RedoCount == 0 && (strings.TrimSpace(a.session.RedoStackJSON) == "" || strings.TrimSpace(a.session.RedoStackJSON) == "[]") {
		return
	}
	if rec, err := a.store.GetSession(ctx, a.sessionID); err == nil && rec != nil {
		stageDiscardedRedoStack(a.rollback, rec.RedoStackJSON)
		return
	}
	stageDiscardedRedoStack(a.rollback, a.session.RedoStackJSON)
}

func (a *SessionActor) prepareRollbackBeforeTurn(ctx context.Context, turnID string, turnSeq uint64) {
	if a == nil {
		return
	}
	// 新用户回合覆盖旧回退分支：无论 rollback 协调器或 store 是否挂载，均强制归零内存态 RedoCount（BUG 0124）。
	a.session.RedoCount = 0
	a.session.RedoStackJSON = "[]"
	if a.rollback == nil || a.store == nil {
		return
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()

	turnIndex := 0
	if counter, ok := a.store.(contracts.ActiveTurnCounter); ok {
		if cnt, err := counter.CountActiveTurns(ctx, a.sessionID); err == nil && cnt > 0 {
			turnIndex = cnt - 1
			a.session.UndoCount = uint32(cnt)
		}
	} else if activeMsgs, err := a.store.ListAllActiveMessages(ctx, a.sessionID); err == nil {
		seen := make(map[string]struct{})
		for _, m := range activeMsgs {
			if m != nil && strings.TrimSpace(m.TurnID) != "" {
				seen[m.TurnID] = struct{}{}
			}
		}
		if len(seen) > 0 {
			turnIndex = len(seen) - 1
			a.session.UndoCount = uint32(len(seen))
		}
	}

	_ = a.rollback.PrepareTurn(ctx, turnIndex, turnID, turnSeq)
}

func (a *SessionActor) capturePreHandoffWorkspaceSnapshot(ctx context.Context, turnID string) *contracts.WorkspaceTurnSnapshot {
	if a == nil || a.rollback == nil || strings.TrimSpace(turnID) == "" {
		return nil
	}
	preCap, ok := a.rollback.(contracts.PreCapturedTurnRollbackCoordinator)
	if !ok || preCap == nil {
		return nil
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()
	snap, err := preCap.CapturePreTurnWorkspaceSnapshot(ctx, turnID)
	if err != nil {
		slog.Warn("pre-handoff workspace file checkpoint capture skipped",
			"session_id", a.sessionID,
			"turn_id", turnID,
			"error", err,
		)
		return nil
	}
	return snap
}

func (a *SessionActor) discardPreHandoffWorkspaceSnapshot(snap *contracts.WorkspaceTurnSnapshot) {
	if a == nil || a.rollback == nil || snap == nil {
		return
	}
	preCap, ok := a.rollback.(contracts.PreCapturedTurnRollbackCoordinator)
	if !ok || preCap == nil {
		return
	}
	preCap.DiscardPreTurnWorkspaceSnapshot(context.Background(), snap)
}

func (a *SessionActor) prepareRollbackForHandoffTurn(
	ctx context.Context,
	turnID string,
	turnSeq uint64,
	preSnap *contracts.WorkspaceTurnSnapshot,
) {
	if a == nil {
		return
	}
	a.session.RedoCount = 0
	a.session.RedoStackJSON = "[]"
	if a.rollback == nil || a.store == nil {
		return
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()

	turnIndex := 0
	if counter, ok := a.store.(contracts.ActiveTurnCounter); ok {
		if cnt, err := counter.CountActiveTurns(ctx, a.sessionID); err == nil && cnt > 0 {
			turnIndex = cnt - 1
			a.session.UndoCount = uint32(cnt)
		}
	} else if activeMsgs, err := a.store.ListAllActiveMessages(ctx, a.sessionID); err == nil {
		seen := make(map[string]struct{})
		for _, m := range activeMsgs {
			if m != nil && strings.TrimSpace(m.TurnID) != "" {
				seen[m.TurnID] = struct{}{}
			}
		}
		if len(seen) > 0 {
			turnIndex = len(seen) - 1
			a.session.UndoCount = uint32(len(seen))
		}
	}

	if preCap, ok := a.rollback.(contracts.PreCapturedTurnRollbackCoordinator); ok && preCap != nil {
		_ = preCap.PrepareTurnWithWorkspaceSnapshot(ctx, turnIndex, turnID, turnSeq, preSnap, true)
		return
	}
	_ = a.rollback.PrepareTurn(ctx, turnIndex, turnID, turnSeq)
}

func (a *SessionActor) finalizeRollbackAfterTurn(ctx context.Context, turnID string, allowIdlePreFork bool) *corev1.SessionEditDiffSummary {
	if a == nil {
		return nil
	}
	// 先等待本轮已触发的实时写工具编辑记录落库，再做双树权威对账，消除高速回合竞态。
	a.turnEditWG.Wait()

	var turnChanges []contracts.TurnMountFileChange
	if a.rollback != nil && strings.TrimSpace(turnID) != "" {
		if withChanges, ok := a.rollback.(contracts.TurnChangesRollbackCoordinator); ok && withChanges != nil {
			if chs, err := withChanges.FinalizeTurnWithChanges(ctx, turnID); err == nil {
				turnChanges = chs
			}
		} else {
			_ = a.rollback.FinalizeTurn(ctx, turnID)
		}
		if allowIdlePreFork {
			a.rollback.ScheduleIdlePreFork(ctx, turnID)
		}
	}

	nowMs := time.Now().UnixMilli()
	var editDiffSummary *corev1.SessionEditDiffSummary
	if a.editDiff != nil {
		totals, ok := a.editDiff.RecordTurnSettledFileChanges(ctx, TurnSettledFileChangesInput{
			SessionID:        a.sessionID,
			TurnID:           turnID,
			TurnStartMs:      a.turnEditStartMs,
			TurnEndMs:        nowMs,
			Changes:          turnChanges,
			ToolTouchedPaths: a.snapshotTurnTouchedEditPaths(),
		})
		if ok {
			a.applyEditDiffTotalsToSessionLocked(totals)
			editDiffSummary = totals.ToProto()
		} else {
			a.hydrateSessionEditDiffFromMirrorLocked()
			editDiffSummary = a.session.ToSummary().GetEditDiff()
		}
	} else {
		a.hydrateSessionEditDiffFromMirrorLocked()
		editDiffSummary = a.session.ToSummary().GetEditDiff()
	}

	a.endEditDiffTurnTracking(nowMs)
	return editDiffSummary
}

func (a *SessionActor) ensureRollbackPreconditions(ctx context.Context, requireHarness bool) error {
	if a.evicting {
		return errActorEvicting
	}
	if a.continuationReadOnly {
		return status.Error(codes.FailedPrecondition, "session continuation state requires read-only reconciliation")
	}
	if a.continuationOp != nil {
		if a.continuationOp.reconcileRequired {
			return status.Errorf(codes.FailedPrecondition, "%s: cannot roll back or redo while continuation reconciliation is pending", corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_RECONCILE_PENDING.String())
		}
		return status.Errorf(codes.FailedPrecondition, "%s: cannot roll back or redo while continuation switch is in progress", corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SESSION_BUSY.String())
	}
	if requireHarness && a.harness == nil {
		if a.onEnsureHarness != nil {
			return errHarnessDormant
		}
		return status.Error(codes.FailedPrecondition, "harness session is not initialized")
	}
	if a.session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING || strings.TrimSpace(a.session.ActiveTurnID) != "" {
		return status.Error(codes.FailedPrecondition, "cannot roll back or redo while a turn is running")
	}
	if len(a.delivery.steering) > 0 || a.delivery.boundary.stopping != "" {
		return status.Error(codes.FailedPrecondition, "cannot roll back or redo while delivery handoff is in progress")
	}
	if len(a.harnessApprovalIDs) > 0 {
		return status.Error(codes.FailedPrecondition, "cannot roll back or redo while approvals are pending")
	}
	if a.store != nil {
		if pending, err := a.store.ListPendingApprovals(ctx, a.sessionID); err == nil && len(pending) > 0 {
			return status.Error(codes.FailedPrecondition, "cannot roll back or redo while approvals are pending")
		}
	}
	return nil
}

func (a *SessionActor) handleRollbackSession(ctx context.Context, req *corev1.RollbackSessionRequest) (*corev1.RollbackSessionResponse, error) {
	if err := a.checkControlModeMutationAdmission(); err != nil {
		return nil, err
	}
	if a.rollback == nil {
		return nil, status.Error(codes.Unimplemented, "rollback is not available")
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()

	requireHarness := a.rollback.NeedsHarnessForRollback(req.GetMode())
	if err := a.ensureRollbackPreconditions(ctx, requireHarness); err != nil {
		return nil, err
	}
	if req.GetMode() != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY && a.activeSegmentID > 0 {
		if err := a.verifyRollbackWithinActiveSegment(ctx, req.GetTargetTurnId(), req.GetSteps()); err != nil {
			return nil, err
		}
	}

	out, err := a.rollback.Rollback(ctx, req.GetTargetTurnId(), req.GetSteps(), req.GetMode(), req.GetForce())
	if err != nil {
		return nil, mapDomainError(err)
	}

	a.touchActivity()
	a.session.LatestSeq = out.EventSeq
	a.session.UndoCount = out.UndoCount
	a.session.RedoCount = out.RedoCount
	if out.UpdatedExternalID != "" {
		a.session.ExternalSessionID = out.UpdatedExternalID
	}
	if out.EventFrame != nil && out.EventFrame.GetTimestampUnixMs() > 0 {
		a.session.UpdatedUnixMs = out.EventFrame.GetTimestampUnixMs()
	}
	if out.Mode != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
		a.recaps.cancelPending(a.sessionID, true)
		a.externalSubagents = make(map[string]*corev1.ExternalSubagentSnapshot)
		a.promptSuggestion = ""
		a.promptSuggestionTurnID = ""
		a.rebuildAskQuestionStateFromStore(ctx)
		a.publishRuntimeStateChanged()
	}

	if out.EventFrame != nil {
		a.recordAndFanout(out.EventFrame)
	}
	if out.Mode != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
		tsMs := a.session.UpdatedUnixMs
		if out.EventFrame != nil && out.EventFrame.GetTimestampUnixMs() > 0 {
			tsMs = out.EventFrame.GetTimestampUnixMs()
		}
		a.reconcilePlansAfterTimelineMutation(ctx, out.EventSeq, tsMs)
		a.rebuildContextAfterTimelineMutation(ctx, tsMs)
	}
	a.pauseDeliveries()
	a.reconcileEditDiffInActor(ctx)
	a.publishSessionRollbackNotice("session_rolled_back")

	summary := a.session.ToSummary()
	summary.HarnessCapabilities = a.capabilities()
	return &corev1.RollbackSessionResponse{
		Session:             summary,
		Seq:                 out.EventSeq,
		RolledBackTurns:     uint32(len(out.RolledBackTurnIDs)),
		RestoredPrompt:      out.RestoredPrompt,
		RestoredMentions:    out.RestoredMentions,
		RestoredAttachments: out.RestoredAttachments,
		RestoredFilesCount:  out.RestoredFilesCount,
		SkippedLargeFiles:   out.SkippedLargeFiles,
	}, nil
}

func (a *SessionActor) handleRedoSession(ctx context.Context, req *corev1.RedoSessionRequest) (*corev1.RedoSessionResponse, error) {
	if err := a.checkControlModeMutationAdmission(); err != nil {
		return nil, err
	}
	if a.rollback == nil {
		return nil, status.Error(codes.Unimplemented, "redo is not available")
	}
	a.refreshRollbackWorkspaceBinding()
	a.applyEffectiveRollbackLimits()

	requireHarness := a.rollback.NeedsHarnessForRedo(ctx, req.GetSteps())
	if err := a.ensureRollbackPreconditions(ctx, requireHarness); err != nil {
		return nil, err
	}

	out, err := a.rollback.Redo(ctx, req.GetSteps())
	if err != nil {
		return nil, mapDomainError(err)
	}

	a.touchActivity()
	a.session.LatestSeq = out.EventSeq
	a.session.UndoCount = out.UndoCount
	a.session.RedoCount = out.RedoCount
	if out.UpdatedExternalID != "" {
		a.session.ExternalSessionID = out.UpdatedExternalID
	}
	for _, frame := range out.EventFrames {
		if frame != nil {
			if frame.GetTimestampUnixMs() > 0 {
				a.session.UpdatedUnixMs = frame.GetTimestampUnixMs()
			}
			a.recordAndFanout(frame)
		}
	}
	if out.LastMode != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
		a.recaps.cancelPending(a.sessionID, true)
		a.promptSuggestion = ""
		a.promptSuggestionTurnID = ""
		a.rebuildAskQuestionStateFromStore(ctx)
		a.publishRuntimeStateChanged()
		a.reconcilePlansAfterTimelineMutation(ctx, out.EventSeq, a.session.UpdatedUnixMs)
		a.rebuildContextAfterTimelineMutation(ctx, a.session.UpdatedUnixMs)
	}
	a.pauseDeliveries()
	a.reconcileEditDiffInActor(ctx)
	a.publishSessionRollbackNotice("session_redone")

	summary := a.session.ToSummary()
	summary.HarnessCapabilities = a.capabilities()
	return &corev1.RedoSessionResponse{
		Session:            summary,
		Seq:                out.EventSeq,
		RedoneTurns:        out.RedoneTurns,
		RestoredFilesCount: out.RestoredFilesCount,
		RedoneMode:         out.LastMode,
	}, nil
}

func (a *SessionActor) reconcilePlansAfterTimelineMutation(ctx context.Context, revSeq uint64, tsMs int64) {
	ps, ok := a.store.(contracts.PlanStore)
	if !ok || ps == nil {
		return
	}
	rebuilt, err := ps.ListSessionPlans(ctx, a.sessionID)
	if err != nil {
		slog.Warn("reload rebuilt session_plans after rollback/redo failed",
			"session_id", a.sessionID,
			"error", sanitizeLogError(err),
		)
		return
	}
	if tsMs <= 0 {
		tsMs = time.Now().UnixMilli()
	}

	nextMap := make(map[string]*corev1.SessionPlanSnapshot, len(rebuilt))
	rebuiltNormalized := make([]*corev1.SessionPlanSnapshot, 0, len(rebuilt))
	for _, p := range rebuilt {
		if p == nil {
			continue
		}
		cp := proto.Clone(p).(*corev1.SessionPlanSnapshot)
		cp.PlanId = normalizeActorPlanID(cp.GetPlanId())
		cp.SubagentId = strings.TrimSpace(cp.GetSubagentId())
		if cp.Kind == corev1.PlanKind_PLAN_KIND_UNSPECIFIED {
			cp.Kind = corev1.PlanKind_PLAN_KIND_CHECKLIST
		}
		if revSeq > 0 && cp.Revision < revSeq {
			cp.Revision = revSeq
		}
		slot := planSlotKey(cp.SubagentId, cp.PlanId)
		nextMap[slot] = cp
		rebuiltNormalized = append(rebuiltNormalized, proto.Clone(cp).(*corev1.SessionPlanSnapshot))
	}
	sortSessionPlans(rebuiltNormalized)

	prevMap := a.activePlans
	a.activePlans = nextMap
	a.syncActivePlansMirror()

	// 通知原位复用的活跃执行驱动同步重置/重灌其内部 plan.Tracker / ClaudeTaskTracker（design/0075）。
	if syncable, ok := a.harness.(contracts.PlanSyncableSession); ok && syncable != nil {
		syncable.SyncPlansState(cloneSessionPlanSnapshots(rebuiltNormalized))
	}

	// 1. 广播本次回退/重做中被移除的计划槽位（Removed: true，Revision: out.EventSeq）。
	var removedSlots []string
	for slot := range prevMap {
		if _, exists := nextMap[slot]; !exists {
			removedSlots = append(removedSlots, slot)
		}
	}
	sort.Strings(removedSlots)
	for _, slot := range removedSlots {
		oldPlan := prevMap[slot]
		if oldPlan == nil {
			continue
		}
		rmSnap := &corev1.SessionPlanSnapshot{
			PlanId:        normalizeActorPlanID(oldPlan.GetPlanId()),
			SubagentId:    strings.TrimSpace(oldPlan.GetSubagentId()),
			Kind:          oldPlan.GetKind(),
			TurnId:        oldPlan.GetTurnId(),
			Revision:      revSeq,
			UpdatedUnixMs: tsMs,
		}
		a.fanoutLiveFrame(&corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			Seq:             0,
			TimestampUnixMs: tsMs,
			Event: &corev1.SessionServerFrame_PlanUpdated{
				PlanUpdated: &corev1.PlanUpdatedEvent{
					Plan:    rmSnap,
					Removed: true,
				},
			},
		})
	}

	// 2. 广播本次回退/重做中新增或内容发生变更的活跃计划槽位（Removed: false，Revision: out.EventSeq）。
	var changedSlots []string
	for slot, nextPlan := range nextMap {
		prevPlan, existed := prevMap[slot]
		if !existed || !planSnapshotContentEqual(prevPlan, nextPlan) {
			changedSlots = append(changedSlots, slot)
		}
	}
	sort.Strings(changedSlots)
	for _, slot := range changedSlots {
		planToSend := proto.Clone(nextMap[slot]).(*corev1.SessionPlanSnapshot)
		if revSeq > 0 {
			planToSend.Revision = revSeq
		}
		if a.projects != nil && a.session.ProjectID != "" {
			planToSend = translateSessionPlanForClient(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), planToSend)
		}
		a.fanoutLiveFrame(&corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			Seq:             0,
			TimestampUnixMs: tsMs,
			TurnId:          planToSend.GetTurnId(),
			Event: &corev1.SessionServerFrame_PlanUpdated{
				PlanUpdated: &corev1.PlanUpdatedEvent{
					Plan:    planToSend,
					Removed: false,
				},
			},
		})
	}
}

func planSnapshotContentEqual(a, b *corev1.SessionPlanSnapshot) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	ac := proto.Clone(a).(*corev1.SessionPlanSnapshot)
	bc := proto.Clone(b).(*corev1.SessionPlanSnapshot)
	ac.Revision = 0
	bc.Revision = 0
	return proto.Equal(ac, bc)
}

func (a *SessionActor) publishSessionRollbackNotice(action string) {
	if a.noticeBus == nil {
		return
	}
	a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
		SessionId:          a.sessionID,
		Action:             action,
		Title:              a.session.Title,
		TurnStatus:         a.session.TurnStatus,
		LatestSeq:          a.session.LatestSeq,
		WaitingForDecision: a.waitingForDecision,
		EditDiff:           a.session.ToSummary().GetEditDiff(),
	})
}

// verifyRollbackWithinActiveSegment 在对话回退前校验全部待回退轮次必须归属于当前活跃运行段，
// 严禁跨渠道切换边界静默截断历史运行段。
func (a *SessionActor) verifyRollbackWithinActiveSegment(ctx context.Context, targetTurnID string, steps uint32) error {
	const crossSegmentMsg = "无法直接回退到切换渠道之前的轮次，当前仅支持回退本次切换后的对话。"
	cs, ok := a.store.(contracts.ContinuationStore)
	if !ok || cs == nil {
		return nil
	}
	trimmedTarget := strings.TrimSpace(targetTurnID)
	if trimmedTarget != "" {
		ts, err := cs.GetTurnSegment(ctx, a.sessionID, trimmedTarget)
		if err != nil {
			return mapDomainError(err)
		}
		if ts != nil && ts.SegmentID != a.activeSegmentID {
			return status.Error(codes.FailedPrecondition, crossSegmentMsg)
		}
	}
	activeMsgs, err := a.store.ListAllActiveMessages(ctx, a.sessionID)
	if err != nil {
		return mapDomainError(err)
	}
	// 按主线用户消息出现顺序提取有序轮次 ID（与 RollbackCoordinator.groupActiveUserTurns 保持一致）。
	var turnOrder []string
	seen := make(map[string]struct{})
	for _, m := range activeMsgs {
		if m == nil || m.Role != corev1.MessageRole_MESSAGE_ROLE_USER {
			continue
		}
		tid := strings.TrimSpace(m.TurnID)
		if tid == "" {
			continue
		}
		if _, dup := seen[tid]; dup {
			continue
		}
		seen[tid] = struct{}{}
		turnOrder = append(turnOrder, tid)
	}
	if len(turnOrder) == 0 {
		return nil
	}

	cutIdx := -1
	if trimmedTarget != "" {
		for i, tid := range turnOrder {
			if tid == trimmedTarget {
				cutIdx = i
				break
			}
		}
	} else {
		n := int(steps)
		if n <= 0 {
			n = 1
		}
		if n >= len(turnOrder) {
			cutIdx = 0
		} else {
			cutIdx = len(turnOrder) - n
		}
	}
	if cutIdx < 0 || cutIdx >= len(turnOrder) {
		return nil
	}
	for i := cutIdx; i < len(turnOrder); i++ {
		ts, gErr := cs.GetTurnSegment(ctx, a.sessionID, turnOrder[i])
		if gErr != nil {
			return mapDomainError(gErr)
		}
		if ts != nil && ts.SegmentID != a.activeSegmentID {
			return status.Error(codes.FailedPrecondition, crossSegmentMsg)
		}
	}
	return nil
}

// segmentExpectedStore 包装 contracts.Store，在回退与重做写事务中自动注入当前活跃段号 ExpectedSegmentID，
// 确保跨段并发或过期句柄无法越权改写活跃运行段记录。
type segmentExpectedStore struct {
	contracts.Store
	activeSegmentFn func() uint64
}

// CommitRollbackTx 实现 [contracts.RollbackStore]，自动补全当前活跃段号后委托底层存储提交回退事务。
func (s *segmentExpectedStore) CommitRollbackTx(ctx context.Context, params contracts.CommitRollbackParams) (uint64, error) {
	if params.ExpectedSegmentID == 0 && s.activeSegmentFn != nil {
		params.ExpectedSegmentID = s.activeSegmentFn()
	}
	return s.Store.CommitRollbackTx(ctx, params)
}

// CommitRedoTx 实现 [contracts.RollbackStore]，自动补全当前活跃段号后委托底层存储提交重做事务。
func (s *segmentExpectedStore) CommitRedoTx(ctx context.Context, params contracts.CommitRedoParams) (uint64, error) {
	if params.ExpectedSegmentID == 0 && s.activeSegmentFn != nil {
		params.ExpectedSegmentID = s.activeSegmentFn()
	}
	return s.Store.CommitRedoTx(ctx, params)
}

// ClearTurnCheckpointsExternalOnlyTx 仅清理指定回合的外部预分叉快照并入队异步清理，不改写工作区文件检查点。
func (s *segmentExpectedStore) ClearTurnCheckpointsExternalOnlyTx(
	ctx context.Context,
	sessionID string,
	turnIDs []string,
	purges []contracts.PendingExternalPurge,
) error {
	if cleaner, ok := s.Store.(interface {
		ClearTurnCheckpointsExternalOnlyTx(context.Context, string, []string, []contracts.PendingExternalPurge) error
	}); ok {
		return cleaner.ClearTurnCheckpointsExternalOnlyTx(ctx, sessionID, turnIDs, purges)
	}
	return s.Store.MarkTurnCheckpointsPurgedTx(ctx, sessionID, turnIDs, false, purges)
}

func (a *SessionActor) buildRollbackCoordinator(rec contracts.SessionRecord, h contracts.HarnessSession) contracts.SessionRollbackCoordinator {
	if a == nil || a.rollbackFactory == nil {
		return nil
	}
	maxCP := a.resolveEffectiveMaxCheckpoints()
	var wrappedStore contracts.Store
	if a.store != nil {
		wrappedStore = &segmentExpectedStore{
			Store:           a.store,
			activeSegmentFn: a.ActiveSegmentID,
		}
	}
	coord := a.rollbackFactory.NewCoordinator(
		rec.SessionID,
		rec.HarnessKind,
		extractRollbackStrategy(h),
		wrappedStore,
		maxCP,
		a.onPurgeQueued,
	)
	if coord != nil && a.onResolveHeavyPreForkMaxCheckpoints != nil {
		coord.SetHeavyPreForkMaxCheckpoints(a.onResolveHeavyPreForkMaxCheckpoints())
	}
	if coord != nil && a.workspaceCheckpointer != nil {
		coord.SetWorkspace(buildActorWorkspaceScope(rec), a.workspaceCheckpointer)
	}
	return coord
}
