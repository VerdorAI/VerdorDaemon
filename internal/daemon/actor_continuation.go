package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// SessionActor 跨渠道接续串行状态机与原子换段（design/0050 §3.3）
// ==============================

type inFlightContinuation struct {
	operationID         string
	clientID            string
	sourceSegmentID     uint64
	targetSegmentID     uint64
	mode                corev1.ContinuationMode
	phase               corev1.ContinuationPhase
	targetTurnID        string
	requestDigestSHA256 string
	cancel              context.CancelFunc
	reconcileRequired   bool
	done                chan struct{}
}

type continuationCheckReq struct {
	ctx               context.Context
	expectedSegmentID uint64
	respCh            chan continuationCheckResp
}

type continuationCheckResp struct {
	session         contracts.SessionRecord
	activeSegmentID uint64
	segmentCount    uint32
	topoEpoch       uint64
	err             error
}

type continuationBeginReq struct {
	ctx                     context.Context
	operationID             string
	clientID                string
	mode                    corev1.ContinuationMode
	expectedSourceSegmentID uint64
	requestDigestSHA256     string
	targetTurnID            string
	prepareParams           contracts.PrepareContinuationSegmentParams
	cancel                  context.CancelFunc
	verifyDriftFn           func(ctx context.Context, rec contracts.SessionRecord, topoEpoch uint64) error
	respCh                  chan continuationBeginResp
}

type continuationBeginResp struct {
	sourceSegmentID uint64
	targetSegmentID uint64
	operation       *contracts.ContinuationOperationRecord
	session         contracts.SessionRecord
	duplicate       bool
	doneCh          chan struct{}
	err             error
}

type continuationUpdateReq struct {
	operationID string
	phase       corev1.ContinuationPhase
	operation   *corev1.ContinuationOperation
	clearCancel bool
	respCh      chan error
}

type continuationCommitReq struct {
	ctx                context.Context
	operationID        string
	targetSegment      uint64
	targetTurnID       string
	userTurnSeq        uint64
	priorRedoStackJSON string
	updatedSession     *contracts.SessionRecord
	candHarness        contracts.HarnessSession
	candMCPToken       string
	staticBaseline     *ContextStaticBaseline
	skillsInjected     bool
	committedFrame     *corev1.SessionServerFrame
	userTurnFrame      *corev1.SessionServerFrame
	bufferedEvents     []contracts.CanonicalEvent
	respCh             chan error
}

type continuationAbortReq struct {
	operationID string
	phase       corev1.ContinuationPhase
	operation   *corev1.ContinuationOperation
	respCh      chan error
}

type continuationCancelReq struct {
	ctx              context.Context
	operationID      string
	abandonReconcile bool
	respCh           chan continuationCancelResp
}

type continuationCancelResp struct {
	phase    corev1.ContinuationPhase
	released bool
	waitCh   chan struct{}
	err      error
}

// CheckContinuationReady 在 Actor 主循环内串行校验会话是否满足发起跨渠道接续的前置条件，
// 返回权威会话快照、当前活跃段号与拓扑代次。
func (a *SessionActor) CheckContinuationReady(ctx context.Context, expectedSegmentID uint64) (continuationCheckResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan continuationCheckResp, 1)
	select {
	case a.contCheckCh <- continuationCheckReq{
		ctx:               ctx,
		expectedSegmentID: expectedSegmentID,
		respCh:            respCh,
	}:
	case <-a.doneCh:
		if a.isEvicting() {
			return continuationCheckResp{}, errActorEvicting
		}
		return continuationCheckResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return continuationCheckResp{}, mapDomainError(ctx.Err())
	}
	select {
	case res := <-respCh:
		return res, res.err
	case <-a.doneCh:
		if a.isEvicting() {
			return continuationCheckResp{}, errActorEvicting
		}
		return continuationCheckResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return continuationCheckResp{}, mapDomainError(ctx.Err())
	}
}

// BeginContinuation 在 Actor 主循环内串行执行幂等检查、空闲与漂移复核、候选段事务登记并独占发送权。
func (a *SessionActor) BeginContinuation(req continuationBeginReq) (continuationBeginResp, error) {
	if req.ctx == nil {
		req.ctx = context.Background()
	}
	req.respCh = make(chan continuationBeginResp, 1)
	select {
	case a.contBeginCh <- req:
	case <-a.doneCh:
		if a.isEvicting() {
			return continuationBeginResp{}, errActorEvicting
		}
		return continuationBeginResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-req.ctx.Done():
		return continuationBeginResp{}, mapDomainError(req.ctx.Err())
	}
	select {
	case res := <-req.respCh:
		return res, res.err
	case <-a.doneCh:
		if a.isEvicting() {
			return continuationBeginResp{}, errActorEvicting
		}
		return continuationBeginResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-req.ctx.Done():
		return continuationBeginResp{}, mapDomainError(req.ctx.Err())
	}
}

// UpdateContinuationPhase 在 Actor 主循环内推进在途接续阶段并向所有订阅者推送 ContinuationUpdatedEvent。
func (a *SessionActor) UpdateContinuationPhase(
	ctx context.Context,
	operationID string,
	phase corev1.ContinuationPhase,
	opProto *corev1.ContinuationOperation,
	clearCancel bool,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	select {
	case a.contUpdateCh <- continuationUpdateReq{
		operationID: operationID,
		phase:       phase,
		operation:   opProto,
		clearCancel: clearCancel,
		respCh:      respCh,
	}:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// CommitContinuationSwitch 在 SQLite 原子换段事务提交成功后，于 Actor 主循环内原子切换段号、代次、
// 底层 Harness 与 MCP Token 镜像，按序广播标记与首轮消息并重放候选段缓冲事件，最后异步回收源段资源。
func (a *SessionActor) CommitContinuationSwitch(req continuationCommitReq) error {
	if req.ctx == nil {
		req.ctx = context.Background()
	}
	req.respCh = make(chan error, 1)
	select {
	case a.contCommitCh <- req:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-req.ctx.Done():
		return mapDomainError(req.ctx.Err())
	}
	select {
	case err := <-req.respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-req.ctx.Done():
		return mapDomainError(req.ctx.Err())
	}
}

// AbortContinuation 在换段失败、取消或转入人工核对态时，在 Actor 主循环内收敛状态并广播更新事件。
func (a *SessionActor) AbortContinuation(
	ctx context.Context,
	operationID string,
	phase corev1.ContinuationPhase,
	opProto *corev1.ContinuationOperation,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	select {
	case a.contAbortCh <- continuationAbortReq{
		operationID: operationID,
		phase:       phase,
		operation:   opProto,
		respCh:      respCh,
	}:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// CancelContinuation 在 Actor 主循环内尝试取消未投递换段或放弃 reconcile_required 核对态。
func (a *SessionActor) CancelContinuation(ctx context.Context, operationID string, abandonReconcile bool) (continuationCancelResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan continuationCancelResp, 1)
	select {
	case a.contCancelCh <- continuationCancelReq{
		ctx:              ctx,
		operationID:      operationID,
		abandonReconcile: abandonReconcile,
		respCh:           respCh,
	}:
	case <-a.doneCh:
		if a.isEvicting() {
			return continuationCancelResp{}, errActorEvicting
		}
		return continuationCancelResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return continuationCancelResp{}, mapDomainError(ctx.Err())
	}
	select {
	case res := <-respCh:
		return res, res.err
	case <-a.doneCh:
		if a.isEvicting() {
			return continuationCancelResp{}, errActorEvicting
		}
		return continuationCancelResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return continuationCancelResp{}, mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有 Actor 主循环接续处理器
// ==============================

func (a *SessionActor) hasUnsettledDeliveriesInLoop(ctx context.Context) bool {
	if len(a.delivery.pending) > 0 ||
		len(a.delivery.steering) > 0 ||
		len(a.delivery.boundary.items) > 0 ||
		a.delivery.boundary.stopping != "" ||
		len(a.delivery.engineSteer) > 0 ||
		len(a.delivery.engineFollow) > 0 ||
		len(a.queuedTurns) > 0 {
		return true
	}
	if a.delivery.store != nil {
		rows, err := a.delivery.store.ListDeliveries(ctx, a.sessionID)
		if err != nil {
			return true
		}
		for _, r := range rows {
			switch r.State {
			case "pending", "dispatching", "unknown":
				return true
			}
		}
	}
	return false
}

func (a *SessionActor) validateContinuationEligibilityInLoop(ctx context.Context, expectedSegmentID uint64) error {
	locale := continuationLocaleFromContext(ctx)
	if a.evicting {
		return errActorEvicting
	}
	if a.continuationReadOnly {
		return status.Error(codes.FailedPrecondition, "session continuation state requires read-only reconciliation")
	}
	if a.session.ArchivedUnixMs != 0 {
		return archivedSessionReadOnlyError(ctx, "archived session cannot switch channels")
	}
	if a.subSessionDepth != 0 || a.parentSessionID != "" || a.currentControlMode() != corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD {
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_CONTROL_MODE_BLOCKED, continuationText(locale, "control_mode_blocked"))
	}
	if a.continuationOp != nil {
		if a.continuationOp.reconcileRequired {
			return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_RECONCILE_PENDING, continuationText(locale, "reconcile_pending_wait"))
		}
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SESSION_BUSY, continuationText(locale, "session_switching"))
	}
	if a.session.ActiveTurnID != "" || a.session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING {
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SESSION_BUSY, continuationText(locale, "turn_running"))
	}
	if len(a.activeToolCalls) > 0 || a.pendingModeSwitch != nil || a.pendingWorkspaceSync != nil || a.hasPendingApprovalsInLoop() {
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SESSION_BUSY, continuationText(locale, "tools_or_approvals_pending"))
	}
	if a.hasUnsettledDeliveriesInLoop(ctx) {
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_QUEUE_NON_EMPTY, continuationText(locale, "queue_non_empty"))
	}
	if expectedSegmentID > 0 && a.activeSegmentID > 0 && expectedSegmentID != a.activeSegmentID {
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_HISTORY_DRIFT, continuationText(locale, "history_or_project_drift"))
	}
	return nil
}

func (a *SessionActor) handleCheckContinuationReady(req continuationCheckReq) continuationCheckResp {
	if err := a.validateContinuationEligibilityInLoop(req.ctx, req.expectedSegmentID); err != nil {
		return continuationCheckResp{err: err}
	}
	recCopy := a.session
	recCopy.ConfigOptions = contracts.CloneSessionConfigOptions(a.session.ConfigOptions)
	topoEpoch, _ := a.overlayAuthoritativeProjectState(&recCopy)
	return continuationCheckResp{
		session:         recCopy,
		activeSegmentID: a.activeSegmentID,
		segmentCount:    a.segmentCount,
		topoEpoch:       topoEpoch,
	}
}

func (a *SessionActor) handleBeginContinuation(req continuationBeginReq) continuationBeginResp {
	if a.evicting {
		return continuationBeginResp{err: errActorEvicting}
	}
	if a.continuationReadOnly {
		return continuationBeginResp{err: status.Error(codes.FailedPrecondition, "session continuation state requires read-only reconciliation")}
	}

	cs, ok := a.store.(contracts.ContinuationStore)
	if !ok || cs == nil {
		return continuationBeginResp{err: status.Error(codes.Unimplemented, "continuation store is unavailable")}
	}

	// 1. 幂等校验：优先查数据库账本与在途状态。
	locale := continuationLocaleFromContext(req.ctx)
	if existing, err := cs.GetContinuationOperation(req.ctx, a.sessionID, req.operationID); err == nil && existing != nil {
		if existing.RequestDigestSHA256 == req.requestDigestSHA256 {
			return continuationBeginResp{
				sourceSegmentID: existing.SourceSegmentID,
				targetSegmentID: existing.TargetSegmentID,
				operation:       existing,
				duplicate:       true,
			}
		}
		return continuationBeginResp{
			err: continuationStatusError(codes.AlreadyExists, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_IDEMPOTENCY_CONFLICT, continuationText(locale, "idempotency_conflict")),
		}
	} else if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return continuationBeginResp{err: mapDomainError(err)}
	}

	if a.continuationOp != nil && a.continuationOp.operationID == req.operationID {
		if a.continuationOp.requestDigestSHA256 != req.requestDigestSHA256 {
			return continuationBeginResp{
				err: continuationStatusError(codes.AlreadyExists, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_IDEMPOTENCY_CONFLICT, continuationText(locale, "idempotency_conflict")),
			}
		}
		return continuationBeginResp{
			sourceSegmentID: a.continuationOp.sourceSegmentID,
			targetSegmentID: a.continuationOp.targetSegmentID,
			operation: &contracts.ContinuationOperationRecord{
				SessionID:           a.sessionID,
				OperationID:         a.continuationOp.operationID,
				ClientID:            a.continuationOp.clientID,
				SourceSegmentID:     a.continuationOp.sourceSegmentID,
				TargetSegmentID:     a.continuationOp.targetSegmentID,
				Mode:                a.continuationOp.mode,
				Phase:               a.continuationOp.phase,
				TargetTurnID:        a.continuationOp.targetTurnID,
				RequestDigestSHA256: a.continuationOp.requestDigestSHA256,
				UpdatedUnixMs:       time.Now().UnixMilli(),
			},
			duplicate: true,
		}
	}

	// 2. 复核顶层用户主导、空闲态、队列清空与段号一致。
	if err := a.validateContinuationEligibilityInLoop(req.ctx, req.expectedSourceSegmentID); err != nil {
		return continuationBeginResp{err: err}
	}

	recCopy := a.session
	recCopy.ConfigOptions = contracts.CloneSessionConfigOptions(a.session.ConfigOptions)
	topoEpoch, _ := a.overlayAuthoritativeProjectState(&recCopy)

	// 3. 在 Actor 串行锁内复核项目版本与历史版本未漂移。
	if req.verifyDriftFn != nil {
		if err := req.verifyDriftFn(req.ctx, recCopy, topoEpoch); err != nil {
			return continuationBeginResp{err: err}
		}
	}

	// 4. 在单一 SQLite 事务内（必要时懒建第 1 段）登记 preparing 目标段与 opening_target 账本。
	prepRes, err := cs.PrepareContinuationSegmentTx(req.ctx, req.prepareParams)
	if err != nil {
		if errors.Is(err, contracts.ErrAlreadyExists) {
			return continuationBeginResp{
				err: continuationStatusError(codes.AlreadyExists, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_IDEMPOTENCY_CONFLICT, err.Error()),
			}
		}
		return continuationBeginResp{err: mapDomainError(err)}
	}
	if prepRes.Duplicate {
		return continuationBeginResp{
			sourceSegmentID: prepRes.SourceSegmentID,
			targetSegmentID: prepRes.TargetSegmentID,
			operation:       prepRes.Operation,
			duplicate:       true,
		}
	}

	// 5. 同步 Actor 初始段号（首次懒回填后 activeSegmentID 变为 1）并抢占发送权。
	if a.activeSegmentID == 0 {
		a.activeSegmentID = prepRes.SourceSegmentID
		if a.harnessPumpSegID != nil {
			a.harnessPumpSegID.Store(a.activeSegmentID)
		}
		if a.segmentCount == 0 {
			a.segmentCount = 1
		}
		a.session.ActiveSegmentID = a.activeSegmentID
		a.session.SegmentCount = a.segmentCount
		a.setSegmentAndProviderMirrors(
			a.session.ProviderID,
			a.session.AccountID,
			a.session.HarnessKind,
			a.session.ModelID,
			a.activeSegmentID,
			a.segmentCount,
		)
	}

	doneCh := make(chan struct{})
	a.continuationOp = &inFlightContinuation{
		operationID:         req.operationID,
		clientID:            req.clientID,
		sourceSegmentID:     prepRes.SourceSegmentID,
		targetSegmentID:     prepRes.TargetSegmentID,
		mode:                req.mode,
		phase:               prepRes.Operation.Phase,
		targetTurnID:        req.targetTurnID,
		requestDigestSHA256: req.requestDigestSHA256,
		cancel:              req.cancel,
		done:                doneCh,
	}
	a.session.PendingContinuationID = req.operationID
	a.session.ContinuationState = prepRes.Operation.Phase
	a.touchActivity()

	a.broadcastContinuationUpdated(prepRes.Operation.ToProto(nil))

	return continuationBeginResp{
		sourceSegmentID: prepRes.SourceSegmentID,
		targetSegmentID: prepRes.TargetSegmentID,
		operation:       prepRes.Operation,
		session:         recCopy,
		doneCh:          doneCh,
	}
}

func (a *SessionActor) handleUpdateContinuationPhase(req continuationUpdateReq) error {
	if a.continuationOp == nil || a.continuationOp.operationID != req.operationID {
		return fmt.Errorf("%w: continuation operation %q is no longer active", contracts.ErrPreconditionFailed, req.operationID)
	}
	a.continuationOp.phase = req.phase
	if req.clearCancel {
		a.continuationOp.cancel = nil
	}
	a.session.ContinuationState = req.phase
	a.touchActivity()
	if req.operation != nil {
		a.broadcastContinuationUpdated(req.operation)
	}
	return nil
}

func (a *SessionActor) handleCommitContinuationSwitch(req continuationCommitReq) error {
	if a.continuationOp == nil || a.continuationOp.operationID != req.operationID {
		return fmt.Errorf("%w: continuation operation %q is no longer active", contracts.ErrPreconditionFailed, req.operationID)
	}
	oldOp := a.continuationOp
	oldHarness := a.harness
	oldMCPToken := a.activeMCPToken

	// 1. 原子推进代次与运行段号，立即隔离源段旧驱动的一切迟到帧。
	a.harnessGen++
	a.activeSegmentID = req.targetSegment

	if req.updatedSession != nil {
		prevTitle := a.Title()
		prevRenamed := a.IsUserRenamed()
		a.session = *req.updatedSession
		a.session.Title = prevTitle
		a.session.UserRenamed = prevRenamed
	}
	if a.session.ActiveSegmentID == 0 {
		a.session.ActiveSegmentID = req.targetSegment
	}
	if a.session.SegmentCount < uint32(req.targetSegment) {
		a.session.SegmentCount = uint32(req.targetSegment)
	}
	a.segmentCount = a.session.SegmentCount
	a.session.PendingContinuationID = ""
	a.session.ContinuationState = corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED
	// 跨渠道续接开启新段首轮即产生新时间线分支，内存态同步清零 RedoCount/RedoStackJSON（BUG 0124）。
	a.session.RedoCount = 0
	a.session.RedoStackJSON = "[]"

	// 2. 刷新跨协程只读镜像与底层 Harness 绑定。
	a.setSegmentAndProviderMirrors(
		a.session.ProviderID,
		a.session.AccountID,
		a.session.HarnessKind,
		a.session.ModelID,
		a.activeSegmentID,
		a.segmentCount,
	)
	a.setActiveTurnID(a.session.ActiveTurnID)
	a.setPermissionModeMirror(a.session.ConfigOptions)
	a.activeMCPToken = req.candMCPToken
	if req.candMCPToken != "" {
		registerSinkSessionSecret(a.bgSink, a.sessionID, req.candMCPToken)
	}
	if oldHarness != nil {
		a.convergeExternalSubagentsOnHarnessClosed(req.ctx, "harness_closed")
		a.scheduleReconcileHarnessClosed("harness_closed", true)
	}

	a.metaMu.Lock()
	a.harness = req.candHarness
	if req.candHarness != nil {
		if caps := req.candHarness.Capabilities(); caps != nil {
			a.capsMirror = proto.Clone(caps).(*corev1.HarnessCapabilities)
			a.session.HarnessCapabilities = proto.Clone(caps).(*corev1.HarnessCapabilities)
		}
	}
	a.metaMu.Unlock()

	// 3. 重建适配新渠道 HarnessKind 的回退协调器，并为新段首轮记录段内第 1 轮检查点（若支持）。
	a.rollback = a.buildRollbackCoordinator(a.session, req.candHarness)
	if a.rollback != nil && req.targetTurnID != "" {
		stageDiscardedRedoStack(a.rollback, req.priorRedoStackJSON)
		a.refreshRollbackWorkspaceBinding()
		a.applyEffectiveRollbackLimits()
		_ = a.rollback.PrepareTurn(req.ctx, 0, req.targetTurnID, req.userTurnSeq)
	}

	// 4. 重置本轮流式状态机与待办任务，释放发送权；同步切换新段上下文构成账本并彻底清零旧段压缩锚点与水位。
	if a.session.CompactedThroughSeq != 0 || a.session.CompactionSummary != "" {
		a.session.CompactedThroughSeq = 0
		a.session.CompactionSummary = ""
		if enhStore, ok := a.store.(contracts.SessionPlatformEnhancementStore); ok && enhStore != nil {
			_ = enhStore.UpdateSessionCompaction(req.ctx, a.sessionID, 0, "")
		}
	}
	a.lastCommittedMsgSeq = 0
	a.resetCompactedCycleLocked()
	if req.staticBaseline != nil {
		a.contextTracker = NewContextCompositionTracker(*req.staticBaseline)
	} else {
		a.contextTracker = nil
	}
	a.initialSkillsInjected = req.skillsInjected
	a.setLastContextWindow(nil)
	if req.userTurnFrame != nil {
		if utc := req.userTurnFrame.GetUserTurnCommitted(); utc != nil {
			uBlocks := make([]*corev1.ContentBlock, 0, 1+len(utc.GetAttachments()))
			if utc.GetPrompt() != "" {
				uBlocks = append(uBlocks, &corev1.ContentBlock{
					Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: utc.GetPrompt()}},
				})
			}
			for _, att := range utc.GetAttachments() {
				uBlocks = append(uBlocks, &corev1.ContentBlock{
					Block: &corev1.ContentBlock_Attachment{Attachment: att},
				})
			}
			a.recordUserTurnInContextTracker(&contracts.StoredMessage{
				MessageID: utc.GetMessageId(),
				SessionID: a.sessionID,
				TurnID:    req.targetTurnID,
				Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
				Blocks:    uBlocks,
				Seq:       req.userTurnSeq,
				SegmentID: req.targetSegment,
			}, "", "")
		}
	}
	// 按 design/0075 跨渠道换段故意保留既有 a.activePlans 内存投影，直至新引擎首次覆盖更新或显式清空。
	a.acc.reset(req.targetTurnID)
	a.turnUsageEmitted = false
	a.activeToolCalls = make(map[string]struct{})
	if req.targetTurnID != "" {
		a.beginEditDiffTurnTracking(context.Background(), time.Now().UnixMilli())
	}
	a.boundApprovalToolCallIDs = make(map[string]string)
	a.harnessApprovalIDs = make(map[string]struct{})
	a.pendingExternalApprovalIDs = make(map[string]struct{})
	a.externalSubagents = make(map[string]*corev1.ExternalSubagentSnapshot)
	a.externalSubagentOriginTurns = make(map[string]string)
	a.syncExternalSubagentsMirror()
	a.resetTurnForegroundTracking(time.Now().UnixMilli(), req.targetTurnID != "")
	a.pendingModeSwitch = nil
	a.pendingWorkspaceSync = nil
	a.stopWorkspaceSyncTimer()
	a.promptSuggestion = ""
	a.promptSuggestionTurnID = ""
	a.lastSettledTurnID = ""
	a.continuationOp = nil
	if oldOp.done != nil {
		close(oldOp.done)
	}
	a.touchActivity()
	a.publishRuntimeStateChanged()

	// 5. 严格按序广播：ContinuationCommittedEvent -> UserTurnCommittedEvent -> 候选段首轮缓冲事件。
	if req.committedFrame != nil {
		a.recordAndFanout(req.committedFrame)
	}
	if req.userTurnFrame != nil {
		a.recordAndFanout(req.userTurnFrame)
	}
	for _, ev := range req.bufferedEvents {
		a.handleHarnessEvent(ev)
	}

	// 6. 接入新段事件泵。
	if req.candHarness != nil {
		a.startHarnessEventPump(req.candHarness.Events())
	}

	// 7. 通知全局会话列表刷新。
	if a.noticeBus != nil {
		a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:       a.sessionID,
			Action:          "continuation_committed",
			Title:           a.session.Title,
			TurnStatus:      a.session.TurnStatus,
			LatestSeq:       a.session.LatestSeq,
			ForegroundPhase: a.foregroundPhase,
		})
	}

	// 8. 异步优雅关闭源段旧 HarnessSession 并按精确旧令牌吊销源段 MCP Token。
	if oldHarness != nil || oldMCPToken != "" {
		go func(h contracts.HarnessSession, tok string) {
			if h != nil {
				closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = h.Close(closeCtx)
				cancel()
			}
			if a.onHibernateCleanup != nil && tok != "" {
				a.onHibernateCleanup(a.sessionID, tok)
			} else if tok != "" {
				unregisterSinkSessionSecret(a.bgSink, a.sessionID, tok)
			}
		}(oldHarness, oldMCPToken)
	}
	return nil
}

func (a *SessionActor) handleAbortContinuation(req continuationAbortReq) error {
	if a.continuationOp == nil || a.continuationOp.operationID != req.operationID {
		return nil
	}
	op := a.continuationOp
	if req.phase == corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
		op.phase = corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED
		op.reconcileRequired = true
		op.cancel = nil
		a.session.PendingContinuationID = req.operationID
		a.session.ContinuationState = corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED
		if op.done != nil {
			close(op.done)
			op.done = nil
		}
	} else {
		a.continuationOp = nil
		a.session.PendingContinuationID = ""
		a.session.ContinuationState = corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED
		if op.done != nil {
			close(op.done)
		}
	}
	a.touchActivity()
	if req.operation != nil {
		a.broadcastContinuationUpdated(req.operation)
	}
	return nil
}

func (a *SessionActor) handleCancelContinuationInLoop(req continuationCancelReq) continuationCancelResp {
	if a.continuationOp == nil {
		return continuationCancelResp{
			phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED,
			released: false,
		}
	}
	if req.operationID != "" && a.continuationOp.operationID != req.operationID {
		return continuationCancelResp{
			phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED,
			released: false,
		}
	}

	op := a.continuationOp
	switch op.phase {
	case corev1.ContinuationPhase_CONTINUATION_PHASE_PREPARING,
		corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET:
		if op.cancel != nil {
			op.cancel()
		}
		return continuationCancelResp{
			phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			released: true,
			waitCh:   op.done,
		}

	case corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING:
		// 已进入 dispatching 阶段，绝不伪报已撤回，返回实际阶段。
		return continuationCancelResp{
			phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING,
			released: false,
		}

	case corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED:
		if !req.abandonReconcile {
			return continuationCancelResp{
				phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED,
				released: false,
			}
		}
		cs, ok := a.store.(contracts.ContinuationStore)
		if !ok || cs == nil {
			return continuationCancelResp{
				err: status.Error(codes.Unimplemented, "continuation store unavailable"),
			}
		}
		nowMs := time.Now().UnixMilli()
		abandonedMsg := continuationText(continuationLocaleFromContext(req.ctx), "reconcile_abandoned")
		// 仅将候选段置为 isolated 并释放发送权，绝不销毁未知远端句柄、不覆盖源段。
		if err := cs.FailOrIsolateContinuationTx(
			req.ctx,
			a.sessionID,
			op.operationID,
			op.targetSegmentID,
			corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
			abandonedMsg,
			nil,
			nowMs,
		); err != nil {
			return continuationCancelResp{err: mapDomainError(err)}
		}
		a.continuationOp = nil
		a.session.PendingContinuationID = ""
		a.session.ContinuationState = corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED
		a.touchActivity()

		opProto := &corev1.ContinuationOperation{
			SessionId:       a.sessionID,
			OperationId:     op.operationID,
			SourceSegmentId: op.sourceSegmentID,
			TargetSegmentId: op.targetSegmentID,
			Mode:            op.mode,
			Phase:           corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			TargetTurnId:    op.targetTurnID,
			ErrorMessage:    abandonedMsg,
			UpdatedUnixMs:   nowMs,
		}
		a.broadcastContinuationUpdated(opProto)
		return continuationCancelResp{
			phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			released: true,
		}

	default:
		return continuationCancelResp{
			phase:    op.phase,
			released: false,
		}
	}
}

func (a *SessionActor) broadcastContinuationUpdated(op *corev1.ContinuationOperation) {
	if op == nil {
		return
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		Seq:             0,
		TimestampUnixMs: time.Now().UnixMilli(),
		TurnId:          op.GetTargetTurnId(),
		Event: &corev1.SessionServerFrame_ContinuationUpdated{
			ContinuationUpdated: &corev1.ContinuationUpdatedEvent{
				Operation: proto.Clone(op).(*corev1.ContinuationOperation),
			},
		},
	}
	a.fanoutLiveFrame(frame)
}

func continuationStatusError(code codes.Code, errCode corev1.ContinuationErrorCode, msg string) error {
	trimmed := strings.TrimSpace(msg)
	if errCode == corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED {
		return status.Error(code, trimmed)
	}
	if trimmed == "" {
		return status.Error(code, errCode.String())
	}
	return status.Errorf(code, "%s: %s", errCode.String(), trimmed)
}
