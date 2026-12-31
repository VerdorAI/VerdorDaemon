package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 跨渠道对话接续池级选项、6 个 RPC 与四大崩溃点恢复（design/0050）
// ==============================

const (
	defaultContinuationAcceptTimeout    = 30 * time.Second
	defaultContinuationReconcileTimeout = 10 * time.Second
	defaultContinuationStartupTimeout   = 8 * time.Second
)

// ContinuationSummarizer 定义跨渠道接续摘要所需的平台摘要只读探针与授权签发接口（由 *platformai.Runner 实现）。
type ContinuationSummarizer interface {
	continuationSummaryRunner
	// InspectContextSummary 探测当前平台摘要模型是否已配置可用，并返回脱敏后的摘要接收方信息。
	InspectContextSummary(ctx context.Context) (*platformai.ContextSummaryRecipient, error)
}

// WithContinuationSummarizer 注入平台摘要服务，供 PrepareContinuation 披露接收方与 GenerateContinuationSummary 流式总结。
func WithContinuationSummarizer(summarizer ContinuationSummarizer) PoolOption {
	return func(p *DaemonCorePool) {
		p.continuationSummarizer = summarizer
	}
}

// WithContinuationEnabled 控制跨渠道对话接续功能开关（默认开启，支持灰度关闭）。
func WithContinuationEnabled(enabled bool) PoolOption {
	return func(p *DaemonCorePool) {
		p.continuationEnabled = enabled
	}
}

// WithContinuationAcceptTimeout 覆盖目标候选段首轮接纳握手超时（测试可注入短超时验证超时核对路径）。
func WithContinuationAcceptTimeout(d time.Duration) PoolOption {
	return func(p *DaemonCorePool) {
		if d > 0 {
			p.continuationAcceptTimeout = d
		}
	}
}

// PrepareContinuation 在本机只读一致性事务中提取当前有效历史、执行统一净化与预算核算、
// 解析目标与摘要服务接收方指纹，并生成短期强绑定的 preview_id（绝不产生外发副作用）。
func (p *DaemonCorePool) PrepareContinuation(
	ctx context.Context,
	req *corev1.PrepareContinuationRequest,
) (*corev1.PrepareContinuationResponse, error) {
	if !p.continuationEnabled {
		return nil, status.Error(codes.Unimplemented, "cross-provider continuation is disabled")
	}
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if req.GetTarget() == nil {
		return nil, status.Error(codes.InvalidArgument, "target is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	sessionID := strings.TrimSpace(req.GetSessionId())
	client := ExtractClientIdentity(ctx)
	locale := p.continuationLocale(ctx)

	// 1. 先检查会话存在性与顶层/非归档硬边界，免去无谓 Actor 恢复。
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if rec == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}
	if rec.ArchivedUnixMs != 0 {
		return nil, status.Error(codes.FailedPrecondition, "archived session cannot switch channels")
	}
	controlMode := contracts.NormalizeSessionControlMode(rec.ControlMode, rec.SubSessionDepth, rec.ParentSessionID)
	if rec.SubSessionDepth != 0 || rec.ParentSessionID != "" || controlMode != corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD {
		return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_CONTROL_MODE_BLOCKED, continuationText(locale, "control_mode_blocked"))
	}

	// 2. 通过 Actor 串行校验空闲态、无待审批、无未收敛投递队列、无在途换段或核对态、expected_segment_id 一致。
	var checkResp continuationCheckResp
	for attempt := 0; attempt < 5; attempt++ {
		actor, aErr := p.getOrRestoreActorWithMode(ctx, sessionID, restoreDormant)
		if aErr != nil {
			return nil, aErr
		}
		checkResp, aErr = actor.CheckContinuationReady(ctx, req.GetExpectedSegmentId())
		if errors.Is(aErr, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if aErr != nil {
			return nil, aErr
		}
		break
	}
	curRec := checkResp.session

	// 3. 解析并校验目标驱动接续准入资格与接收方指纹。
	target, err := p.resolveContinuationTarget(ctx, curRec, req.GetTarget())
	if err != nil {
		return nil, mapContinuationTargetErrorForLocale(locale, err)
	}
	if target == nil || !target.SupportsContinuation {
		blocked := continuationText(locale, "unsupported_driver_default")
		if target != nil && strings.TrimSpace(target.BlockedReason) != "" {
			blocked = strings.TrimSpace(target.BlockedReason)
		}
		return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSUPPORTED_DRIVER, blocked)
	}

	// 4. 比较源段与目标段，确定切换原因枚举。
	reason := p.determineContinuationReason(ctx, curRec, target)

	// 5. 一致性只读提取有效分支 -> 统一净化脱敏与历史附件核查 -> 目标预算评估。
	extracted, err := extractContinuationHistory(ctx, p.store, &curRec)
	if err != nil {
		return nil, mapDomainError(err)
	}
	purified := purifyContinuationHistoryWithLocale(locale, extracted, target, req.GetSelectedHistoryAttachmentKeys())
	budget, fullAvailable, fullBlockedReason := evaluateContinuationBudgetWithLocale(
		locale,
		purified,
		target,
		req.GetDraftCharCount(),
		req.GetNewAttachmentsBytes(),
	)

	// 6. 探测平台摘要服务配置与接收方披露信息。
	var (
		summaryAvailable   bool
		summaryBlocked     string
		summaryRecipient   *platformai.ContextSummaryRecipient
		summaryProto       *corev1.ContinuationRecipient
		summarySameTarget  bool
		summaryRecipientFP string
	)
	if p.continuationSummarizer == nil {
		summaryAvailable = false
		summaryBlocked = continuationText(locale, "summary_unconfigured")
	} else {
		var (
			sr   *platformai.ContextSummaryRecipient
			sErr error
		)
		if withCat, ok := p.continuationSummarizer.(interface {
			InspectContextSummaryWithCatalog(ctx context.Context, cat *modelcatalog.Catalog) (*platformai.ContextSummaryRecipient, error)
		}); ok && p.modelCatalog != nil {
			sr, sErr = withCat.InspectContextSummaryWithCatalog(ctx, p.modelCatalog)
		} else {
			sr, sErr = p.continuationSummarizer.InspectContextSummary(ctx)
		}
		if sErr != nil || sr == nil {
			summaryAvailable = false
			summaryBlocked = continuationText(locale, "summary_unconfigured")
		} else {
			summaryAvailable = true
			summaryRecipient = sr
			summaryRecipientFP = sr.RecipientFingerprint
			summaryProto = &corev1.ContinuationRecipient{
				DisplayLabel:         sr.DisplayLabel,
				ProviderLabel:        sr.ProviderLabel,
				AccountAlias:         sr.AccountAlias,
				RecipientFingerprint: sr.RecipientFingerprint,
			}
			summarySameTarget = summaryRecipientMatchesTarget(sr, target)
		}
	}

	// 7. 计算项目挂载版本指纹并写入短期有界预览缓存（绑定 clientID、sessionID 与全部指纹）。
	projRev := p.computeSessionProjectRevision(ctx, &curRec, checkResp.topoEpoch)
	now := time.Now()
	expiresAt := now.Add(defaultContinuationPreviewTTL)
	previewID := "cprev_" + uuid.NewString()

	entry := &continuationPreviewEntry{
		PreviewID:                   previewID,
		ClientID:                    client.ID,
		SessionID:                   sessionID,
		Locale:                      locale,
		SourceSegmentID:             purified.SourceSegmentID,
		HistoryVersion:              purified.HistoryVersion,
		PurifiedSHA256:              purified.PurifiedContentSHA256,
		TargetRecipientFingerprint:  target.RecipientFingerprint,
		SummaryRecipientFingerprint: summaryRecipientFP,
		ProjectRevision:             projRev,
		Target:                      target,
		SummaryRecipient:            summaryRecipient,
		Budget:                      budget,
		Reason:                      reason,
		DraftVersion:                req.GetDraftVersion(),
		DraftCharCount:              req.GetDraftCharCount(),
		NewAttachmentsBytes:         req.GetNewAttachmentsBytes(),
		Snapshot:                    purified,
		CreatedAt:                   now,
		ExpiresAt:                   expiresAt,
	}
	if err := p.continuationPreviews.Put(entry); err != nil {
		return nil, mapDomainError(err)
	}

	return &corev1.PrepareContinuationResponse{
		PreviewId:                   previewID,
		ExpiresUnixMs:               expiresAt.UnixMilli(),
		Reason:                      reason,
		SourceSegmentId:             purified.SourceSegmentID,
		HistoryVersion:              purified.HistoryVersion,
		PurifiedContentSha256:       purified.PurifiedContentSHA256,
		IncludedTurnCount:           purified.IncludedTurnCount,
		CutoffTurnId:                purified.CutoffTurnID,
		CutoffSeq:                   purified.CutoffSeq,
		TargetRecipient:             resolvedTargetToProtoRecipient(target),
		TargetBudget:                budget,
		FullTranscriptAvailable:     fullAvailable,
		FullTranscriptBlockedReason: fullBlockedReason,
		SummaryAvailable:            summaryAvailable,
		SummaryBlockedReason:        summaryBlocked,
		SummaryRecipient:            summaryProto,
		SummarySameAsTarget:         summarySameTarget,
		Exclusions:                  purified.Exclusions,
		HistoryAttachments:          purified.HistoryAttachments,
		EmptyDraftSuggestion:        continuationEmptyDraftSuggestion(locale),
	}, nil
}

// ReadContinuationPreview 严格校验 preview_id 与发起 client_id 一致后，返回与实际外发 100% 同源的净化分页与排除统计。
func (p *DaemonCorePool) ReadContinuationPreview(
	ctx context.Context,
	req *corev1.ReadContinuationPreviewRequest,
) (*corev1.ReadContinuationPreviewResponse, error) {
	if !p.continuationEnabled {
		return nil, status.Error(codes.Unimplemented, "cross-provider continuation is disabled")
	}
	if req == nil || strings.TrimSpace(req.GetPreviewId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "preview_id is required")
	}
	client := ExtractClientIdentity(ctx)
	locale := p.continuationLocale(ctx)
	previewID := strings.TrimSpace(req.GetPreviewId())

	if _, ok := p.continuationPreviews.Get(previewID, "", client.ID); !ok {
		return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_PREVIEW_EXPIRED, continuationText(locale, "preview_expired_or_denied"))
	}
	resp, err := p.continuationPreviews.PaginateForClient(previewID, "", client.ID, req.GetCursor(), req.GetPageSize())
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_PREVIEW_EXPIRED, continuationText(locale, "preview_expired"))
		}
		return nil, mapDomainError(err)
	}
	return resp, nil
}

// GenerateContinuationSummary 校验预览绑定后调用分片摘要引擎流式推送进度与最终摘要，并将摘要消耗单独记入 usage_turn_ledger。
func (p *DaemonCorePool) GenerateContinuationSummary(
	req *corev1.GenerateContinuationSummaryRequest,
	stream corev1.SessionService_GenerateContinuationSummaryServer,
) error {
	if !p.continuationEnabled {
		return status.Error(codes.Unimplemented, "cross-provider continuation is disabled")
	}
	if stream == nil {
		return status.Error(codes.InvalidArgument, "stream is required")
	}
	if req == nil || strings.TrimSpace(req.GetPreviewId()) == "" {
		return status.Error(codes.InvalidArgument, "preview_id is required")
	}

	ctx := stream.Context()
	client := ExtractClientIdentity(ctx)
	locale := p.continuationLocale(ctx)
	previewID := strings.TrimSpace(req.GetPreviewId())
	summaryReqID := strings.TrimSpace(req.GetSummaryRequestId())
	if summaryReqID == "" {
		summaryReqID = "csum_" + uuid.NewString()
	}

	preview, ok := p.continuationPreviews.Get(previewID, "", client.ID)
	if !ok {
		if sendErr := stream.Send(&corev1.ContinuationSummaryFrame{
			SummaryRequestId: summaryReqID,
			Done:             true,
			ErrorCode:        corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_PREVIEW_EXPIRED,
			ErrorMessage:     continuationText(locale, "preview_expired"),
		}); sendErr != nil {
			return sendErr
		}
		return nil
	}

	var onUsage continuationSummaryUsageCallback
	if cs, ok := p.store.(contracts.ContinuationStore); ok && cs != nil {
		onUsage = func(uCtx context.Context, rec contracts.UsageLedgerRecord) error {
			recordCtx, cancel := context.WithTimeout(context.WithoutCancel(uCtx), 5*time.Second)
			defer cancel()
			return cs.RecordContinuationSummaryUsage(recordCtx, rec)
		}
	}

	_, err := runContinuationSummaryCached(
		ctx,
		p.continuationPreviews,
		p.continuationSummarizer,
		preview,
		summaryReqID,
		req.GetConfirmedSummaryRecipientFingerprint(),
		stream.Send,
		onUsage,
	)
	if err != nil {
		var sumErr *continuationSummaryError
		if errors.As(err, &sumErr) {
			// 结构化错误帧已通过 stream.Send 推送，正常结束流确保 gRPC 与 Connect HTTP/1.1 双端完整读取 ErrorCode。
			return nil
		}
		return mapDomainError(err)
	}
	return nil
}

// CommitContinuation 执行跨渠道对话接续的完整串行提交管线：
// 幂等校验 -> Actor 抢占发送权与漂移复核 -> 事务登记候选段 -> 隔离启动目标并签发新 MCP Token ->
// 持久化 dispatching -> 投递唯一首轮并缓冲事件 -> 收到接纳后单事务原子换段、有序广播并吊销源段旧令牌。
func (p *DaemonCorePool) CommitContinuation(
	ctx context.Context,
	req *corev1.CommitContinuationRequest,
) (*corev1.CommitContinuationResponse, error) {
	if !p.continuationEnabled {
		return nil, status.Error(codes.Unimplemented, "cross-provider continuation is disabled")
	}
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if strings.TrimSpace(req.GetOperationId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "operation_id is required")
	}
	if req.GetMode() != corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT &&
		req.GetMode() != corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY {
		return nil, status.Error(codes.InvalidArgument, "valid continuation mode is required")
	}
	if req.GetMode() == corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY && strings.TrimSpace(req.GetConfirmedSummaryText()) == "" {
		return nil, status.Error(codes.InvalidArgument, "confirmed_summary_text is required for summary mode")
	}
	if strings.TrimSpace(req.GetPrompt()) == "" && len(req.GetAttachments()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "prompt or attachments is required")
	}
	cs, ok := p.store.(contracts.ContinuationStore)
	if !ok || cs == nil {
		return nil, status.Error(codes.Unimplemented, "continuation store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	sessionID := strings.TrimSpace(req.GetSessionId())
	opID := strings.TrimSpace(req.GetOperationId())
	previewID := strings.TrimSpace(req.GetPreviewId())
	client := ExtractClientIdentity(ctx)
	locale := p.continuationLocale(ctx)
	reqDigest := computeCommitContinuationDigest(req)

	// 0. 归档/删除互斥门禁。
	leave, gateErr := p.beginSessionWrite(ctx, sessionID)
	if gateErr != nil {
		return nil, gateErr
	}
	defer leave()

	// 1. 优先幂等查询（避免首次提交成功清空 preview 缓存后重试误报 PREVIEW_EXPIRED）。
	if existing, err := cs.GetContinuationOperation(ctx, sessionID, opID); err == nil && existing != nil {
		if existing.RequestDigestSHA256 != reqDigest {
			return nil, continuationStatusError(codes.AlreadyExists, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_IDEMPOTENCY_CONFLICT, continuationText(locale, "idempotency_conflict"))
		}
		return &corev1.CommitContinuationResponse{
			Operation: p.enrichOperationProtoWithMarker(ctx, cs, existing),
		}, nil
	} else if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return nil, mapDomainError(err)
	}

	if previewID == "" {
		return nil, status.Error(codes.InvalidArgument, "preview_id is required")
	}

	// 2. 校验 preview_id 绑定与客户端确认指纹。
	preview, ok := p.continuationPreviews.Get(previewID, sessionID, client.ID)
	if !ok || preview == nil || preview.Snapshot == nil || preview.Target == nil {
		return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_PREVIEW_EXPIRED, continuationText(locale, "preview_expired"))
	}
	if strings.TrimSpace(req.GetConfirmedHistoryVersion()) != preview.HistoryVersion ||
		strings.TrimSpace(req.GetConfirmedPurifiedContentSha256()) != preview.PurifiedSHA256 ||
		strings.TrimSpace(req.GetConfirmedTargetRecipientFingerprint()) != preview.TargetRecipientFingerprint {
		return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_HISTORY_DRIFT, continuationText(locale, "history_or_target_drift"))
	}
	if !selectedAttachmentKeysMatch(preview.Snapshot.SelectedAttachments, req.GetSelectedHistoryAttachmentKeys()) {
		return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_HISTORY_DRIFT, continuationText(locale, "attachments_selection_drift"))
	}

	payloadLocale := preview.Locale
	if payloadLocale == "" {
		payloadLocale = locale
	}

	// 3. 复核目标预算（严禁静默截断）。
	promptRunes := uint64(len([]rune(req.GetPrompt())))
	newAttachBytes := sumTurnAttachmentBytes(req.GetAttachments())
	switch req.GetMode() {
	case corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT:
		_, fits, blocked := evaluateContinuationBudgetWithLocale(locale, preview.Snapshot, preview.Target, promptRunes, newAttachBytes)
		if !fits {
			return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_BUDGET_EXCEEDED, blocked)
		}
	case corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY:
		_, fits := evaluateSummaryTargetBudgetWithLocale(payloadLocale, req.GetConfirmedSummaryText(), preview.Target, promptRunes, newAttachBytes)
		if !fits {
			return nil, continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_BUDGET_EXCEEDED, continuationText(locale, "summary_budget_exceeded"))
		}
	}

	// 4. 校验本轮新附件与已选历史附件，拼装隔离首轮载荷（绝不写入 messages 表）。
	curSessRec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	pm := p.projectManager()
	newTurnAtts, storedAttachmentBlocks, attErr := prepareTurnAttachments(ctx, sessionID, curSessRec.ProjectID, pm, req.GetAttachments())
	if attErr != nil {
		return nil, attErr
	}
	histTurnAtts, histAttErr := loadSelectedHistoryTurnAttachmentsWithLocale(locale, preview.Snapshot.SelectedAttachments)
	if histAttErr != nil {
		return nil, histAttErr
	}
	allTargetAttachments := make([]contracts.TurnAttachment, 0, len(histTurnAtts)+len(newTurnAtts))
	allTargetAttachments = append(allTargetAttachments, histTurnAtts...)
	allTargetAttachments = append(allTargetAttachments, newTurnAtts...)

	userVisiblePrompt := req.GetPrompt()
	promptForTarget := strings.TrimSpace(userVisiblePrompt)
	if promptForTarget == "" {
		promptForTarget = continuationEmptyDraftSuggestion(payloadLocale)
	}
	firstTurnPrompt, err := buildContinuationFirstTurnPromptWithLocale(
		payloadLocale,
		req.GetMode(),
		preview.Snapshot,
		req.GetConfirmedSummaryText(),
		promptForTarget,
		preview.Target.ProviderID,
	)
	if err != nil {
		return nil, mapDomainError(err)
	}

	// 5. 解析源段命名空间（用于首次切换懒回填 segment 1）。
	sourceTarget, _ := p.resolveContinuationTarget(ctx, *curSessRec, &corev1.ContinuationTargetRef{
		ProviderId:    curSessRec.ProviderID,
		AccountId:     curSessRec.AccountID,
		HarnessKind:   curSessRec.HarnessKind,
		ModelProvider: curSessRec.ModelProvider,
		ModelId:       curSessRec.ModelID,
	})
	var (
		initNS        string
		initAcctRef   string
		initRecipient string
		initLaunch    string
	)
	if sourceTarget != nil {
		initNS = sourceTarget.NamespaceKey
		initAcctRef = sourceTarget.AccountRef
		initRecipient = sourceTarget.RecipientDisplayLabel
		initLaunch = sourceTarget.SanitizedLaunchJSON
	}

	targetTurnID := "turn_" + uuid.NewString()
	userMsgID := "msg_" + uuid.NewString()
	nowMs := currentUnixMs()

	opCtx, opCancel := context.WithCancel(context.Background())
	defer opCancel()

	// 6. 经 SessionActor 串行通道抢占发送权并登记 preparing 目标段与 opening_target 账本。
	prepParams := contracts.PrepareContinuationSegmentParams{
		SessionID:         sessionID,
		ExpectedSourceID:  preview.SourceSegmentID,
		InitialNamespace:  initNS,
		InitialAccountRef: initAcctRef,
		InitialRecipient:  initRecipient,
		InitialLaunchJSON: initLaunch,
		TargetSegment: contracts.SessionSegmentRecord{
			SessionID:         sessionID,
			ProviderID:        preview.Target.ProviderID,
			HarnessKind:       preview.Target.HarnessKind,
			ModelProvider:     preview.Target.ModelProvider,
			ModelID:           preview.Target.ModelID,
			AccountRef:        preview.Target.AccountRef,
			RecipientLabel:    preview.Target.RecipientDisplayLabel,
			NamespaceKey:      preview.Target.NamespaceKey,
			LaunchProfileJSON: preview.Target.SanitizedLaunchJSON,
		},
		Operation: contracts.ContinuationOperationRecord{
			SessionID:            sessionID,
			OperationID:          opID,
			ClientID:             client.ID,
			Mode:                 req.GetMode(),
			HistoryVersion:       preview.HistoryVersion,
			CutoffTurnID:         preview.Snapshot.CutoffTurnID,
			CutoffSeq:            preview.Snapshot.CutoffSeq,
			RequestDigestSHA256:  reqDigest,
			RecipientFingerprint: preview.TargetRecipientFingerprint,
			Phase:                corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET,
			TargetTurnID:         targetTurnID,
		},
		TimestampUnixMs: nowMs,
	}

	var (
		actor     *SessionActor
		beginResp continuationBeginResp
	)
	for attempt := 0; attempt < 5; attempt++ {
		var aErr error
		actor, aErr = p.getOrRestoreActorWithMode(ctx, sessionID, restoreDormant)
		if aErr != nil {
			return nil, aErr
		}
		beginResp, aErr = actor.BeginContinuation(continuationBeginReq{
			ctx:                     ctx,
			operationID:             opID,
			clientID:                client.ID,
			mode:                    req.GetMode(),
			expectedSourceSegmentID: preview.SourceSegmentID,
			requestDigestSHA256:     reqDigest,
			targetTurnID:            targetTurnID,
			prepareParams:           prepParams,
			cancel:                  opCancel,
			verifyDriftFn: func(vCtx context.Context, latestRec contracts.SessionRecord, topoEpoch uint64) error {
				curProjRev := p.computeSessionProjectRevision(vCtx, &latestRec, topoEpoch)
				if curProjRev != preview.ProjectRevision {
					return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_HISTORY_DRIFT, continuationText(locale, "history_or_project_drift"))
				}
				curExtracted, eErr := extractContinuationHistory(vCtx, p.store, &latestRec)
				if eErr != nil {
					return mapDomainError(eErr)
				}
				if curExtracted.HistoryVersion != preview.HistoryVersion {
					return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_HISTORY_DRIFT, continuationText(locale, "history_or_project_drift"))
				}
				return nil
			},
		})
		if errors.Is(aErr, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if aErr != nil {
			return nil, aErr
		}
		break
	}
	if beginResp.duplicate {
		return &corev1.CommitContinuationResponse{
			Operation: p.enrichOperationProtoWithMarker(ctx, cs, beginResp.operation),
		}, nil
	}

	sourceSegID := beginResp.sourceSegmentID
	targetSegID := beginResp.targetSegmentID
	srcRec := beginResp.session

	// 关联调用方 ctx 取消到 opening_target 阶段的 opCtx（进入 dispatching 后解除关联，确保状态完整收敛）。
	cancelBridgeDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			opCancel()
		case <-cancelBridgeDone:
		}
	}()
	stopCancelBridge := func() {
		select {
		case <-cancelBridgeDone:
		default:
			close(cancelBridgeDone)
		}
	}

	// 辅助：失败或取消收敛候选段、释放发送权并返回结果。
	failAndRelease := func(
		phase corev1.ContinuationPhase,
		errCode corev1.ContinuationErrorCode,
		errMsg string,
		candHarness contracts.HarnessSession,
		candMCPToken string,
		extID string,
		extPath string,
		shouldPurge bool,
	) (*corev1.CommitContinuationResponse, error) {
		stopCancelBridge()
		if candHarness != nil {
			closeCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = candHarness.Close(closeCtx)
			cCancel()
		}
		if candMCPToken != "" {
			p.revokeMCPBridgeTokenStringIfMatch(sessionID, candMCPToken)
		}

		var purge *contracts.PendingExternalPurge
		if shouldPurge && preview.Target.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO && (strings.TrimSpace(extID) != "" || strings.TrimSpace(extPath) != "") {
			purgeNow := currentUnixMs()
			isoMode := p.resolveHarnessIsolationMode(context.Background(), preview.Target.HarnessKind, preview.Target.ProviderID)
			purge = &contracts.PendingExternalPurge{
				PurgeID:             "purge_" + uuid.NewString(),
				OriginSessionID:     sessionID,
				ProviderID:          preview.Target.ProviderID,
				HarnessKind:         preview.Target.HarnessKind,
				NamespaceKey:        preview.Target.NamespaceKey,
				DedupKey:            buildSegmentPurgeDedupKey(preview.Target.NamespaceKey, preview.Target.ProviderID, extID, extPath),
				ExternalSessionID:   strings.TrimSpace(extID),
				ExternalSessionPath: strings.TrimSpace(extPath),
				LaunchProfileJSON:   mergeSanitizedLaunchProfileJSON(preview.Target.SanitizedLaunchJSON, srcRec.EffectiveCWD, srcRec.WorkspaceRoot, isoMode),
				NextRetryUnixMs:     purgeNow,
				CreatedUnixMs:       purgeNow,
			}
		}

		dbCtx, dbCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dbCancel()
		endMs := currentUnixMs()
		_ = cs.FailOrIsolateContinuationTx(dbCtx, sessionID, opID, targetSegID, phase, errCode, errMsg, purge, endMs)
		if purge != nil {
			p.notifyPurgeWorker()
		}

		opProto := &corev1.ContinuationOperation{
			SessionId:       sessionID,
			OperationId:     opID,
			SourceSegmentId: sourceSegID,
			TargetSegmentId: targetSegID,
			Mode:            req.GetMode(),
			Phase:           phase,
			TargetTurnId:    targetTurnID,
			ErrorCode:       errCode,
			ErrorMessage:    errMsg,
			UpdatedUnixMs:   endMs,
		}
		_ = actor.AbortContinuation(dbCtx, opID, phase, opProto)
		return &corev1.CommitContinuationResponse{Operation: opProto}, nil
	}

	// 7. 建会前检查是否已被取消。
	if opCtx.Err() != nil {
		return failAndRelease(
			corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
			continuationText(locale, "switch_cancelled"),
			nil, "", "", "", false,
		)
	}

	// 8. 在 Actor 主循环外创建隔离目标 HarnessSession 并签发全新 MCP Bridge Token。
	candHarness, candMCPToken, openErr := p.openContinuationCandidateHarness(opCtx, srcRec, preview.Target)
	if openErr != nil {
		if opCtx.Err() != nil {
			return failAndRelease(
				corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
				corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
				continuationText(locale, "switch_cancelled"),
				nil, "", "", "", false,
			)
		}
		errCode, errMsg := classifyContinuationOpenErrorForLocale(locale, openErr)
		slog.Warn("continuation target open failed",
			"session_id", sessionID,
			"operation_id", opID,
			"target_provider", preview.Target.ProviderID,
			"target_account", preview.Target.AccountID,
			"error_code", errCode.String(),
			"error", sanitizeLogError(openErr),
		)
		return failAndRelease(
			corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
			errCode,
			errMsg,
			nil, "", "", "", false,
		)
	}

	candExtID := strings.TrimSpace(candHarness.ExternalSessionID())
	candExtPath := extractCandidateExternalPath(candHarness)

	// 若在建会完成瞬间用户点击了取消，立即安全回收候选会话，绝不投递首轮。
	if opCtx.Err() != nil {
		return failAndRelease(
			corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
			continuationText(locale, "switch_cancelled"),
			candHarness, candMCPToken, candExtID, candExtPath, true,
		)
	}

	// 9. 解除客户端取消桥接，持久化 dispatching 与目标外部定位句柄，并广播阶段更新。
	stopCancelBridge()
	dispatchCtx := context.Background()
	dispMs := currentUnixMs()
	if err := cs.UpdateContinuationDispatchingTx(
		dispatchCtx,
		sessionID,
		opID,
		targetSegID,
		candExtID,
		candExtPath,
		preview.Target.SanitizedLaunchJSON,
		targetTurnID,
		dispMs,
	); err != nil {
		return failAndRelease(
			corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
			continuationText(locale, "dispatch_record_failed"),
			candHarness, candMCPToken, candExtID, candExtPath, true,
		)
	}

	dispOpProto := &corev1.ContinuationOperation{
		SessionId:       sessionID,
		OperationId:     opID,
		SourceSegmentId: sourceSegID,
		TargetSegmentId: targetSegID,
		Mode:            req.GetMode(),
		Phase:           corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING,
		TargetTurnId:    targetTurnID,
		UpdatedUnixMs:   dispMs,
	}
	_ = actor.UpdateContinuationPhase(dispatchCtx, opID, corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING, dispOpProto, true)

	// 10. 翻译 mentions 虚拟路径并向候选 HarnessSession 投递唯一首轮，独立监听并缓冲事件直至接纳确认。
	mentions := append([]string(nil), req.GetMentions()...)
	if pm != nil && srcRec.ProjectID != "" && len(mentions) > 0 {
		for i, m := range mentions {
			if tr, trErr := pm.TranslateRealToVirtual(dispatchCtx, srcRec.ProjectID, m); trErr == nil && tr.Matched && tr.TranslatedPath != "" {
				mentions[i] = tr.TranslatedPath
			}
		}
	}

	acceptTimeout := p.continuationAcceptTimeout
	if acceptTimeout <= 0 {
		acceptTimeout = defaultContinuationAcceptTimeout
	}
	awaitRes := dispatchAndAwaitCandidateAcceptance(
		dispatchCtx,
		acceptTimeout,
		candHarness,
		contracts.TurnInput{
			TurnID:        targetTurnID,
			Prompt:        firstTurnPrompt,
			Mentions:      mentions,
			Attachments:   allTargetAttachments,
			ModelProvider: preview.Target.ModelProvider,
			ModelID:       preview.Target.ModelID,
		},
	)
	if awaitRes.externalSessionID != "" {
		candExtID = awaitRes.externalSessionID
	}

	// 11. 根据接纳/失败/未知状态分支收敛（未知状态绝不自动重投，先调用 ReconcileContinuationTurn 核对）。
	if !awaitRes.accepted {
		if !awaitRes.outcomeUnknown && awaitRes.startErr != nil {
			errCode, errMsg := classifyContinuationOpenErrorForLocale(locale, awaitRes.startErr)
			slog.Warn("continuation candidate first turn dispatch failed",
				"session_id", sessionID,
				"operation_id", opID,
				"target_provider", preview.Target.ProviderID,
				"target_account", preview.Target.AccountID,
				"error_code", errCode.String(),
				"error", sanitizeLogError(awaitRes.startErr),
			)
			return failAndRelease(
				corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
				errCode,
				errMsg,
				candHarness, candMCPToken, candExtID, candExtPath, true,
			)
		}

		// dispatching 后发生断线/EOF/超时：禁止自动重发，先执行驱动级核对。
		recCtx, recCancel := context.WithTimeout(dispatchCtx, defaultContinuationReconcileTimeout)
		outcome, recErr := p.reconcileContinuationTurn(recCtx, contracts.ContinuationReconcileTarget{
			SessionID:           sessionID,
			OperationID:         opID,
			TargetTurnID:        targetTurnID,
			ProviderID:          preview.Target.ProviderID,
			HarnessKind:         preview.Target.HarnessKind,
			NamespaceKey:        preview.Target.NamespaceKey,
			ExternalSessionID:   candExtID,
			ExternalSessionPath: candExtPath,
			LaunchProfileJSON:   preview.Target.SanitizedLaunchJSON,
		})
		recCancel()

		if recErr == nil && outcome.Status == contracts.ContinuationReconcileNotReceived {
			return failAndRelease(
				corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
				corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
				continuationText(locale, "target_not_received"),
				candHarness, candMCPToken, candExtID, candExtPath, true,
			)
		}
		if recErr == nil && outcome.Status == contracts.ContinuationReconcileAccepted {
			awaitRes.accepted = true
			awaitRes.ackRef = outcome.TargetAckRef
		} else {
			// 无法判定：转入 reconcile_required，绝不销毁未知远端句柄！
			return failAndRelease(
				corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED,
				corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_RECONCILE_PENDING,
				continuationText(locale, "reconciling_do_not_resend"),
				candHarness, candMCPToken, candExtID, candExtPath, false,
			)
		}
	}

	// 12. 已收到目标可靠接纳确认：执行单一 SQLite 原子换段事务（仅落盘新用户指令与新附件，严禁写入接续包装）。
	commitMs := currentUnixMs()
	var targetConfigOpts []*corev1.SessionConfigOption
	if cfgSess, ok := candHarness.(contracts.ConfigOptionsSession); ok && cfgSess != nil {
		targetConfigOpts = contracts.CloneSessionConfigOptions(cfgSess.ConfigOptions())
	}
	var targetCaps *corev1.HarnessCapabilities
	if candHarness != nil {
		targetCaps = candHarness.Capabilities()
	}

	requestedModel := &corev1.RequestedModel{
		ModelProvider: preview.Target.ModelProvider,
		ModelId:       preview.Target.ModelID,
	}
	userBlocks := make([]*corev1.ContentBlock, 0, 1+len(storedAttachmentBlocks))
	if userVisiblePrompt != "" || len(storedAttachmentBlocks) == 0 {
		userBlocks = append(userBlocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Text{
				Text: &corev1.TextContentBlock{Text: userVisiblePrompt},
			},
		})
	}
	for _, attBlock := range storedAttachmentBlocks {
		userBlocks = append(userBlocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Attachment{
				Attachment: attBlock,
			},
		})
	}
	userMsg := &contracts.StoredMessage{
		MessageID:          userMsgID,
		SessionID:          sessionID,
		TurnID:             targetTurnID,
		Role:               corev1.MessageRole_MESSAGE_ROLE_USER,
		RequestedModel:     requestedModel,
		Blocks:             userBlocks,
		CreatedUnixMs:      commitMs,
		SegmentID:          targetSegID,
		SegmentProviderID:  preview.Target.ProviderID,
		SegmentHarnessKind: preview.Target.HarnessKind,
	}

	confirmedSummaryForMarker := ""
	if req.GetMode() == corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY {
		confirmedSummaryForMarker = strings.TrimSpace(req.GetConfirmedSummaryText())
	}
	srcProviderID := contracts.ResolveEffectiveProviderID(srcRec.ProviderID, srcRec.HarnessKind)
	srcAccountID := contracts.NormalizeAccountID(srcRec.AccountID)
	srcAccountLabel := p.resolveAccountLabel(ctx, srcProviderID, srcAccountID)
	dstAccountID := contracts.NormalizeAccountID(preview.Target.AccountID)
	dstAccountLabel := strings.TrimSpace(preview.Target.RecipientAccountAlias)
	if dstAccountLabel == "" {
		dstAccountLabel = p.resolveAccountLabel(ctx, preview.Target.ProviderID, dstAccountID)
	}
	markerRec := &contracts.ContinuationMarkerRecord{
		SessionID:               sessionID,
		OperationID:             opID,
		FirstTurnID:             targetTurnID,
		SourceSegmentID:         sourceSegID,
		TargetSegmentID:         targetSegID,
		Reason:                  preview.Reason,
		Mode:                    req.GetMode(),
		SourceProviderID:        srcProviderID,
		SourceAccountID:         srcAccountID,
		SourceAccountLabel:      srcAccountLabel,
		SourceHarnessKind:       srcRec.HarnessKind,
		SourceModelProvider:     srcRec.ModelProvider,
		SourceModelID:           srcRec.ModelID,
		TargetProviderID:        preview.Target.ProviderID,
		TargetAccountID:         dstAccountID,
		TargetAccountLabel:      dstAccountLabel,
		TargetHarnessKind:       preview.Target.HarnessKind,
		TargetModelProvider:     preview.Target.ModelProvider,
		TargetModelID:           preview.Target.ModelID,
		TargetRecipientLabel:    preview.Target.RecipientDisplayLabel,
		IncludedTurnCount:       preview.Snapshot.IncludedTurnCount,
		ThroughTurnID:           preview.Snapshot.CutoffTurnID,
		FirstSourceMessageID:    preview.Snapshot.FirstSourceMessageID,
		LastSourceMessageID:     preview.Snapshot.LastSourceMessageID,
		IncludedAttachmentNames: append([]string(nil), preview.Snapshot.IncludedAttachmentNames...),
		OmittedAttachmentNames:  append([]string(nil), preview.Snapshot.OmittedAttachmentNames...),
		ConfirmedSummaryText:    confirmedSummaryForMarker,
		CreatedUnixMs:           commitMs,
	}

	committedFrame := &corev1.SessionServerFrame{
		SessionId:       sessionID,
		TimestampUnixMs: commitMs,
		TurnId:          targetTurnID,
		Event: &corev1.SessionServerFrame_ContinuationCommitted{
			ContinuationCommitted: &corev1.ContinuationCommittedEvent{},
		},
	}
	userTurnFrame := &corev1.SessionServerFrame{
		SessionId:       sessionID,
		TimestampUnixMs: commitMs,
		TurnId:          targetTurnID,
		Event: &corev1.SessionServerFrame_UserTurnCommitted{
			UserTurnCommitted: &corev1.UserTurnCommittedEvent{
				MessageId:      userMsgID,
				ClientCmdId:    opID,
				ClientId:       client.ID,
				Prompt:         userVisiblePrompt,
				Mentions:       req.GetMentions(),
				RequestedModel: requestedModel,
				Attachments:    storedAttachmentBlocks,
			},
		},
	}

	priorRedoStackJSON := ""
	if p.store != nil {
		if preRec, gErr := p.store.GetSession(dispatchCtx, sessionID); gErr == nil && preRec != nil {
			priorRedoStackJSON = preRec.RedoStackJSON
		}
	}
	commitRes, commitErr := cs.CommitContinuationSegmentTx(dispatchCtx, contracts.CommitContinuationSegmentParams{
		SessionID:           sessionID,
		OperationID:         opID,
		SourceSegmentID:     sourceSegID,
		TargetSegmentID:     targetSegID,
		TargetExternalID:    candExtID,
		TargetExternalPath:  candExtPath,
		TargetConfigOptions: targetConfigOpts,
		TargetCapabilities:  targetCaps,
		TargetTurnID:        targetTurnID,
		TargetAckRef:        awaitRes.ackRef,
		Marker:              markerRec,
		UserMessage:         userMsg,
		CommittedEvent: &contracts.StoredEvent{
			SessionID:       sessionID,
			TurnID:          targetTurnID,
			EventType:       "continuation_committed",
			TimestampUnixMs: commitMs,
			Frame:           committedFrame,
		},
		UserTurnCommittedEvent: &contracts.StoredEvent{
			SessionID:       sessionID,
			TurnID:          targetTurnID,
			EventType:       "user_turn_committed",
			TimestampUnixMs: commitMs,
			Frame:           userTurnFrame,
		},
		TimestampUnixMs: commitMs,
	})
	if commitErr != nil {
		// 目标已接纳但本地落盘失败：严禁静默重发或销毁远端，转入 reconcile_required。
		return failAndRelease(
			corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_RECONCILE_PENDING,
			continuationText(locale, "local_commit_failed"),
			candHarness, candMCPToken, candExtID, candExtPath, false,
		)
	}

	// 回填已分配单调 seq 与完整投影摘要到广播帧。
	committedFrame.Seq = commitRes.MarkerSeq
	if cc := committedFrame.GetContinuationCommitted(); cc != nil {
		if commitRes.PersistedMarker != nil {
			cc.Marker = commitRes.PersistedMarker.ToProto()
		}
		if commitRes.UpdatedSession != nil {
			cc.UpdatedSession = p.buildSessionSummary(dispatchCtx, commitRes.UpdatedSession, nil)
		}
	}
	userTurnFrame.Seq = commitRes.UserTurnSeq

	p.continuationPreviews.DeleteBySession(sessionID)

	// 13. 在 Actor 主循环内原子切换段/代次/驱动/镜像、按序广播并重放候选缓冲事件、异步回收源段旧句柄与旧 MCP Token。
	var (
		contStaticBaseline *ContextStaticBaseline
		contSkillsInjected bool
	)
	if commitRes.UpdatedSession != nil {
		b, inj := p.buildContextStaticBaselineForSession(dispatchCtx, *commitRes.UpdatedSession, "", "", 0, candHarness)
		contStaticBaseline = &b
		contSkillsInjected = inj
	}
	if swErr := actor.CommitContinuationSwitch(continuationCommitReq{
		ctx:                dispatchCtx,
		operationID:        opID,
		targetSegment:      targetSegID,
		targetTurnID:       targetTurnID,
		userTurnSeq:        commitRes.UserTurnSeq,
		priorRedoStackJSON: priorRedoStackJSON,
		updatedSession:     commitRes.UpdatedSession,
		candHarness:        candHarness,
		candMCPToken:       candMCPToken,
		staticBaseline:     contStaticBaseline,
		skillsInjected:     contSkillsInjected,
		committedFrame:     committedFrame,
		userTurnFrame:      userTurnFrame,
		bufferedEvents:     awaitRes.bufferedEvents,
	}); swErr != nil {
		return nil, mapDomainError(swErr)
	}

	var markerProto *corev1.ContinuationMarker
	if commitRes.PersistedMarker != nil {
		markerProto = commitRes.PersistedMarker.ToProto()
	}
	return &corev1.CommitContinuationResponse{
		Operation: commitRes.PersistedOpRecord.ToProto(markerProto),
	}, nil
}

// GetContinuation 查询指定接续操作或会话最新未终结接续操作的状态（支持断线重连恢复）。
func (p *DaemonCorePool) GetContinuation(
	ctx context.Context,
	req *corev1.GetContinuationRequest,
) (*corev1.GetContinuationResponse, error) {
	if !p.continuationEnabled {
		return nil, status.Error(codes.Unimplemented, "cross-provider continuation is disabled")
	}
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	cs, ok := p.store.(contracts.ContinuationStore)
	if !ok || cs == nil {
		return nil, status.Error(codes.Unimplemented, "continuation store unavailable")
	}

	sessionID := strings.TrimSpace(req.GetSessionId())
	opID := strings.TrimSpace(req.GetOperationId())
	var (
		opRec *contracts.ContinuationOperationRecord
		err   error
	)
	if opID != "" {
		opRec, err = cs.GetContinuationOperation(ctx, sessionID, opID)
	} else {
		opRec, err = cs.GetLatestOpenContinuation(ctx, sessionID)
	}
	if err != nil {
		return nil, mapDomainError(err)
	}
	if opRec == nil {
		return &corev1.GetContinuationResponse{}, nil
	}
	return &corev1.GetContinuationResponse{
		Operation: p.enrichOperationProtoWithMarker(ctx, cs, opRec),
	}, nil
}

// CancelContinuation 释放未使用的预览缓存，或取消尚未进入 dispatching 的接续操作，
// 或在 reconcile_required 且 abandon_reconcile=true 时隔离候选段并释放发送权（绝不伪报已撤回 dispatching 请求）。
func (p *DaemonCorePool) CancelContinuation(
	ctx context.Context,
	req *corev1.CancelContinuationRequest,
) (*corev1.CancelContinuationResponse, error) {
	if !p.continuationEnabled {
		return nil, status.Error(codes.Unimplemented, "cross-provider continuation is disabled")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	client := ExtractClientIdentity(ctx)
	sessionID := strings.TrimSpace(req.GetSessionId())
	previewID := strings.TrimSpace(req.GetPreviewId())
	opID := strings.TrimSpace(req.GetOperationId())

	released := false
	if previewID != "" {
		if _, ok := p.continuationPreviews.Get(previewID, sessionID, client.ID); ok {
			p.continuationPreviews.Delete(previewID)
			released = true
		}
	}
	if opID == "" {
		return &corev1.CancelContinuationResponse{
			Phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED,
			Released: released,
		}, nil
	}
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required when operation_id is set")
	}

	// 1. 若会话已有活跃 Actor，优先经 Actor 主循环串行取消或放弃核对。
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()

	if actor != nil {
		res, err := actor.CancelContinuation(ctx, opID, req.GetAbandonReconcile())
		if err != nil && !errors.Is(err, errActorEvicting) {
			return nil, err
		}
		if res.waitCh != nil {
			select {
			case <-res.waitCh:
			case <-ctx.Done():
				return nil, mapDomainError(ctx.Err())
			}
			// 等待收敛后以持久化账本终态为准，防止在取消竞争窗口内误报已撤回。
			if cs, ok := p.store.(contracts.ContinuationStore); ok && cs != nil {
				if latest, gErr := cs.GetContinuationOperation(ctx, sessionID, opID); gErr == nil && latest != nil {
					isReleased := latest.Phase == corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED ||
						latest.Phase == corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED
					return &corev1.CancelContinuationResponse{
						Phase:    latest.Phase,
						Released: isReleased || released,
					}, nil
				}
			}
		}
		if res.phase != corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED {
			return &corev1.CancelContinuationResponse{
				Phase:    res.phase,
				Released: res.released || released,
			}, nil
		}
	}

	// 2. Actor 未加载或已无在途状态：查询持久化账本处理（含冷态 abandon_reconcile）。
	cs, ok := p.store.(contracts.ContinuationStore)
	if !ok || cs == nil {
		return &corev1.CancelContinuationResponse{
			Phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED,
			Released: released,
		}, nil
	}
	opRec, err := cs.GetContinuationOperation(ctx, sessionID, opID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return &corev1.CancelContinuationResponse{
				Phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED,
				Released: released,
			}, nil
		}
		return nil, mapDomainError(err)
	}

	locale := p.continuationLocale(ctx)
	switch opRec.Phase {
	case corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED:
		if !req.GetAbandonReconcile() {
			return &corev1.CancelContinuationResponse{
				Phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED,
				Released: false,
			}, nil
		}
		nowMs := currentUnixMs()
		if err := cs.FailOrIsolateContinuationTx(
			ctx,
			sessionID,
			opID,
			opRec.TargetSegmentID,
			corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
			continuationText(locale, "reconcile_abandoned"),
			nil,
			nowMs,
		); err != nil {
			return nil, mapDomainError(err)
		}
		return &corev1.CancelContinuationResponse{
			Phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			Released: true,
		}, nil

	case corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING:
		return &corev1.CancelContinuationResponse{
			Phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING,
			Released: false,
		}, nil

	case corev1.ContinuationPhase_CONTINUATION_PHASE_PREPARING,
		corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET:
		nowMs := currentUnixMs()
		if err := cs.FailOrIsolateContinuationTx(
			ctx,
			sessionID,
			opID,
			opRec.TargetSegmentID,
			corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
			continuationText(locale, "switch_cancelled"),
			nil,
			nowMs,
		); err != nil {
			return nil, mapDomainError(err)
		}
		return &corev1.CancelContinuationResponse{
			Phase:    corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
			Released: true,
		}, nil

	default:
		return &corev1.CancelContinuationResponse{
			Phase:    opRec.Phase,
			Released: released || opRec.Phase == corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED || opRec.Phase == corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
		}, nil
	}
}

// ==============================
// 启动与懒恢复四大崩溃点收敛（design/0050 §4.1）
// ==============================

// recoverOpenContinuationsOnStartup 在守护进程启动初始化池时扫描全部未终结接续操作并执行确定性崩溃恢复。
func (p *DaemonCorePool) recoverOpenContinuationsOnStartup(ctx context.Context) {
	if p == nil || p.store == nil {
		return
	}
	cs, ok := p.store.(contracts.ContinuationStore)
	if !ok || cs == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	recCtx, cancel := context.WithTimeout(ctx, defaultContinuationStartupTimeout)
	defer cancel()

	openOps, err := cs.ListOpenContinuations(recCtx)
	if err != nil || len(openOps) == 0 {
		return
	}
	for _, op := range openOps {
		if op == nil {
			continue
		}
		p.recoverSingleOpenContinuation(recCtx, cs, op)
	}
}

// inspectAndRecoverSessionContinuation 在懒加载恢复单个会话 Actor 前校验运行段不变量并收敛未终结接续操作。
func (p *DaemonCorePool) inspectAndRecoverSessionContinuation(
	ctx context.Context,
	sessionID string,
) (readOnly bool, openOp *contracts.ContinuationOperationRecord, err error) {
	if p == nil || p.store == nil {
		return false, nil, nil
	}
	cs, ok := p.store.(contracts.ContinuationStore)
	if !ok || cs == nil {
		return false, nil, nil
	}

	// 1. 若存在未终结接续操作，按四大崩溃点规则先行收敛。
	if latestOpen, gErr := cs.GetLatestOpenContinuation(ctx, sessionID); gErr != nil {
		return false, nil, gErr
	} else if latestOpen != nil {
		p.recoverSingleOpenContinuation(ctx, cs, latestOpen)
		latestOpen, gErr = cs.GetLatestOpenContinuation(ctx, sessionID)
		if gErr != nil {
			return false, nil, gErr
		}
		openOp = latestOpen
	}

	// 2. 强校验运行段不变量：若已建段但 active 段数量 != 1，置为只读核对态，严禁猜测最大段号或回退主表。
	segs, sErr := cs.ListSessionSegments(ctx, sessionID)
	if sErr != nil {
		return false, openOp, sErr
	}
	if len(segs) > 0 {
		activeCount := 0
		for _, seg := range segs {
			if seg != nil && seg.State == contracts.SessionSegmentStateActive {
				activeCount++
			}
		}
		if activeCount != 1 {
			slog.Warn("segmented session missing unique active segment; entering read-only reconciliation mode",
				"session_id", sessionID,
				"segment_count", len(segs),
				"active_count", activeCount,
			)
			readOnly = true
		}
	}
	return readOnly, openOp, nil
}

func (p *DaemonCorePool) recoverSingleOpenContinuation(
	ctx context.Context,
	cs contracts.ContinuationStore,
	op *contracts.ContinuationOperationRecord,
) {
	if op == nil {
		return
	}
	locale := p.continuationLocale(ctx)
	switch op.Phase {
	case corev1.ContinuationPhase_CONTINUATION_PHASE_PREPARING,
		corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET:
		// 崩溃点 1：建候选段后、持久化 dispatching 前崩溃 -> 自动收敛为 failed + isolated + 孤儿句柄入队清理。
		purge := p.buildSegmentPurgeForRecovery(ctx, cs, op.SessionID, op.TargetSegmentID)
		nowMs := currentUnixMs()
		if err := cs.FailOrIsolateContinuationTx(
			ctx,
			op.SessionID,
			op.OperationID,
			op.TargetSegmentID,
			corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
			continuationText(locale, "startup_cleaned_draft"),
			purge,
			nowMs,
		); err != nil {
			slog.Warn("failed to recover opening_target continuation", "session_id", op.SessionID, "operation_id", op.OperationID, "error", err)
			return
		}
		if purge != nil {
			p.notifyPurgeWorker()
		}

	case corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING:
		// 崩溃点 2 & 3：已持久化 dispatching 后崩溃 -> 严禁自动重投，先调用 ReconcileContinuationTurn 核对。
		targetSeg := p.findSessionSegmentByID(ctx, cs, op.SessionID, op.TargetSegmentID)
		var (
			outcome = contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}
			recErr  error
		)
		if targetSeg != nil {
			recCtx, cancel := context.WithTimeout(ctx, defaultContinuationReconcileTimeout)
			outcome, recErr = p.reconcileContinuationTurn(recCtx, contracts.ContinuationReconcileTarget{
				SessionID:           op.SessionID,
				OperationID:         op.OperationID,
				TargetTurnID:        op.TargetTurnID,
				ProviderID:          targetSeg.ProviderID,
				HarnessKind:         targetSeg.HarnessKind,
				NamespaceKey:        targetSeg.NamespaceKey,
				ExternalSessionID:   targetSeg.ExternalSessionID,
				ExternalSessionPath: targetSeg.ExternalSessionPath,
				LaunchProfileJSON:   targetSeg.LaunchProfileJSON,
			})
			cancel()
		}

		nowMs := currentUnixMs()
		if recErr == nil && outcome.Status == contracts.ContinuationReconcileNotReceived {
			purge := p.buildSegmentPurgeForRecovery(ctx, cs, op.SessionID, op.TargetSegmentID)
			if err := cs.FailOrIsolateContinuationTx(
				ctx,
				op.SessionID,
				op.OperationID,
				op.TargetSegmentID,
				corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
				corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
				continuationText(locale, "recovery_not_received"),
				purge,
				nowMs,
			); err == nil && purge != nil {
				p.notifyPurgeWorker()
			}
			return
		}

		if recErr == nil && outcome.Status == contracts.ContinuationReconcileAccepted && targetSeg != nil {
			// 核对确认目标已接纳：补齐原子换段提交，避免重复发送或状态分裂。
			sourceSeg := p.findSessionSegmentByID(ctx, cs, op.SessionID, op.SourceSegmentID)
			targetAccountID := contracts.NormalizeAccountID(targetSeg.AccountRef)
			marker := &contracts.ContinuationMarkerRecord{
				SessionID:            op.SessionID,
				OperationID:          op.OperationID,
				FirstTurnID:          op.TargetTurnID,
				SourceSegmentID:      op.SourceSegmentID,
				TargetSegmentID:      op.TargetSegmentID,
				Reason:               corev1.ContinuationReason_CONTINUATION_REASON_CROSS_PROVIDER,
				Mode:                 op.Mode,
				TargetProviderID:     targetSeg.ProviderID,
				TargetAccountID:      targetAccountID,
				TargetAccountLabel:   p.resolveAccountLabel(ctx, targetSeg.ProviderID, targetAccountID),
				TargetHarnessKind:    targetSeg.HarnessKind,
				TargetModelProvider:  targetSeg.ModelProvider,
				TargetModelID:        targetSeg.ModelID,
				TargetRecipientLabel: targetSeg.RecipientLabel,
				ThroughTurnID:        op.CutoffTurnID,
				CreatedUnixMs:        nowMs,
			}
			if sourceSeg != nil {
				sourceAccountID := contracts.NormalizeAccountID(sourceSeg.AccountRef)
				marker.SourceProviderID = sourceSeg.ProviderID
				marker.SourceAccountID = sourceAccountID
				marker.SourceAccountLabel = p.resolveAccountLabel(ctx, sourceSeg.ProviderID, sourceAccountID)
				marker.SourceHarnessKind = sourceSeg.HarnessKind
				marker.SourceModelProvider = sourceSeg.ModelProvider
				marker.SourceModelID = sourceSeg.ModelID
				if strings.EqualFold(sourceSeg.ProviderID, targetSeg.ProviderID) && sourceAccountID != targetAccountID {
					marker.Reason = corev1.ContinuationReason_CONTINUATION_REASON_RECIPIENT_CHANGED
				}
			}
			committedFrame := &corev1.SessionServerFrame{
				SessionId:       op.SessionID,
				TimestampUnixMs: nowMs,
				TurnId:          op.TargetTurnID,
				Event: &corev1.SessionServerFrame_ContinuationCommitted{
					ContinuationCommitted: &corev1.ContinuationCommittedEvent{},
				},
			}
			if _, err := cs.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
				SessionID:          op.SessionID,
				OperationID:        op.OperationID,
				SourceSegmentID:    op.SourceSegmentID,
				TargetSegmentID:    op.TargetSegmentID,
				TargetExternalID:   targetSeg.ExternalSessionID,
				TargetExternalPath: targetSeg.ExternalSessionPath,
				TargetTurnID:       op.TargetTurnID,
				TargetAckRef:       outcome.TargetAckRef,
				Marker:             marker,
				CommittedEvent: &contracts.StoredEvent{
					SessionID:       op.SessionID,
					TurnID:          op.TargetTurnID,
					EventType:       "continuation_committed",
					TimestampUnixMs: nowMs,
					Frame:           committedFrame,
				},
				TimestampUnixMs: nowMs,
			}); err == nil {
				return
			}
		}

		// 无法判定：推进为 reconcile_required（绝不销毁未知远端句柄，purge = nil）。
		if err := cs.FailOrIsolateContinuationTx(
			ctx,
			op.SessionID,
			op.OperationID,
			op.TargetSegmentID,
			corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED,
			corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_RECONCILE_PENDING,
			continuationText(locale, "reconciling_do_not_resend"),
			nil,
			nowMs,
		); err != nil {
			slog.Warn("failed to transition dispatching continuation to reconcile_required",
				"session_id", op.SessionID,
				"operation_id", op.OperationID,
				"error", err,
			)
		}

	case corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED:
		// 保留 reconcile_required 等待用户显式决策。
	}
}

func (p *DaemonCorePool) findSessionSegmentByID(
	ctx context.Context,
	cs contracts.ContinuationStore,
	sessionID string,
	segmentID uint64,
) *contracts.SessionSegmentRecord {
	segs, err := cs.ListSessionSegments(ctx, sessionID)
	if err != nil {
		return nil
	}
	for _, seg := range segs {
		if seg != nil && seg.SegmentID == segmentID {
			return seg
		}
	}
	return nil
}

func (p *DaemonCorePool) buildSegmentPurgeForRecovery(
	ctx context.Context,
	cs contracts.ContinuationStore,
	sessionID string,
	segmentID uint64,
) *contracts.PendingExternalPurge {
	seg := p.findSessionSegmentByID(ctx, cs, sessionID, segmentID)
	if seg == nil || seg.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		return nil
	}
	extID := strings.TrimSpace(seg.ExternalSessionID)
	extPath := strings.TrimSpace(seg.ExternalSessionPath)
	if extID == "" && extPath == "" {
		return nil
	}
	nowMs := currentUnixMs()
	return &contracts.PendingExternalPurge{
		PurgeID:             "purge_" + uuid.NewString(),
		OriginSessionID:     sessionID,
		ProviderID:          contracts.ResolveEffectiveProviderID(seg.ProviderID, seg.HarnessKind),
		HarnessKind:         seg.HarnessKind,
		NamespaceKey:        seg.NamespaceKey,
		DedupKey:            buildSegmentPurgeDedupKey(seg.NamespaceKey, seg.ProviderID, extID, extPath),
		ExternalSessionID:   extID,
		ExternalSessionPath: extPath,
		LaunchProfileJSON:   seg.LaunchProfileJSON,
		NextRetryUnixMs:     nowMs,
		CreatedUnixMs:       nowMs,
	}
}

// ==============================
// 私有目标解析、隔离建会、首轮接纳监听与辅助函数
// ==============================

type candidateAcceptanceResult struct {
	accepted          bool
	ackRef            string
	externalSessionID string
	bufferedEvents    []contracts.CanonicalEvent
	startErr          error
	outcomeUnknown    bool
}

func dispatchAndAwaitCandidateAcceptance(
	ctx context.Context,
	acceptTimeout time.Duration,
	cand contracts.HarnessSession,
	input contracts.TurnInput,
) candidateAcceptanceResult {
	type startRes struct {
		handle contracts.TurnHandle
		err    error
	}
	startDoneCh := make(chan startRes, 1)
	go func() {
		h, err := cand.StartTurn(ctx, input)
		startDoneCh <- startRes{handle: h, err: err}
	}()

	evCh := cand.Events()
	timer := time.NewTimer(acceptTimeout)
	defer timer.Stop()

	var (
		res       candidateAcceptanceResult
		startDone bool
		evClosed  bool
	)

	for {
		if startDone && res.accepted {
			return res
		}
		if startDone && res.startErr != nil && !res.accepted {
			if !isDefinitePreDispatchError(res.startErr) {
				res.outcomeUnknown = true
			}
			return res
		}
		if startDone && evClosed && !res.accepted {
			res.outcomeUnknown = true
			return res
		}
		// 若驱动未提供事件流但 StartTurn 成功返回，则以 StartTurn 句柄确认接纳。
		if startDone && evCh == nil && res.startErr == nil {
			res.accepted = true
			return res
		}

		select {
		case sr := <-startDoneCh:
			startDone = true
			startDoneCh = nil
			res.startErr = sr.err
			if ext := strings.TrimSpace(sr.handle.ExternalSessionID); ext != "" {
				res.externalSessionID = ext
			}
			if res.ackRef == "" && strings.TrimSpace(sr.handle.TurnID) != "" {
				res.ackRef = strings.TrimSpace(sr.handle.TurnID)
			}

		case ev, ok := <-evCh:
			if !ok {
				evClosed = true
				evCh = nil
				continue
			}
			if ext := strings.TrimSpace(ev.ExternalSessionID); ext != "" {
				res.externalSessionID = ext
			}
			if ev.Kind == contracts.CanonicalEventTurnAccepted {
				if ev.TurnID == "" || ev.TurnID == input.TurnID {
					res.accepted = true
					if strings.TrimSpace(ev.ItemID) != "" {
						res.ackRef = strings.TrimSpace(ev.ItemID)
					} else if strings.TrimSpace(ev.TurnID) != "" {
						res.ackRef = strings.TrimSpace(ev.TurnID)
					}
				}
				// CanonicalEventTurnAccepted 为内部握手事件，严禁入缓冲或持久化到 events 表。
				continue
			}
			res.bufferedEvents = append(res.bufferedEvents, ev)
			if isCandidateTurnAcceptanceEvent(ev, input.TurnID) {
				res.accepted = true
				if res.ackRef == "" {
					res.ackRef = utility.FirstNonBlank(ev.ItemID, ev.ToolCallID, ev.TurnID, input.TurnID)
				}
			}

		case <-timer.C:
			if !res.accepted {
				res.outcomeUnknown = true
			}
			return res

		case <-ctx.Done():
			if !res.accepted {
				res.outcomeUnknown = true
			}
			return res
		}
	}
}

func isCandidateTurnAcceptanceEvent(ev contracts.CanonicalEvent, targetTurnID string) bool {
	if ev.TurnID != "" && targetTurnID != "" && ev.TurnID != targetTurnID {
		return false
	}
	switch ev.Kind {
	case contracts.CanonicalEventTextDelta,
		contracts.CanonicalEventThinkingDelta,
		contracts.CanonicalEventToolCallStarted,
		contracts.CanonicalEventApprovalRequested,
		contracts.CanonicalEventUsageUpdated,
		contracts.CanonicalEventTurnSettled:
		return true
	default:
		return false
	}
}

func isDefinitePreDispatchError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, contracts.ErrAuthRequired) ||
		errors.Is(err, contracts.ErrInvalidArgument) ||
		errors.Is(err, contracts.ErrPreconditionFailed) ||
		errors.Is(err, contracts.ErrUnsupported) ||
		errors.Is(err, contracts.ErrNotFound) {
		return true
	}
	var authErr *contracts.AuthRequiredError
	if errors.As(err, &authErr) {
		return true
	}
	switch status.Code(err) {
	case codes.InvalidArgument,
		codes.Unauthenticated,
		codes.PermissionDenied,
		codes.FailedPrecondition,
		codes.Unimplemented,
		codes.NotFound:
		return true
	}
	return false
}

func (p *DaemonCorePool) openContinuationCandidateHarness(
	ctx context.Context,
	srcRec contracts.SessionRecord,
	target *contracts.ResolvedContinuationTarget,
) (contracts.HarnessSession, string, error) {
	if p.harnesses == nil {
		return nil, "", fmt.Errorf("%w: harness provider is not configured", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	p.enforceMaxLiveProcessesForNewOpen(ctx, target.HarnessKind, srcRec.SessionID)

	pm := p.projectManager()
	var (
		reposSummary  string
		sandboxPaths  []string
		projectionDir string
	)
	if pm != nil {
		if srcRec.ProjectID != "" {
			if details, derr := pm.GetProject(ctx, srcRec.ProjectID); derr == nil && details != nil {
				if details.Project != nil {
					projectionDir = details.Project.ProjectionDir
				}
				sandboxPaths = collectSandboxAllowedPaths(details)
			}
		}
		reposSummary, _ = pm.BuildRegisteredReposSummary(ctx)
	}
	if projectionDir == "" && srcRec.ProjectID != "" {
		projectionDir = srcRec.EffectiveCWD
	}

	// 握手期间登记只读上下文，确保新目标在 session/new 回调 verdor-mcp-bridge 时可见。
	effectiveProviderID := contracts.ResolveEffectiveProviderID(target.ProviderID, target.HarnessKind)
	registeredOpening := false
	p.mu.Lock()
	if p.openingSessions == nil {
		p.openingSessions = make(map[string]openingSessionContext)
	}
	if _, exists := p.openingSessions[srcRec.SessionID]; !exists {
		p.openingSessions[srcRec.SessionID] = openingSessionContext{
			projectID:       srcRec.ProjectID,
			workspaceRoot:   srcRec.WorkspaceRoot,
			effectiveCWD:    srcRec.EffectiveCWD,
			projectionDir:   projectionDir,
			parentSessionID: srcRec.ParentSessionID,
			subSessionDepth: srcRec.SubSessionDepth,
			harnessKind:     target.HarnessKind,
			providerID:      effectiveProviderID,
		}
		registeredOpening = true
	}
	p.mu.Unlock()
	if registeredOpening {
		defer func() {
			p.mu.Lock()
			delete(p.openingSessions, srcRec.SessionID)
			p.mu.Unlock()
		}()
	}

	p.prepareSessionSkills(ctx, srcRec.SessionID, srcRec.ProjectID, srcRec.WorkspaceRoot, projectionDir)
	isolationMode := p.resolveHarnessIsolationMode(ctx, target.HarnessKind, effectiveProviderID)

	// 签发全新的会话级 MCP Bridge Token（源段旧令牌将在原子换段后精确吊销）。
	mcpSpec, err := p.issueMCPBridgeForSession(srcRec.SessionID)
	if err != nil {
		return nil, "", err
	}
	skillTools := p.skillToolRouter()
	skillsSummary, _ := p.buildSessionSkillsSummaryForOpen(
		ctx,
		srcRec.SessionID,
		srcRec.ProjectID,
		srcRec.WorkspaceRoot,
		target.HarnessKind,
		mcpSpec != nil,
		skillTools != nil,
	)

	var instruction contracts.InstructionSnapshot
	if p.config != nil {
		if snap, iErr := p.config.ResolveInstruction(ctx); iErr == nil && snap != nil {
			instruction = *snap
		}
	} else {
		instruction = srcRec.Instruction
	}

	pluginTools, pluginRT := p.composeSessionTools(ctx, srcRec.WorkspaceRoot, pm, srcRec.SubSessionDepth)
	// 严格以全新隔离外部会话启动（Restoring=false, ExternalSessionID=""），绝不继承源段外部会话或审批白名单。
	hSess, err := p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
		Restoring:              false,
		SessionID:              srcRec.SessionID,
		ProjectID:              srcRec.ProjectID,
		WorkspaceRoot:          srcRec.WorkspaceRoot,
		EffectiveCWD:           srcRec.EffectiveCWD,
		HarnessKind:            target.HarnessKind,
		ProviderID:             effectiveProviderID,
		AccountID:              contracts.NormalizeAccountID(target.AccountID),
		ExternalSessionID:      "",
		ModelProvider:          target.ModelProvider,
		ModelID:                target.ModelID,
		Instruction:            instruction,
		RegisteredReposSummary: reposSummary,
		SkillsSummary:          skillsSummary,
		SkillTools:             skillTools,
		ProposeRepoRename:      p.repoRenameTool(srcRec.SessionID, srcRec.ParentSessionID, target.HarnessKind),
		SandboxAllowedPaths:    sandboxPaths,
		PluginTools:            pluginTools,
		PluginRuntime:          pluginRT,
		PluginToolRouter:       p.pluginToolRouterForSession(),
		NativeExternalPlugins:  p.resolveNativeExternalPlugins(ctx),
		IsolationMode:          isolationMode,
		MCPBridge:              mcpSpec,
		ArtifactTools:          p.artifactToolRouter(),
		BrowserTools:           p.browserToolRouterForSession(ctx, srcRec.SessionID),
		QuickShellTools:        p.quickShellToolRouter(),
		ComputerTools:          p.computerToolRouter(),
		ComputerTokenAuth:      p.computerTokenAuthenticator(),
		HasTempCloneMount:      p.projectHasTempCloneMountOrHistory(ctx, srcRec.ProjectID, nil),
	})
	if err != nil {
		p.revokeMCPBridgeTokenIfMatch(srcRec.SessionID, mcpSpec)
		return nil, "", err
	}
	if strings.TrimSpace(skillsSummary) != "" {
		p.alignSessionSkillsBaseline(ctx, srcRec.SessionID)
	}
	mcpToken := ""
	if mcpSpec != nil {
		mcpToken = mcpSpec.Token
	}
	return hSess, mcpToken, nil
}

func (p *DaemonCorePool) resolveContinuationTarget(
	ctx context.Context,
	curRec contracts.SessionRecord,
	targetRef *corev1.ContinuationTargetRef,
) (*contracts.ResolvedContinuationTarget, error) {
	if targetRef == nil {
		return nil, fmt.Errorf("%w: target is required", contracts.ErrInvalidArgument)
	}
	resolver, ok := p.harnesses.(contracts.ContinuationTargetResolver)
	if !ok || resolver == nil {
		return &contracts.ResolvedContinuationTarget{
			ProviderID:           contracts.ResolveEffectiveProviderID(targetRef.GetProviderId(), targetRef.GetHarnessKind()),
			HarnessKind:          targetRef.GetHarnessKind(),
			ModelProvider:        strings.TrimSpace(targetRef.GetModelProvider()),
			ModelID:              strings.TrimSpace(targetRef.GetModelId()),
			SupportsContinuation: false,
			BlockedReason:        continuationText(p.continuationLocale(ctx), "runtime_continuation_disabled"),
		}, nil
	}
	resolved, err := resolver.ResolveContinuationTarget(ctx, contracts.ContinuationTargetSpec{
		ProviderID:     strings.TrimSpace(targetRef.GetProviderId()),
		AccountID:      strings.TrimSpace(targetRef.GetAccountId()),
		HarnessKind:    targetRef.GetHarnessKind(),
		ModelProvider:  strings.TrimSpace(targetRef.GetModelProvider()),
		ModelID:        strings.TrimSpace(targetRef.GetModelId()),
		WorkspaceRoot:  curRec.WorkspaceRoot,
		EffectiveCWD:   curRec.EffectiveCWD,
		HarnessOptions: maps.Clone(targetRef.GetHarnessOptions()),
	})
	if err != nil || resolved == nil {
		return resolved, err
	}
	p.calibrateContinuationTargetContextWindow(ctx, resolved)
	return resolved, nil
}

// calibrateContinuationTargetContextWindow 对跨渠道接续解析出的目标上下文窗口执行统一五级校准（design/0069）。
// 若存在用户显式绑定、原生配置上限或驱动未返回有效上限（ContextWindowTokens == 0），统一经
// [modelcatalog.ResolveEffectiveSpec] 补齐或按高优先级覆写，绝不篡改 target.ModelID。
func (p *DaemonCorePool) calibrateContinuationTargetContextWindow(
	ctx context.Context,
	target *contracts.ResolvedContinuationTarget,
) {
	if p == nil || target == nil {
		return
	}
	modelID := strings.TrimSpace(target.ModelID)
	if modelID == "" {
		return
	}

	var scopeProv string
	switch target.HarnessKind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		scopeProv = strings.TrimSpace(target.ModelProvider)
		if scopeProv == "" && strings.Contains(modelID, "::") {
			if left, right, ok := strings.Cut(modelID, "::"); ok && strings.TrimSpace(left) != "" && strings.TrimSpace(right) != "" {
				scopeProv = strings.TrimSpace(left)
				modelID = strings.TrimSpace(right)
			}
		}
	default:
		scopeProv = contracts.ResolveEffectiveProviderID(target.ProviderID, target.HarnessKind)
		if target.HarnessKind == corev1.HarnessKind_HARNESS_KIND_PI {
			if subProv := strings.TrimSpace(target.ModelProvider); subProv != "" && !strings.Contains(modelID, "/") {
				modelID = subProv + "/" + modelID
			}
		}
	}

	var modelsCfg *contracts.ModelsConfig
	if p.config != nil {
		if cfg, err := p.config.Models(ctx); err == nil {
			modelsCfg = cfg
		}
	}

	accountID := strings.TrimSpace(target.AccountID)
	var nativeCtx uint64
	var nativeSrc string
	if p.lookupNativeModelContext != nil {
		nativeCtx, nativeSrc = p.lookupNativeModelContext(scopeProv, accountID, modelID)
	}

	res := modelcatalog.ResolveEffectiveSpec(modelsCfg, p.modelCatalog, modelcatalog.EffectiveSpecInput{
		ScopeProviderID:      scopeProv,
		AccountID:            accountID,
		ModelID:              modelID,
		NativeContextWindow:  nativeCtx,
		NativeSource:         nativeSrc,
		RuntimeContextWindow: target.ContextWindowTokens,
		RuntimeSource:        modelcatalog.MatchSourceRuntime,
	})
	if res.Matched && res.ContextWindow > 0 {
		target.ContextWindowTokens = res.ContextWindow
	}
}

func (p *DaemonCorePool) reconcileContinuationTurn(
	ctx context.Context,
	target contracts.ContinuationReconcileTarget,
) (contracts.ContinuationReconcileOutcome, error) {
	resolver, ok := p.harnesses.(contracts.ContinuationTargetResolver)
	if !ok || resolver == nil {
		return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
	}
	return resolver.ReconcileContinuationTurn(ctx, target)
}

func (p *DaemonCorePool) determineContinuationReason(
	ctx context.Context,
	src contracts.SessionRecord,
	target *contracts.ResolvedContinuationTarget,
) corev1.ContinuationReason {
	srcProvider := contracts.ResolveEffectiveProviderID(src.ProviderID, src.HarnessKind)
	dstProvider := contracts.ResolveEffectiveProviderID(target.ProviderID, target.HarnessKind)
	if !strings.EqualFold(srcProvider, dstProvider) || src.HarnessKind != target.HarnessKind {
		return corev1.ContinuationReason_CONTINUATION_REASON_CROSS_PROVIDER
	}
	srcResolved, err := p.resolveContinuationTarget(ctx, src, &corev1.ContinuationTargetRef{
		ProviderId:    srcProvider,
		AccountId:     src.AccountID,
		HarnessKind:   src.HarnessKind,
		ModelProvider: src.ModelProvider,
		ModelId:       src.ModelID,
	})
	if err == nil && srcResolved != nil {
		if srcResolved.RecipientFingerprint != "" && target.RecipientFingerprint != "" &&
			srcResolved.RecipientFingerprint != target.RecipientFingerprint {
			return corev1.ContinuationReason_CONTINUATION_REASON_RECIPIENT_CHANGED
		}
	}
	if strings.TrimSpace(src.ModelProvider) != "" && strings.TrimSpace(target.ModelProvider) != "" &&
		!strings.EqualFold(strings.TrimSpace(src.ModelProvider), strings.TrimSpace(target.ModelProvider)) {
		return corev1.ContinuationReason_CONTINUATION_REASON_RECIPIENT_CHANGED
	}
	return corev1.ContinuationReason_CONTINUATION_REASON_CONTEXT_RESET_REQUIRED
}

func (p *DaemonCorePool) computeSessionProjectRevision(
	ctx context.Context,
	rec *contracts.SessionRecord,
	topoEpoch uint64,
) string {
	h := sha256.New()
	writeUint64(h, topoEpoch)
	if rec != nil {
		writeLenStr(h, rec.ProjectID)
		writeLenStr(h, rec.WorkspaceRoot)
		writeLenStr(h, rec.EffectiveCWD)
		writeLenStr(h, rec.WorktreePath)
		writeLenStr(h, rec.WorktreeBranch)
		if pm := p.projectManager(); pm != nil && rec.ProjectID != "" {
			if details, err := pm.GetProject(ctx, rec.ProjectID); err == nil && details != nil {
				if details.Project != nil {
					writeLenStr(h, details.Project.ProjectionDir)
				}
				mounts := slices.Clone(details.Mounts)
				slices.SortFunc(mounts, func(a, b *contracts.ProjectMountRecord) int {
					if a == nil || b == nil {
						return 0
					}
					return strings.Compare(a.MountID, b.MountID)
				})
				for _, m := range mounts {
					if m == nil {
						continue
					}
					writeLenStr(h, m.MountID)
					writeLenStr(h, m.RepoID)
					writeLenStr(h, m.MountAlias)
					writeLenStr(h, m.OriginRootPath)
					writeLenStr(h, m.ActiveTargetPath)
					writeLenStr(h, m.ActiveWorktreeBranch)
					writeLenStr(h, m.Status)
				}
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (p *DaemonCorePool) enrichOperationProtoWithMarker(
	ctx context.Context,
	cs contracts.ContinuationStore,
	op *contracts.ContinuationOperationRecord,
) *corev1.ContinuationOperation {
	if op == nil {
		return nil
	}
	var markerProto *corev1.ContinuationMarker
	if op.Phase == corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED && cs != nil {
		if markers, err := cs.ListContinuationMarkers(ctx, op.SessionID); err == nil {
			for _, m := range markers {
				if m != nil && m.OperationID == op.OperationID {
					markerProto = m.ToProto()
					break
				}
			}
		}
	}
	return op.ToProto(markerProto)
}

func resolvedTargetToProtoRecipient(t *contracts.ResolvedContinuationTarget) *corev1.ContinuationRecipient {
	if t == nil {
		return nil
	}
	return &corev1.ContinuationRecipient{
		DisplayLabel:         utility.FirstNonBlank(t.RecipientDisplayLabel, t.RecipientProvider, t.ProviderID),
		ProviderLabel:        utility.FirstNonBlank(t.RecipientProvider, t.ProviderID),
		AccountAlias:         t.RecipientAccountAlias,
		RecipientFingerprint: t.RecipientFingerprint,
	}
}

func computeCommitContinuationDigest(req *corev1.CommitContinuationRequest) string {
	h := sha256.New()
	writeLenStr(h, strings.TrimSpace(req.GetSessionId()))
	writeLenStr(h, strings.TrimSpace(req.GetPreviewId()))
	writeUint64(h, uint64(req.GetMode()))
	writeLenStr(h, strings.TrimSpace(req.GetConfirmedHistoryVersion()))
	writeLenStr(h, strings.TrimSpace(req.GetConfirmedPurifiedContentSha256()))
	writeLenStr(h, strings.TrimSpace(req.GetConfirmedTargetRecipientFingerprint()))

	keys := slices.Clone(req.GetSelectedHistoryAttachmentKeys())
	slices.Sort(keys)
	writeUint64(h, uint64(len(keys)))
	for _, k := range keys {
		writeLenStr(h, strings.TrimSpace(k))
	}

	writeLenStr(h, req.GetConfirmedSummaryText())
	writeLenStr(h, req.GetPrompt())
	writeUint64(h, uint64(len(req.GetMentions())))
	for _, m := range req.GetMentions() {
		writeLenStr(h, m)
	}
	writeUint64(h, uint64(len(req.GetAttachments())))
	for _, att := range req.GetAttachments() {
		if att == nil {
			continue
		}
		writeLenStr(h, att.GetName())
		writeLenStr(h, att.GetMimeType())
		writeUint64(h, uint64(att.GetKind()))
		writeLenStr(h, att.GetLocalPath())
		writeUint64(h, att.GetSizeBytes())
		dataSum := sha256.Sum256(att.GetData())
		_, _ = h.Write(dataSum[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func selectedAttachmentKeysMatch(selected []PurifiedSelectedAttachment, reqKeys []string) bool {
	if len(selected) == 0 && len(reqKeys) == 0 {
		return true
	}
	want := make(map[string]struct{}, len(selected))
	for _, s := range selected {
		if k := strings.TrimSpace(s.AttachmentKey); k != "" {
			want[k] = struct{}{}
		}
	}
	got := make(map[string]struct{}, len(reqKeys))
	for _, raw := range reqKeys {
		if k := strings.TrimSpace(raw); k != "" {
			got[k] = struct{}{}
		}
	}
	if len(want) != len(got) {
		return false
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			return false
		}
	}
	return true
}

func sumTurnAttachmentBytes(atts []*corev1.TurnAttachment) uint64 {
	var total uint64
	for _, att := range atts {
		if att == nil {
			continue
		}
		if sz := att.GetSizeBytes(); sz > 0 {
			total += sz
		} else {
			total += uint64(len(att.GetData()))
		}
	}
	return total
}

func loadSelectedHistoryTurnAttachments(selected []PurifiedSelectedAttachment) ([]contracts.TurnAttachment, error) {
	return loadSelectedHistoryTurnAttachmentsWithLocale(continuationLocaleFromContext(context.Background()), selected)
}

func loadSelectedHistoryTurnAttachmentsWithLocale(locale string, selected []PurifiedSelectedAttachment) ([]contracts.TurnAttachment, error) {
	if len(selected) == 0 {
		return nil, nil
	}
	out := make([]contracts.TurnAttachment, 0, len(selected))
	for _, att := range selected {
		ok, actualSize, reason := verifyLocalAttachmentReadableNoSymlinkEscapeWithLocale(locale, att.LocalPath, att.Kind)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, continuationHistoryAttachmentUnavailable(locale, att.Name, reason))
		}
		item := contracts.TurnAttachment{
			Name:      att.Name,
			MimeType:  att.MimeType,
			Kind:      att.Kind,
			LocalPath: att.LocalPath,
			SizeBytes: actualSize,
		}
		if att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE || att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_INLINE_FILE {
			data, err := os.ReadFile(att.LocalPath)
			if err != nil {
				return nil, status.Error(codes.FailedPrecondition, continuationHistoryAttachmentReadFailed(locale, att.Name))
			}
			item.Data = data
			item.SizeBytes = uint64(len(data))
		}
		out = append(out, item)
	}
	return out, nil
}

func extractCandidateExternalPath(h contracts.HarnessSession) string {
	if h == nil {
		return ""
	}
	if p, ok := h.(interface{ ExternalSessionPath() string }); ok {
		return strings.TrimSpace(p.ExternalSessionPath())
	}
	return ""
}

func mapContinuationTargetError(err error) error {
	return mapContinuationTargetErrorForLocale(continuationLocaleFromContext(context.Background()), err)
}

func mapContinuationTargetErrorForLocale(locale string, err error) error {
	if err == nil {
		return nil
	}
	if isBootstrapAuthRequiredError(err) {
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_AUTH_REQUIRED, continuationText(locale, "auth_required"))
	}
	if errors.Is(err, contracts.ErrNotFound) || errors.Is(err, contracts.ErrUnsupported) {
		return continuationStatusError(codes.FailedPrecondition, corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSUPPORTED_DRIVER, continuationText(locale, "target_unsupported"))
	}
	return mapDomainError(err)
}

func classifyContinuationOpenError(err error) (corev1.ContinuationErrorCode, string) {
	return classifyContinuationOpenErrorForLocale(continuationLocaleFromContext(context.Background()), err)
}

func classifyContinuationOpenErrorForLocale(locale string, err error) (corev1.ContinuationErrorCode, string) {
	if err == nil {
		return corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED, ""
	}
	if isBootstrapAuthRequiredError(err) {
		return corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_AUTH_REQUIRED, continuationText(locale, "auth_required")
	}
	if errors.Is(err, contracts.ErrIsolationProfileConflict) {
		return corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED, continuationText(locale, "isolation_conflict")
	}
	if errors.Is(err, contracts.ErrNotFound) || errors.Is(err, contracts.ErrUnsupported) {
		return corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_MODEL_UNAVAILABLE, continuationText(locale, "model_unavailable")
	}
	return corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED, continuationText(locale, "connect_target_failed")
}

func buildSegmentPurgeDedupKey(namespaceKey, providerID, extID, extPath string) string {
	handle := strings.TrimSpace(extID)
	if handle == "" {
		handle = strings.TrimSpace(extPath)
	}
	if handle == "" {
		return ""
	}
	ns := strings.TrimSpace(namespaceKey)
	if ns == "" {
		ns = strings.TrimSpace(providerID)
	}
	if ns == "" {
		return handle
	}
	return ns + "\x00" + handle
}
