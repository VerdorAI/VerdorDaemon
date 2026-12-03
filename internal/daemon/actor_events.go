package daemon

import (
	"context"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有 Harness 事件状态机与帧映射
// ==============================

func (a *SessionActor) handleHarnessEvent(ev contracts.CanonicalEvent) {
	ctx := context.Background()
	nowMs := ev.TimestampUnixMs
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	turnID := ev.TurnID
	if turnID == "" {
		turnID = a.session.ActiveTurnID
	}
	if ev.ExternalSessionID != "" {
		a.session.ExternalSessionID = ev.ExternalSessionID
	}

	switch ev.Kind {
	case contracts.CanonicalEventTextDelta:
		a.acc.text.WriteString(ev.TextDelta)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_TextDelta{
				TextDelta: &corev1.TextDeltaEvent{
					ItemId: ev.ItemID,
					Delta:  ev.TextDelta,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "text_delta", frame, nil, nil)

	case contracts.CanonicalEventThinkingDelta:
		a.acc.thinking.WriteString(ev.ThinkingDelta)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ThinkingDelta{
				ThinkingDelta: &corev1.ThinkingDeltaEvent{
					ItemId: ev.ItemID,
					Delta:  ev.ThinkingDelta,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "thinking_delta", frame, nil, nil)

	case contracts.CanonicalEventToolCallStarted:
		inputJSON := ev.InputJSON
		if a.projects != nil && a.session.ProjectID != "" {
			inputJSON = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), inputJSON, nowMs)
		}
		a.acc.flushProse()
		a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_ToolUse{
				ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					InputJson:  inputJSON,
				},
			},
		})
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallStarted{
				ToolCallStarted: &corev1.ToolCallStartedEvent{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					InputJson:  inputJSON,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_started", frame, nil, nil)

	case contracts.CanonicalEventToolCallDelta:
		outputDelta := ev.OutputDelta
		if a.projects != nil && a.session.ProjectID != "" {
			outputDelta = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), outputDelta, nowMs)
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallDelta{
				ToolCallDelta: &corev1.ToolCallDeltaEvent{
					ToolCallId:  ev.ToolCallID,
					ToolName:    ev.ToolName,
					OutputDelta: outputDelta,
					IsStderr:    ev.IsStderr,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_delta", frame, nil, nil)

	case contracts.CanonicalEventToolCallCompleted:
		output := ev.Output
		if a.projects != nil && a.session.ProjectID != "" {
			output = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), output, nowMs)
		}
		a.acc.flushProse()
		a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					Output:     output,
					IsError:    ev.IsError,
				},
			},
		})
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallCompleted{
				ToolCallCompleted: &corev1.ToolCallCompletedEvent{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					Output:     output,
					IsError:    ev.IsError,
					DurationMs: ev.DurationMs,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_completed", frame, nil, nil)

	case contracts.CanonicalEventApprovalRequested:
		approvalID := ev.ApprovalID
		if approvalID == "" {
			approvalID = "apr_" + uuid.NewString()
		}
		inputJSON := ev.InputJSON
		reason := ev.ApprovalReason
		if a.projects != nil && a.session.ProjectID != "" {
			inputJSON = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), inputJSON, nowMs)
			reason = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), reason, nowMs)
		}
		rec := &contracts.ApprovalRecord{
			ApprovalID:      approvalID,
			SessionID:       a.sessionID,
			TurnID:          turnID,
			ToolCallID:      ev.ToolCallID,
			ToolName:        ev.ToolName,
			InputJSON:       inputJSON,
			Reason:          reason,
			SupportsRewrite: ev.SupportsRewrite,
			Status:          "pending",
			CreatedUnixMs:   nowMs,
		}
		_ = a.handleExternalApproval(ctx, rec)

	case contracts.CanonicalEventUsageUpdated:
		var turnUsage contracts.UsageTotals
		if ev.Usage != nil {
			turnUsage = *ev.Usage
			a.session.Usage.InputTokens += turnUsage.InputTokens
			a.session.Usage.OutputTokens += turnUsage.OutputTokens
			a.session.Usage.CacheReadTokens += turnUsage.CacheReadTokens
			a.session.Usage.CacheWriteTokens += turnUsage.CacheWriteTokens
			a.session.Usage.CostUSD += turnUsage.CostUSD
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_UsageUpdated{
				UsageUpdated: &corev1.UsageUpdatedEvent{
					TurnUsage:    turnUsage.ToProto(),
					SessionTotal: a.session.Usage.ToProto(),
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "usage_updated", frame, nil, &contracts.SessionStatusUpdate{
			UsageDelta:    ev.Usage,
			UpdatedUnixMs: nowMs,
		})

	case contracts.CanonicalEventTurnSettled:
		finalStatus := ev.TurnStatus
		if finalStatus == corev1.TurnStatus_TURN_STATUS_UNSPECIFIED {
			finalStatus = corev1.TurnStatus_TURN_STATUS_COMPLETED
		}
		var turnUsageProto *corev1.UsageMetrics
		if ev.Usage != nil {
			turnUsageProto = ev.Usage.ToProto()
		}
		if ev.UndoCount > 0 {
			a.session.UndoCount = ev.UndoCount
		}
		emptyTurn := ""
		undoCount := a.session.UndoCount
		statusUpd := &contracts.SessionStatusUpdate{
			ActiveTurnID:  &emptyTurn,
			TurnStatus:    &finalStatus,
			UndoCount:     &undoCount,
			UsageDelta:    ev.Usage,
			UpdatedUnixMs: nowMs,
		}
		if a.session.ExternalSessionID != "" {
			extID := a.session.ExternalSessionID
			statusUpd.ExternalSessionID = &extID
		}

		assistantMsg := a.acc.finalize(a.sessionID, a.session.LatestSeq+1, nowMs)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_TurnSettled{
				TurnSettled: &corev1.TurnSettledEvent{
					Status:       finalStatus,
					ErrorMessage: ev.ErrorMessage,
					TurnUsage:    turnUsageProto,
					UndoCount:    a.session.UndoCount,
				},
			},
		}
		seq, _ := a.persistAndFanout(ctx, "turn_settled", frame, assistantMsg, statusUpd)
		a.session.ActiveTurnID = ""
		a.setActiveTurnID("")
		a.session.TurnStatus = finalStatus
		a.session.UpdatedUnixMs = nowMs

		if a.noticeBus != nil {
			a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				SessionId:  a.sessionID,
				Action:     "turn_settled",
				Title:      a.session.Title,
				TurnStatus: finalStatus,
				LatestSeq:  seq,
			})
		}

	case contracts.CanonicalEventSystemNotice:
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_SystemNotice{
				SystemNotice: &corev1.SystemNoticeEvent{
					Level:   ev.NoticeLevel,
					Code:    ev.NoticeCode,
					Message: ev.NoticeMessage,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "system_notice", frame, nil, nil)
	}
}

func (a *SessionActor) handleExternalApproval(ctx context.Context, rec *contracts.ApprovalRecord) error {
	if rec == nil {
		return nil
	}
	if rec.SessionID == "" {
		rec.SessionID = a.sessionID
	}
	if rec.TurnID == "" {
		rec.TurnID = a.session.ActiveTurnID
	}
	if rec.CreatedUnixMs == 0 {
		rec.CreatedUnixMs = time.Now().UnixMilli()
	}
	if a.approvals != nil {
		if err := a.approvals.Register(ctx, rec); err != nil {
			return err
		}
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: rec.CreatedUnixMs,
		TurnId:          rec.TurnID,
		Event: &corev1.SessionServerFrame_ApprovalRequested{
			ApprovalRequested: &corev1.ApprovalRequestedEvent{
				Approval: rec.ToPendingProto(),
			},
		},
	}
	if _, err := a.persistAndFanout(ctx, "approval_requested", frame, nil, nil); err != nil {
		return err
	}
	if a.noticeBus != nil {
		a.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
			SessionId:  a.sessionID,
			ApprovalId: rec.ApprovalID,
			ToolCallId: rec.ToolCallID,
			ToolName:   rec.ToolName,
			Summary:    rec.Reason,
		})
	}
	return nil
}

func (a *SessionActor) handleExternalApprovalResolved(req externalApprovalResolvedReq) error {
	nowMs := time.Now().UnixMilli()
	toolCallID := ""
	turnID := a.session.ActiveTurnID
	if req.rec != nil {
		toolCallID = req.rec.ToolCallID
		if req.rec.TurnID != "" {
			turnID = req.rec.TurnID
		}
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_ApprovalResolved{
			ApprovalResolved: &corev1.ApprovalResolvedEvent{
				ApprovalId:         req.approvalID,
				ToolCallId:         toolCallID,
				Decision:           req.decision.Kind,
				UpdatedInputJson:   req.decision.UpdatedInputJSON,
				Reason:             req.decision.Reason,
				ResolvedByClientId: req.clientID,
			},
		},
	}
	if _, err := a.persistAndFanout(req.ctx, "approval_resolved", frame, nil, nil); err != nil {
		return err
	}
	if a.noticeBus != nil {
		a.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
			SessionId:          a.sessionID,
			ApprovalId:         req.approvalID,
			Decision:           req.decision.Kind,
			ResolvedByClientId: req.clientID,
		})
	}
	return nil
}

func storedEventToFrame(ev *contracts.StoredEvent) *corev1.SessionServerFrame {
	if ev == nil {
		return nil
	}
	if ev.Frame != nil {
		cp, ok := proto.Clone(ev.Frame).(*corev1.SessionServerFrame)
		if ok {
			if cp.Seq == 0 {
				cp.Seq = ev.Seq
			}
			return cp
		}
	}
	if len(ev.PayloadBytes) > 0 {
		var f corev1.SessionServerFrame
		if err := proto.Unmarshal(ev.PayloadBytes, &f); err == nil {
			if f.Seq == 0 {
				f.Seq = ev.Seq
			}
			return &f
		}
	}
	return nil
}
