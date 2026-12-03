package daemon

import (
	"context"
	"time"

	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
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
		a.acc.flushProse()
		a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_ToolUse{
				ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					InputJson:  ev.InputJSON,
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
					InputJson:  ev.InputJSON,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_started", frame, nil, nil)

	case contracts.CanonicalEventToolCallDelta:
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallDelta{
				ToolCallDelta: &corev1.ToolCallDeltaEvent{
					ToolCallId:  ev.ToolCallID,
					ToolName:    ev.ToolName,
					OutputDelta: ev.OutputDelta,
					IsStderr:    ev.IsStderr,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_delta", frame, nil, nil)

	case contracts.CanonicalEventToolCallCompleted:
		a.acc.flushProse()
		a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					Output:     ev.Output,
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
					Output:     ev.Output,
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
		rec := &contracts.ApprovalRecord{
			ApprovalID:      approvalID,
			SessionID:       a.sessionID,
			TurnID:          turnID,
			ToolCallID:      ev.ToolCallID,
			ToolName:        ev.ToolName,
			InputJSON:       ev.InputJSON,
			Reason:          ev.ApprovalReason,
			SupportsRewrite: ev.SupportsRewrite,
			Status:          "pending",
			CreatedUnixMs:   nowMs,
		}
		if a.approvals != nil {
			_ = a.approvals.Register(ctx, rec)
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ApprovalRequested{
				ApprovalRequested: &corev1.ApprovalRequestedEvent{
					Approval: rec.ToPendingProto(),
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "approval_requested", frame, nil, nil)
		if a.noticeBus != nil {
			a.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
				SessionId:  a.sessionID,
				ApprovalId: approvalID,
				ToolCallId: ev.ToolCallID,
				ToolName:   ev.ToolName,
				Summary:    ev.ApprovalReason,
			})
		}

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
