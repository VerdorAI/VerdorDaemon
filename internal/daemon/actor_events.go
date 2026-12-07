package daemon

import (
	"context"
	"fmt"
	"strings"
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
	if ev.Kind == contracts.CanonicalEventSessionDetached {
		a.handleSessionDetached()
		return
	}
	a.touchActivity()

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
		if ev.ToolCallID != "" {
			a.activeToolCalls[ev.ToolCallID] = struct{}{}
		}
		inputJSON := ev.InputJSON
		if a.projects != nil && a.session.ProjectID != "" {
			inputJSON = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), inputJSON, nowMs)
		}
		a.acc.flushProse()
		updatedExistingToolUse := false
		if ev.ToolCallID != "" {
			for i := len(a.acc.blocks) - 1; i >= 0; i-- {
				tu := a.acc.blocks[i].GetToolUse()
				if tu != nil && tu.ToolCallId == ev.ToolCallID {
					if ev.ToolName != "" {
						tu.ToolName = ev.ToolName
					}
					if trimmed := strings.TrimSpace(inputJSON); trimmed != "" && trimmed != "{}" {
						tu.InputJson = inputJSON
					}
					updatedExistingToolUse = true
					break
				}
			}
		}
		if !updatedExistingToolUse {
			a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
				Block: &corev1.ContentBlock_ToolUse{
					ToolUse: &corev1.ToolUseContentBlock{
						ToolCallId: ev.ToolCallID,
						ToolName:   ev.ToolName,
						InputJson:  inputJSON,
					},
				},
			})
		}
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
		if ev.ToolCallID != "" {
			delete(a.activeToolCalls, ev.ToolCallID)
		}
		// 黄金安全边界：当所有在途工具调用落盘完成后、准备发起下一次模型请求前，
		// 优先执行权限模式切桶重启（天然携带最新挂载目录）；否则若有待同步的虚拟项目挂载变更，执行同桶无感重连并续跑。
		if len(a.activeToolCalls) == 0 {
			if a.pendingModeSwitch != nil {
				_ = a.executeMidTurnModeCutover(ctx)
			} else if a.pendingWorkspaceSync != nil {
				_ = a.executeMidTurnWorkspaceSyncCutover(ctx)
			}
		}

	case contracts.CanonicalEventApprovalRequested:
		approvalID := ev.ApprovalID
		if approvalID == "" {
			approvalID = "apr_" + uuid.NewString()
		}
		if a.pendingModeSwitch != nil && a.pendingModeSwitch.isYOLO {
			if len(a.activeToolCalls) == 0 {
				_ = a.executeMidTurnModeCutover(ctx)
				return
			}
			if a.harness != nil {
				_ = a.harness.ResolveApproval(ctx, approvalID, contracts.ApprovalDecision{
					Kind:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS,
					Reason: "auto-approved while cutting over to full-auto permission mode",
				})
				return
			}
		}
		a.harnessApprovalIDs[approvalID] = struct{}{}
		inputJSON := ev.InputJSON
		reason := ev.ApprovalReason
		if a.projects != nil && a.session.ProjectID != "" {
			inputJSON = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), inputJSON, nowMs)
			reason = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), reason, nowMs)
		}
		rec := &contracts.ApprovalRecord{
			ApprovalID:             approvalID,
			SessionID:              a.sessionID,
			TurnID:                 turnID,
			ToolCallID:             ev.ToolCallID,
			ToolName:               ev.ToolName,
			InputJSON:              inputJSON,
			Reason:                 reason,
			SupportsRewrite:        ev.SupportsRewrite,
			InteractionKind:        ev.InteractionKind,
			InteractionOptions:     append([]string(nil), ev.InteractionOptions...),
			InteractionPlaceholder: ev.InteractionPlaceholder,
			InteractionPrefill:     ev.InteractionPrefill,
			Status:                 "pending",
			CreatedUnixMs:          nowMs,
		}
		_ = a.handleExternalApproval(ctx, rec)

	case contracts.CanonicalEventUsageUpdated:
		var (
			turnUsageProto *corev1.UsageMetrics
			usageDelta     *contracts.UsageTotals
		)
		if ev.Usage != nil {
			turnUsage := *ev.Usage
			a.session.Usage.InputTokens += turnUsage.InputTokens
			a.session.Usage.OutputTokens += turnUsage.OutputTokens
			a.session.Usage.CacheReadTokens += turnUsage.CacheReadTokens
			a.session.Usage.CacheWriteTokens += turnUsage.CacheWriteTokens
			a.session.Usage.ThoughtTokens += turnUsage.ThoughtTokens
			a.session.Usage.CostUSD += turnUsage.CostUSD
			a.turnUsageEmitted = true
			turnUsageProto = turnUsage.ToProto()
			usageDelta = ev.Usage
		}
		var ctxWinProto *corev1.ContextWindowMetrics
		if ev.ContextWindow != nil {
			a.lastContextWindow = ev.ContextWindow.Clone()
			ctxWinProto = a.lastContextWindow.ToProto()
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_UsageUpdated{
				UsageUpdated: &corev1.UsageUpdatedEvent{
					TurnUsage:     turnUsageProto,
					SessionTotal:  a.session.Usage.ToProto(),
					ContextWindow: ctxWinProto,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "usage_updated", frame, nil, &contracts.SessionStatusUpdate{
			UsageDelta:    usageDelta,
			UpdatedUnixMs: nowMs,
		})

	case contracts.CanonicalEventTurnSettled:
		finalStatus := ev.TurnStatus
		if finalStatus == corev1.TurnStatus_TURN_STATUS_UNSPECIFIED {
			finalStatus = corev1.TurnStatus_TURN_STATUS_COMPLETED
		}
		var (
			turnUsageProto *corev1.UsageMetrics
			settledDelta   *contracts.UsageTotals
		)
		if ev.Usage != nil {
			turnUsageProto = ev.Usage.ToProto()
			// 仅当本轮尚未通过 UsageUpdated 记账时才在结算帧累加，彻底消除数据库二次累加。
			if !a.turnUsageEmitted {
				a.session.Usage.InputTokens += ev.Usage.InputTokens
				a.session.Usage.OutputTokens += ev.Usage.OutputTokens
				a.session.Usage.CacheReadTokens += ev.Usage.CacheReadTokens
				a.session.Usage.CacheWriteTokens += ev.Usage.CacheWriteTokens
				a.session.Usage.ThoughtTokens += ev.Usage.ThoughtTokens
				a.session.Usage.CostUSD += ev.Usage.CostUSD
				settledDelta = ev.Usage
			}
		}
		if ev.ContextWindow != nil {
			a.lastContextWindow = ev.ContextWindow.Clone()
		}
		var ctxWinProto *corev1.ContextWindowMetrics
		if a.lastContextWindow != nil {
			ctxWinProto = a.lastContextWindow.ToProto()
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
			UsageDelta:    settledDelta,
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
					Status:        finalStatus,
					ErrorMessage:  ev.ErrorMessage,
					TurnUsage:     turnUsageProto,
					UndoCount:     a.session.UndoCount,
					ContextWindow: ctxWinProto,
				},
			},
		}
		seq, _ := a.persistAndFanout(ctx, "turn_settled", frame, assistantMsg, statusUpd)
		a.session.ActiveTurnID = ""
		a.setActiveTurnID("")
		a.session.TurnStatus = finalStatus
		a.session.UpdatedUnixMs = nowMs
		a.turnUsageEmitted = false
		a.activeToolCalls = make(map[string]struct{})
		a.harnessApprovalIDs = make(map[string]struct{})

		if a.noticeBus != nil {
			a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				SessionId:  a.sessionID,
				Action:     "turn_settled",
				Title:      a.session.Title,
				TurnStatus: finalStatus,
				LatestSeq:  seq,
			})
		}

		// 若原轮次在工具完成后直接自然结束，则在空闲态完成目标权限重启或挂载目录重建，无需再发送续跑消息或落盘聊天提示。
		if a.pendingModeSwitch != nil {
			pending := a.pendingModeSwitch
			a.pendingModeSwitch = nil
			a.pendingWorkspaceSync = nil
			if _, err := a.reopenHarnessInPlace(ctx, pending.targetValue); err != nil {
				a.emitModeSwitchNotice(ctx, "error", "permission_mode_switch_failed", fmt.Sprintf("切换权限模式重启会话失败：%v", err))
			}
		} else if a.pendingWorkspaceSync != nil {
			_ = a.reopenHarnessForWorkspaceSync(ctx)
		}

		if a.parentSessionID != "" {
			nextSubState := contracts.SubSessionStateCompleted
			switch finalStatus {
			case corev1.TurnStatus_TURN_STATUS_FAILED:
				nextSubState = contracts.SubSessionStateFailed
			case corev1.TurnStatus_TURN_STATUS_ABORTED:
				nextSubState = contracts.SubSessionStateCancelled
			}
			a.session.SubSessionState = nextSubState
			a.SetSubSessionState(nextSubState)
			if a.onSubSessionStateChanged != nil {
				summary := extractSubSessionOutcomeSummary(assistantMsg, ev.ErrorMessage)
				a.onSubSessionStateChanged(a.sessionID, a.parentSessionID, nextSubState, a.session.Title, summary)
			}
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

	case contracts.CanonicalEventConfigOptionsUpdated:
		_, _, _ = a.persistConfigOptionsIfChanged(ctx, turnID, ev.ConfigOptions, "")

	case contracts.CanonicalEventQueueUpdated:
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_QueueUpdated{
				QueueUpdated: &corev1.QueueUpdatedEvent{
					Steering: append([]string(nil), ev.QueuedSteering...),
					FollowUp: append([]string(nil), ev.QueuedFollowUp...),
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "queue_updated", frame, nil, nil)
	}
}

func (a *SessionActor) handleExternalApproval(ctx context.Context, rec *contracts.ApprovalRecord) error {
	if rec == nil {
		return nil
	}
	if rec.SessionID == "" {
		rec.SessionID = a.sessionID
	}
	if rec.OriginSessionID == "" && a.parentSessionID != "" {
		rec.OriginSessionID = a.sessionID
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
	pendingProto := rec.ToPendingProto()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: rec.CreatedUnixMs,
		TurnId:          rec.TurnID,
		Event: &corev1.SessionServerFrame_ApprovalRequested{
			ApprovalRequested: &corev1.ApprovalRequestedEvent{
				Approval: pendingProto,
			},
		},
	}
	if _, err := a.persistAndFanout(ctx, "approval_requested", frame, nil, nil); err != nil {
		return err
	}
	if a.parentSessionID != "" && a.onSubSessionApprovalRequested != nil {
		parentApproval := proto.Clone(pendingProto).(*corev1.PendingApproval)
		if parentApproval.OriginSessionId == "" {
			parentApproval.OriginSessionId = a.sessionID
		}
		if a.projects != nil && a.session.ProjectID != "" {
			projDir := a.currentProjectionDir()
			parentApproval.InputJson = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, parentApproval.InputJson, parentApproval.CreatedUnixMs)
			parentApproval.Reason = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, parentApproval.Reason, parentApproval.CreatedUnixMs)
		}
		a.onSubSessionApprovalRequested(a.parentSessionID, &corev1.SessionServerFrame{
			SessionId:       a.parentSessionID,
			Seq:             0,
			TimestampUnixMs: rec.CreatedUnixMs,
			TurnId:          rec.TurnID,
			Event: &corev1.SessionServerFrame_ApprovalRequested{
				ApprovalRequested: &corev1.ApprovalRequestedEvent{
					Approval: parentApproval,
				},
			},
		})
	}
	if a.noticeBus != nil {
		originID := rec.OriginSessionID
		if originID == "" && a.parentSessionID != "" {
			originID = a.sessionID
		}
		a.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
			SessionId:          a.sessionID,
			ApprovalId:         rec.ApprovalID,
			ToolCallId:         rec.ToolCallID,
			ToolName:           rec.ToolName,
			Summary:            rec.Reason,
			OriginSessionId:    originID,
			ParentSessionId:    a.parentSessionID,
			ExpandsParentScope: rec.ExpandsParentScope,
		})
	}
	if a.parentSessionID != "" && a.SubSessionState() != contracts.SubSessionStateWaitingApproval {
		a.session.SubSessionState = contracts.SubSessionStateWaitingApproval
		a.SetSubSessionState(contracts.SubSessionStateWaitingApproval)
		if a.onSubSessionStateChanged != nil {
			a.onSubSessionStateChanged(a.sessionID, a.parentSessionID, contracts.SubSessionStateWaitingApproval, a.session.Title, "")
		}
	}
	return nil
}

func (a *SessionActor) handleDeliverSystemNotice(req systemNoticeReq) error {
	nowMs := time.Now().UnixMilli()
	level := strings.TrimSpace(req.level)
	if level == "" {
		level = "info"
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_SystemNotice{
			SystemNotice: &corev1.SystemNoticeEvent{
				Level:   level,
				Code:    req.code,
				Message: req.message,
			},
		},
	}
	_, err := a.persistAndFanout(req.ctx, "system_notice", frame, nil, nil)
	return err
}

func extractSubSessionOutcomeSummary(msg *contracts.StoredMessage, errMsg string) string {
	var parts []string
	if msg != nil {
		for _, blk := range msg.Blocks {
			if blk == nil {
				continue
			}
			if txt := blk.GetText(); txt != nil && strings.TrimSpace(txt.GetText()) != "" {
				parts = append(parts, strings.TrimSpace(txt.GetText()))
			}
		}
	}
	joined := strings.TrimSpace(strings.Join(parts, "\n"))
	if joined == "" && strings.TrimSpace(errMsg) != "" {
		joined = strings.TrimSpace(errMsg)
	}
	runes := []rune(joined)
	const maxRunes = 240
	if len(runes) > maxRunes {
		return string(runes[:maxRunes-3]) + "..."
	}
	return joined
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
	if a.parentSessionID != "" && !req.skipParentForward && a.onSubSessionApprovalResolved != nil {
		a.onSubSessionApprovalResolved(a.parentSessionID, &corev1.SessionServerFrame{
			SessionId:       a.parentSessionID,
			Seq:             0,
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
		})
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
