package daemon

import (
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf16"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有 Harness 事件状态机与帧映射
// ==============================

func clearSubagentToolCallSlots(active map[string]struct{}, subagentID string) bool {
	if len(active) == 0 || subagentID == "" {
		return false
	}
	prefix := contracts.ToolCallSlotKey(subagentID, "")
	removed := false
	for k := range active {
		if strings.HasPrefix(k, prefix) {
			delete(active, k)
			removed = true
		}
	}
	return removed
}

// firstPromptPreview 与 Desktop WelcomeStage 的 slice(0, 36) 对齐，按 UTF-16 码元计数。
func firstPromptPreview(cmd *corev1.SubmitTurnCommand) string {
	return firstPromptPreviewWithLimit(cmd, 36, "…")
}

// firstPromptPreview48 与旧版 Desktop useComposerSubmit 的 slice(0, 48) 对齐，按 UTF-16 码元计数。
func firstPromptPreview48(cmd *corev1.SubmitTurnCommand) string {
	return firstPromptPreviewWithLimit(cmd, 48, "")
}

func firstPromptPreviewWithLimit(cmd *corev1.SubmitTurnCommand, maxUTF16Units int, ellipsis string) string {
	if cmd == nil {
		return ""
	}
	text := strings.TrimSpace(cmd.GetPrompt())
	if text == "" && len(cmd.GetAttachments()) > 0 {
		text = strings.TrimSpace(cmd.GetAttachments()[0].GetName())
	}
	units := 0
	for i, r := range text {
		units += utf16.RuneLen(r)
		if units > maxUTF16Units {
			return text[:i] + ellipsis
		}
	}
	return text
}

// matchesFirstPromptPreview 判断当前会话标题是否与首条提问的截断预览一致，
// 同时兼容新版 WelcomeStage（36 UTF-16 码元+省略号）与旧版 useComposerSubmit（48 UTF-16 码元直截，design/0067）。
func matchesFirstPromptPreview(title string, cmd *corev1.SubmitTurnCommand) bool {
	trimmed := strings.TrimSpace(title)
	if trimmed == "" || cmd == nil {
		return false
	}
	if p36 := strings.TrimSpace(firstPromptPreview(cmd)); p36 != "" && trimmed == p36 {
		return true
	}
	if p48 := strings.TrimSpace(firstPromptPreview48(cmd)); p48 != "" && trimmed == p48 {
		return true
	}
	return false
}

func isDefaultPlaceholderTitle(title string) bool {
	trimmed := strings.TrimSpace(title)
	return trimmed == "" || trimmed == "New Chat" || trimmed == "新对话"
}

func (a *SessionActor) handleHarnessEvent(ev contracts.CanonicalEvent) {
	if ev.Kind == contracts.CanonicalEventTurnAccepted {
		// 内部生命周期接纳事件：仅在候选段换段握手阶段由专用监听协程消费，常规轮次静默忽略，绝不落盘 events 表。
		return
	}
	if ev.Kind == contracts.CanonicalEventSessionDetached {
		a.handleSessionDetached()
		return
	}
	if ev.Kind == contracts.CanonicalEventQuotaObserved {
		// 纯旁路订阅配额观测：异步转交 QuotaObserver，严禁阻塞 Actor 主循环或写入对话消息流（incidents/0012）。
		if a.quotaObserver != nil && ev.QuotaObserved != nil {
			providerID := a.ProviderID()
			if ev.QuotaObserved.ProviderId != "" {
				providerID = ev.QuotaObserved.ProviderId
			}
			accountID := contracts.NormalizeAccountID(a.session.AccountID)
			if strings.TrimSpace(ev.QuotaObserved.GetAccountId()) != "" {
				accountID = contracts.NormalizeAccountID(ev.QuotaObserved.GetAccountId())
			}
			snap, ok := proto.Clone(ev.QuotaObserved).(*corev1.ProviderQuotaSnapshot)
			if ok && snap != nil {
				snap.AccountId = accountID
				if strings.TrimSpace(snap.AccountLabel) == "" {
					snap.AccountLabel = a.resolveAccountLabel(context.Background(), providerID, accountID)
				}
				obs := a.quotaObserver
				go obs.RecordObserved(context.Background(), providerID, snap)
			}
		}
		return
	}
	// 后台异步任务与只读日志/时间线事件严格置于 TurnID / boundary.segment 过滤守卫之前，
	// 确保跨回合到达的后台输出与终态绝不被迟到回合守卫丢弃（design/0081）。
	if ev.Kind == contracts.CanonicalEventBackgroundTaskUpdated {
		a.handleObservedBackgroundTaskUpdated(ev)
		return
	}
	if ev.Kind == contracts.CanonicalEventBackgroundTaskLogChunk {
		a.handleObservedBackgroundTaskLogChunk(ev)
		return
	}
	if ev.Kind == contracts.CanonicalEventBackgroundTaskEvent {
		a.handleObservedBackgroundTaskEvent(ev)
		return
	}

	ctx, cancel := a.contextWithStop(defaultControlRPCTimeout)
	defer cancel()
	nowMs := ev.TimestampUnixMs
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	// 对外保持原宿主轮；前段迟到通知不得混入续跑段。
	// 已停止或已结算的续跑段不能再次结算空宿主轮。
	if ev.TurnID != "" && a.session.ActiveTurnID == "" && ev.TurnID == a.delivery.boundary.segment {
		return
	}
	if ev.TurnID != "" && a.delivery.boundary.segment != "" {
		if ev.TurnID != a.delivery.boundary.segment {
			return
		}
		ev.TurnID = a.session.ActiveTurnID
	}
	turnID := ev.TurnID
	if turnID == "" {
		turnID = a.session.ActiveTurnID
	}
	if ev.TurnID != "" && ev.SubagentID == "" && a.session.ActiveTurnID != "" && ev.TurnID != a.session.ActiveTurnID {
		return // 同一连接上迟到的上一轮主线事件不能改写下一轮；后台子代理事件豁免跨热交接过滤（BUG 0195 Q-03）。
	}
	// BUG 0202: 陈旧回合事件已提前拦截；空闲态（无活跃回合）下收到引擎后台被动推送的元数据事件
	// （usage / available_commands / config_options / session_info / prompt_suggestion）不得刷新
	// lastActivityUnixMs，防止把闲置或 draining 超龄 ACP 进程无限续命钉死；BUG 0195 子代理事件正常续期。
	if a.session.ActiveTurnID != "" || !isPassiveMetadataEvent(ev.Kind) {
		a.touchActivity()
	}
	if ev.ExternalSessionID != "" {
		a.session.ExternalSessionID = ev.ExternalSessionID
	}

	switch ev.Kind {
	case contracts.CanonicalEventTextDelta:
		if ev.SubagentID == "" {
			a.acc.text.WriteString(ev.TextDelta)
			a.acc.noteEventTime(nowMs)
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_TextDelta{
				TextDelta: &corev1.TextDeltaEvent{
					ItemId:     ev.ItemID,
					Delta:      ev.TextDelta,
					SubagentId: ev.SubagentID,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "text_delta", frame, nil, nil)
		if ev.SubagentID == "" {
			a.noteMainForegroundActivity(mainActivityText, nowMs)
		}

	case contracts.CanonicalEventThinkingDelta:
		if ev.SubagentID == "" {
			a.acc.thinking.WriteString(ev.ThinkingDelta)
			a.acc.noteEventTime(nowMs)
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ThinkingDelta{
				ThinkingDelta: &corev1.ThinkingDeltaEvent{
					ItemId:     ev.ItemID,
					Delta:      ev.ThinkingDelta,
					SubagentId: ev.SubagentID,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "thinking_delta", frame, nil, nil)
		if ev.SubagentID == "" {
			a.noteMainForegroundActivity(mainActivityThinking, nowMs)
		}

	case contracts.CanonicalEventToolEditProgress:
		if slot := contracts.ToolCallSlotKey(ev.SubagentID, ev.ToolCallID); true {
			if _, isComputer := a.resolveComputerToolCall(turnID, slot, ev.ToolName, ev.InputJSON); isComputer {
				return
			}
		}
		if ev.SubagentID == "" {
			a.noteMainForegroundActivity(mainActivityToolRunning, nowMs)
		}
		// 纯内存瞬时回调事件：直推 CallbackBus，严禁落盘 SQLite 或占用 WatchSession 序列号（BUG 0123）。
		if a.callbackBus == nil || ev.ToolEditProgress == nil {
			return
		}
		snap := ev.ToolEditProgress
		targetPath := snap.TargetPath
		previewSnippet := snap.PreviewSnippet
		if a.projects != nil && a.session.ProjectID != "" {
			projDir := a.currentProjectionDir()
			if targetPath != "" {
				targetPath = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, targetPath, nowMs)
			}
			if previewSnippet != "" {
				previewSnippet = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, previewSnippet, nowMs)
			}
		}
		a.callbackBus.PublishToolEditProgress(a.sessionID, turnID, nowMs, &corev1.ToolEditProgressCallback{
			ToolCallId:       ev.ToolCallID,
			ToolName:         ev.ToolName,
			SubagentId:       ev.SubagentID,
			TargetPath:       targetPath,
			AddedLines:       snap.AddedLines,
			RemovedLines:     snap.RemovedLines,
			StreamedBytes:    snap.StreamedBytes,
			ElapsedMs:        snap.ElapsedMs,
			PreviewSnippet:   previewSnippet,
			PreviewTruncated: snap.PreviewTruncated,
		})
		return

	case contracts.CanonicalEventToolCallStarted:
		slot := contracts.ToolCallSlotKey(ev.SubagentID, ev.ToolCallID)
		// 铁律（design/0093 §工作方式.4）：必须先对未翻译原始 ev.InputJSON 执行统一解包与 L1 归并，
		// 之后再对展示用 inputJSON 执行虚拟路径翻译，杜绝虚拟路径改写破坏双平面哈希匹配。
		rawInputJSON := ev.InputJSON
		unwrapped := nativetool.Unwrap(ev.ToolName, rawInputJSON)
		canonTool, isComputer := a.resolveComputerToolCall(turnID, slot, ev.ToolName, rawInputJSON)
		subTitle := ev.SubagentTitle
		if subTitle == "" && ev.SubagentID != "" {
			if subSnap := a.externalSubagents[ev.SubagentID]; subSnap != nil {
				subTitle = subSnap.GetTitle()
			}
		}
		if ev.ToolCallID != "" && a.acc.finished[slot] {
			a.onEditDiffToolCallStarted(ctx, turnID, slot, ev.ToolName, ev.ToolKind, ev.ToolTargetPaths, unwrapped, nowMs, true)
			correlatorMeta, newlyBound := a.nativeTools.OnHarnessToolStarted(slot, ev.ToolCallID, ev.SubagentID, subTitle, unwrapped, true)
			if ev.SubagentID == "" && correlatorMeta != nil {
				a.syncAccBlockToolMeta(ev.ToolCallID, correlatorMeta)
			}
			if isComputer {
				if newlyBound && correlatorMeta != nil {
					updFrame := &corev1.SessionServerFrame{
						SessionId:       a.sessionID,
						TimestampUnixMs: nowMs,
						TurnId:          turnID,
						Event: &corev1.SessionServerFrame_NativeToolUpdated{
							NativeToolUpdated: &corev1.NativeToolUpdatedEvent{
								ToolCallId:        ev.ToolCallID,
								NativeExecutionId: correlatorMeta.GetNativeExecutionId(),
								SubagentId:        ev.SubagentID,
								ToolMeta:          cloneNativeToolMeta(correlatorMeta),
							},
						},
					}
					_, _ = a.persistAndFanout(ctx, "native_tool_updated", updFrame, nil, nil)
				}
				return
			}
			inputJSON := rawInputJSON
			if a.projects != nil && a.session.ProjectID != "" {
				inputJSON = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), inputJSON, nowMs)
			}
			// BUG 0130 / BUG 0204 (#5a)：快速完成的工具可能先收到 tool_result（甚至先经历 TurnSettled finalize）
			// 再收到完整 tool_use 入参或真实 ask_question 工具名；允许对内存 blocks 及最近一次已结算消息原位补全并同步更新持久化，
			// 同时按正确 turnID 下发富化帧且不重开 activeToolCalls。
			changed, upgradedToAsk, updatedFinalizedMsg, matchedResult := a.backfillFinishedToolInput(ev.ToolCallID, ev.ToolName, &inputJSON)
			if ev.SubagentID != "" {
				if newlyBound && correlatorMeta != nil {
					updFrame := &corev1.SessionServerFrame{
						SessionId:       a.sessionID,
						TimestampUnixMs: nowMs,
						TurnId:          turnID,
						Event: &corev1.SessionServerFrame_NativeToolUpdated{
							NativeToolUpdated: &corev1.NativeToolUpdatedEvent{
								ToolCallId:        ev.ToolCallID,
								NativeExecutionId: correlatorMeta.GetNativeExecutionId(),
								SubagentId:        ev.SubagentID,
								ToolMeta:          cloneNativeToolMeta(correlatorMeta),
							},
						},
					}
					_, _ = a.persistAndFanout(ctx, "native_tool_updated", updFrame, nil, nil)
				}
				return
			}
			if !changed && !newlyBound {
				return
			}
			backfillTurnID := turnID
			if backfillTurnID == "" && updatedFinalizedMsg != nil {
				backfillTurnID = updatedFinalizedMsg.TurnID
			}
			if updatedFinalizedMsg != nil && a.store != nil {
				if updater, ok := a.store.(contracts.MessageBlocksUpdater); ok {
					if updErr := updater.UpdateMessageBlocks(ctx, a.sessionID, updatedFinalizedMsg); updErr != nil {
						slog.Warn("update finalized message blocks after late backfill failed",
							"session_id", a.sessionID,
							"message_id", updatedFinalizedMsg.MessageID,
							"tool_call_id", ev.ToolCallID,
							"error", sanitizeLogError(updErr),
						)
					}
				}
			}
			frame := &corev1.SessionServerFrame{
				SessionId:       a.sessionID,
				TimestampUnixMs: nowMs,
				TurnId:          backfillTurnID,
				Event: &corev1.SessionServerFrame_ToolCallStarted{
					ToolCallStarted: &corev1.ToolCallStartedEvent{
						ToolCallId:       ev.ToolCallID,
						ToolName:         ev.ToolName,
						InputJson:        inputJSON,
						SubagentId:       ev.SubagentID,
						ParentToolCallId: ev.ParentToolCallID,
						LinkedSubagentId: ev.LinkedSubagentID,
						RecognitionTier:  ev.RecognitionTier,
						ToolMeta:         cloneNativeToolMeta(correlatorMeta),
					},
				},
			}
			seqBackfill, _ := a.persistAndFanout(ctx, "tool_call_started", frame, nil, nil)
			isSettledCurrentTurnBackfill := updatedFinalizedMsg != nil &&
				a.session.ActiveTurnID == "" &&
				backfillTurnID != "" &&
				backfillTurnID == a.lastSettledTurnID
			if upgradedToAsk || (isSettledCurrentTurnBackfill && isAskQuestionToolName(ev.ToolName)) {
				_, isPrior := a.priorAskQuestionToolIDs[ev.ToolCallID]
				if !isPrior || isSettledCurrentTurnBackfill {
					if matchedResult == nil {
						for i := len(a.acc.blocks) - 1; i >= 0; i-- {
							if tr := a.acc.blocks[i].GetToolResult(); tr != nil && tr.ToolCallId == ev.ToolCallID {
								matchedResult = tr
								break
							}
						}
					}
					if matchedResult != nil && !matchedResult.IsError && !isAskQuestionAnsweredOutput(matchedResult.Output) {
						if !isSettledCurrentTurnBackfill {
							if a.activeTurnAskQuestionToolIDs == nil {
								a.activeTurnAskQuestionToolIDs = make(map[string]struct{})
							}
							a.activeTurnAskQuestionToolIDs[ev.ToolCallID] = struct{}{}
						}
						prevWait := a.waitingForDecision
						prevWaitTurn := a.waitingDecisionTurnID
						a.waitingForDecision = true
						a.waitingDecisionTurnID = backfillTurnID
						if order, ok := a.mainToolStartOrder[ev.ToolCallID]; ok && order > 0 {
							a.waitingDecisionToolStartSeq = order
						}
						if a.recaps != nil {
							a.recaps.pause(a.sessionID)
						}
						if a.waitingForDecision != prevWait || a.waitingDecisionTurnID != prevWaitTurn {
							a.evaluateForegroundPhaseLocked(nowMs, false)
							a.publishRuntimeStateChanged()
							if a.waitingForDecision != prevWait && a.noticeBus != nil {
								a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
									SessionId:          a.sessionID,
									Action:             "updated",
									Title:              a.Title(),
									TurnStatus:         a.session.TurnStatus,
									LatestSeq:          seqBackfill,
									WaitingForDecision: a.waitingForDecision,
									ForegroundPhase:    a.foregroundPhase,
								})
							}
						}
					}
				}
			}
			return
		}

		effectiveEditToolName := ev.ToolName
		if effectiveEditToolName == "" && ev.ToolCallID != "" && ev.SubagentID == "" {
			for i := len(a.acc.blocks) - 1; i >= 0; i-- {
				if tu := a.acc.blocks[i].GetToolUse(); tu != nil && tu.ToolCallId == ev.ToolCallID && tu.ToolName != "" {
					effectiveEditToolName = tu.ToolName
					break
				}
			}
		}
		a.onEditDiffToolCallStarted(ctx, turnID, slot, effectiveEditToolName, ev.ToolKind, ev.ToolTargetPaths, unwrapped, nowMs, false)
		toolMeta, _ := a.nativeTools.OnHarnessToolStarted(slot, ev.ToolCallID, ev.SubagentID, subTitle, unwrapped, false)
		inputJSON := rawInputJSON
		if isComputer {
			origToolName := ev.ToolName
			if strings.TrimSpace(origToolName) == "" {
				origToolName = canonTool
			}
			ev.ToolName = canonTool
			inputJSON = redactComputerToolInput(origToolName, rawInputJSON)
		} else if a.projects != nil && a.session.ProjectID != "" {
			inputJSON = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), inputJSON, nowMs)
		}
		if ev.ToolCallID != "" {
			a.activeToolCalls[slot] = struct{}{}
			if a.toolStartUnixMs == nil {
				a.toolStartUnixMs = make(map[string]int64)
			}
			if _, exists := a.toolStartUnixMs[slot]; !exists {
				a.toolStartUnixMs[slot] = nowMs
			}
		}
		if ev.SubagentID == "" {
			a.acc.flushProse()
			a.acc.noteEventTime(nowMs)
			updatedExistingToolUse := false
			if ev.ToolCallID != "" {
				for i := len(a.acc.blocks) - 1; i >= 0; i-- {
					tu := a.acc.blocks[i].GetToolUse()
					if tu != nil && tu.ToolCallId == ev.ToolCallID {
						if ev.ToolName != "" {
							tu.ToolName = ev.ToolName
						} else {
							ev.ToolName = tu.ToolName
						}
						if !isComputer {
							inputJSON = harness.PreserveToolPath(tu.InputJson, inputJSON)
						}
						tu.InputJson = inputJSON
						if canApplyMonotonicMeta(tu.ToolMeta, toolMeta) {
							tu.ToolMeta = cloneNativeToolMeta(toolMeta)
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
							ToolMeta:   cloneNativeToolMeta(toolMeta),
						},
					},
				})
			}
			if ev.LinkedSubagentID != "" && ev.ToolCallID != "" {
				if existingSub := a.externalSubagents[ev.LinkedSubagentID]; existingSub != nil && existingSub.ParentToolCallId == "" {
					existingSub.ParentToolCallId = ev.ToolCallID
				}
			}
		}
		var waitingDecisionChanged bool
		if ev.SubagentID == "" {
			var toolOrder uint64
			if ev.ToolCallID != "" {
				if a.mainToolStartOrder == nil {
					a.mainToolStartOrder = make(map[string]uint64)
				}
				if existingOrder, ok := a.mainToolStartOrder[ev.ToolCallID]; ok && existingOrder > 0 {
					toolOrder = existingOrder
				} else {
					a.toolStartSeq++
					toolOrder = a.toolStartSeq
					a.mainToolStartOrder[ev.ToolCallID] = toolOrder
				}
			} else {
				a.toolStartSeq++
				toolOrder = a.toolStartSeq
			}
			prevWait := a.waitingForDecision
			prevWaitTurn := a.waitingDecisionTurnID
			if isAskQuestionToolName(ev.ToolName) {
				isPriorTurnAsk := false
				if ev.ToolCallID != "" {
					_, isPriorTurnAsk = a.priorAskQuestionToolIDs[ev.ToolCallID]
				}
				if !isPriorTurnAsk {
					if ev.ToolCallID != "" {
						if a.activeTurnAskQuestionToolIDs == nil {
							a.activeTurnAskQuestionToolIDs = make(map[string]struct{})
						}
						a.activeTurnAskQuestionToolIDs[ev.ToolCallID] = struct{}{}
					}
					a.waitingForDecision = true
					a.waitingDecisionTurnID = turnID
					a.waitingDecisionToolStartSeq = toolOrder
					if a.recaps != nil {
						a.recaps.pause(a.sessionID)
					}
				}
			} else if a.waitingForDecision && !isNonBlockingPlanToolName(ev.ToolName) {
				// BUG 0204 (#2b): 伴生计划追踪工具（TodoWrite / update_plan / update_steps 等）不得误清待答态。
				a.waitingForDecision = false
				a.waitingDecisionTurnID = ""
				a.waitingDecisionToolStartSeq = 0
			}
			waitingDecisionChanged = a.waitingForDecision != prevWait
			if waitingDecisionChanged || a.waitingDecisionTurnID != prevWaitTurn {
				a.evaluateForegroundPhaseLocked(nowMs, false)
				a.publishRuntimeStateChanged()
			}
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallStarted{
				ToolCallStarted: &corev1.ToolCallStartedEvent{
					ToolCallId:       ev.ToolCallID,
					ToolName:         ev.ToolName,
					InputJson:        inputJSON,
					SubagentId:       ev.SubagentID,
					ParentToolCallId: ev.ParentToolCallID,
					LinkedSubagentId: ev.LinkedSubagentID,
					RecognitionTier:  ev.RecognitionTier,
					ToolMeta:         cloneNativeToolMeta(toolMeta),
				},
			},
		}
		seq, _ := a.persistAndFanout(ctx, "tool_call_started", frame, nil, nil)
		if ev.SubagentID == "" {
			a.noteMainForegroundActivity(mainActivityToolRunning, nowMs)
		}
		if waitingDecisionChanged && a.noticeBus != nil {
			a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				SessionId:          a.sessionID,
				Action:             "updated",
				Title:              a.Title(),
				TurnStatus:         a.session.TurnStatus,
				LatestSeq:          seq,
				WaitingForDecision: a.waitingForDecision,
				ForegroundPhase:    a.foregroundPhase,
			})
		}

	case contracts.CanonicalEventToolCallDelta:
		slot := contracts.ToolCallSlotKey(ev.SubagentID, ev.ToolCallID)
		canonTool, isComputer := a.resolveComputerToolCall(turnID, slot, ev.ToolName, ev.InputJSON)
		outputDelta := ev.OutputDelta
		if isComputer {
			ev.ToolName = canonTool
			outputDelta = ""
		} else if a.projects != nil && a.session.ProjectID != "" {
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
					SubagentId:  ev.SubagentID,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_delta", frame, nil, nil)
		if ev.SubagentID == "" {
			a.noteMainForegroundActivity(mainActivityToolRunning, nowMs)
		}

	case contracts.CanonicalEventToolCallCompleted:
		slot := contracts.ToolCallSlotKey(ev.SubagentID, ev.ToolCallID)
		unwrapped := nativetool.Unwrap(ev.ToolName, ev.InputJSON)
		canonTool, isComputer := a.resolveComputerToolCall(turnID, slot, ev.ToolName, ev.InputJSON)
		if ev.ToolCallID != "" && a.isToolCallUserStopped(ev.ToolCallID) {
			// 用户在前端手动直停关联后台任务后，紧随而来的工具收尾不应被持久化或呈现为失败。
			ev.IsError = false
		}
		toolMeta := a.nativeTools.OnHarnessToolCompleted(slot, unwrapped, ev.IsError)
		effectiveCompletedToolName := ev.ToolName
		if effectiveCompletedToolName == "" && ev.ToolCallID != "" && ev.SubagentID == "" {
			for i := len(a.acc.blocks) - 1; i >= 0; i-- {
				if tu := a.acc.blocks[i].GetToolUse(); tu != nil && tu.ToolCallId == ev.ToolCallID && tu.ToolName != "" {
					effectiveCompletedToolName = tu.ToolName
					break
				}
			}
		}
		a.onEditDiffToolCallCompleted(ctx, turnID, slot, effectiveCompletedToolName, ev.ToolKind, ev.ToolTargetPaths, unwrapped, ev.Output, ev.IsError, nowMs)
		durationMs := ev.DurationMs
		if ev.ToolCallID != "" {
			if startMs, ok := a.toolStartUnixMs[slot]; ok && startMs > 0 && nowMs >= startMs {
				if totalMs := nowMs - startMs; totalMs > durationMs {
					durationMs = totalMs
				}
			}
		}
		output := ev.Output
		if isComputer {
			ev.ToolName = canonTool
			output = redactComputerToolOutput(canonTool, ev.Output, ev.IsError, durationMs)
		} else if a.projects != nil && a.session.ProjectID != "" {
			output = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), output, nowMs)
		}
		var upgradedAskName bool
		var upgradedAskInput string
		if ev.SubagentID == "" {
			a.acc.flushProse()
			a.acc.noteEventTime(nowMs)
			if ev.ToolCallID != "" {
				for i := len(a.acc.blocks) - 1; i >= 0; i-- {
					tu := a.acc.blocks[i].GetToolUse()
					if tu != nil && tu.ToolCallId == ev.ToolCallID {
						if isAskQuestionToolName(ev.ToolName) && !isAskQuestionToolName(tu.ToolName) {
							tu.ToolName = ev.ToolName
							upgradedAskInput = tu.InputJson
							upgradedAskName = true
						}
						if canApplyMonotonicMeta(tu.ToolMeta, toolMeta) {
							tu.ToolMeta = cloneNativeToolMeta(toolMeta)
						}
						break
					}
				}
			}
			a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
				Block: &corev1.ContentBlock_ToolResult{
					ToolResult: &corev1.ToolResultContentBlock{
						ToolCallId: ev.ToolCallID,
						ToolName:   ev.ToolName,
						Output:     output,
						IsError:    ev.IsError,
						ToolMeta:   cloneNativeToolMeta(toolMeta),
					},
				},
			})
		}
		if upgradedAskName {
			// 完成帧才揭示真实 ask_question 工具名时，在 ToolCallCompleted 之前补发一条富化 ToolCallStarted 帧，
			// 确保在线前端时间线立即可将占位工具名升级为提问卡片。
			enrichedFrame := &corev1.SessionServerFrame{
				SessionId:       a.sessionID,
				TimestampUnixMs: nowMs,
				TurnId:          turnID,
				Event: &corev1.SessionServerFrame_ToolCallStarted{
					ToolCallStarted: &corev1.ToolCallStartedEvent{
						ToolCallId:       ev.ToolCallID,
						ToolName:         ev.ToolName,
						InputJson:        upgradedAskInput,
						SubagentId:       ev.SubagentID,
						LinkedSubagentId: ev.LinkedSubagentID,
						ToolMeta:         cloneNativeToolMeta(toolMeta),
					},
				},
			}
			_, _ = a.persistAndFanout(ctx, "tool_call_started", enrichedFrame, nil, nil)
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallCompleted{
				ToolCallCompleted: &corev1.ToolCallCompletedEvent{
					ToolCallId:       ev.ToolCallID,
					ToolName:         ev.ToolName,
					Output:           output,
					IsError:          ev.IsError,
					DurationMs:       durationMs,
					SubagentId:       ev.SubagentID,
					LinkedSubagentId: ev.LinkedSubagentID,
					ToolMeta:         cloneNativeToolMeta(toolMeta),
				},
			},
		}
		seqDone, toolErr := a.persistAndFanout(ctx, "tool_call_completed", frame, nil, nil)
		_, tracked := a.activeToolCalls[contracts.ToolCallSlotKey(ev.SubagentID, ev.ToolCallID)]
		if toolErr != nil {
			a.pauseDeliveries()
		}
		if ev.ToolCallID != "" {
			slot := contracts.ToolCallSlotKey(ev.SubagentID, ev.ToolCallID)
			delete(a.activeToolCalls, slot)
			delete(a.toolStartUnixMs, slot)
			if a.acc.finished == nil {
				a.acc.finished = make(map[string]bool)
			}
			a.acc.finished[slot] = true
		}
		// BUG 0097 & 0159: 区分「本回合新发起的非阻塞 ask_question 完成（仍待用户答复）」与
		// 「跨回合已作答收尾的旧 ask_question 完成（或输出已含答案/报错，须清零等待态）」。
		prevWaitDone := a.waitingForDecision
		prevWaitTurnDone := a.waitingDecisionTurnID
		if ev.SubagentID == "" && isAskQuestionToolName(ev.ToolName) {
			startedInCurrentTurn := true
			if ev.ToolCallID != "" {
				_, startedInCurrentTurn = a.activeTurnAskQuestionToolIDs[ev.ToolCallID]
				if !startedInCurrentTurn && tracked {
					if _, isPrior := a.priorAskQuestionToolIDs[ev.ToolCallID]; !isPrior {
						// 工具首帧以占位/通用名启动、完成帧才揭示 ask_question 名称时，按本回合新提问补录，杜绝误清等待态。
						startedInCurrentTurn = true
						if a.activeTurnAskQuestionToolIDs == nil {
							a.activeTurnAskQuestionToolIDs = make(map[string]struct{})
						}
						a.activeTurnAskQuestionToolIDs[ev.ToolCallID] = struct{}{}
					}
				}
			}
			if ev.IsError || !startedInCurrentTurn || isAskQuestionAnsweredOutput(ev.Output) {
				a.waitingForDecision = false
				a.waitingDecisionTurnID = ""
				a.waitingDecisionToolStartSeq = 0
			} else {
				a.waitingForDecision = true
				a.waitingDecisionTurnID = turnID
				if order, ok := a.mainToolStartOrder[ev.ToolCallID]; ok && order > 0 {
					a.waitingDecisionToolStartSeq = order
				} else if a.waitingDecisionToolStartSeq == 0 {
					a.toolStartSeq++
					a.waitingDecisionToolStartSeq = a.toolStartSeq
				}
				if a.recaps != nil {
					a.recaps.pause(a.sessionID)
				}
			}
		} else if ev.SubagentID == "" && a.waitingForDecision && !isAskQuestionToolName(ev.ToolName) && !isNonBlockingPlanToolName(ev.ToolName) {
			// BUG 0204 (#2b): 早于当前提问启动、仅晚数毫秒结束的同轮并行工具完成时不得误清 waitingForDecision；
			// 仅当该非提问工具确实晚于当前提问启动（或当前等待态无本轮启动序基准）时才清零。
			completedAfterAsk := a.waitingDecisionToolStartSeq == 0
			if !completedAfterAsk && ev.ToolCallID != "" {
				if order, ok := a.mainToolStartOrder[ev.ToolCallID]; ok && order > a.waitingDecisionToolStartSeq {
					completedAfterAsk = true
				}
			}
			if completedAfterAsk {
				a.waitingForDecision = false
				a.waitingDecisionTurnID = ""
				a.waitingDecisionToolStartSeq = 0
			}
		}
		if a.waitingForDecision != prevWaitDone || a.waitingDecisionTurnID != prevWaitTurnDone {
			a.evaluateForegroundPhaseLocked(nowMs, false)
			a.publishRuntimeStateChanged()
			if a.waitingForDecision != prevWaitDone && a.noticeBus != nil {
				a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
					SessionId:          a.sessionID,
					Action:             "updated",
					Title:              a.Title(),
					TurnStatus:         a.session.TurnStatus,
					LatestSeq:          seqDone,
					WaitingForDecision: a.waitingForDecision,
					ForegroundPhase:    a.foregroundPhase,
				})
			}
		}
		if ev.SubagentID == "" {
			kind := mainActivityToolCompleted
			if a.isAsyncWaitDispatchToolCompleted(ev.ToolCallID, effectiveCompletedToolName, ev.IsError) {
				kind = mainActivityAsyncToolCompleted
			}
			a.noteMainForegroundActivity(kind, nowMs)
		}
		// 黄金安全边界：当所有在途工具调用落盘完成且无阻断型异步等待物时，准备发起下一次模型请求前，
		// 优先执行权限模式切桶重启（天然携带最新挂载目录）；否则若有待同步的虚拟项目挂载变更，执行同桶无感重连并续跑。
		if len(a.activeToolCalls) == 0 {
			if !a.hasTurnBlockingAsyncWaiters() {
				if a.pendingModeSwitch != nil {
					_ = a.executeMidTurnModeCutover(ctx)
				} else if a.pendingWorkspaceSync != nil && a.workspaceSyncTimer == nil {
					_ = a.executeMidTurnWorkspaceSyncCutover(ctx)
				} else if tracked && ev.SubagentID == "" && toolErr == nil {
					a.requestBoundaryStop(ctx)
				}
			} else if tracked && ev.SubagentID == "" && toolErr == nil && a.pendingModeSwitch == nil && a.pendingWorkspaceSync == nil {
				a.requestBoundaryStop(ctx)
			}
		}

	case contracts.CanonicalEventApprovalRequested:
		approvalID := ev.ApprovalID
		if approvalID == "" {
			approvalID = "apr_" + uuid.NewString()
		}
		if a.pendingModeSwitch != nil && a.pendingModeSwitch.isYOLO {
			if len(a.activeToolCalls) == 0 && !a.hasTurnBlockingAsyncWaiters() {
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
			SubagentID:             ev.SubagentID,
			SubagentTitle:          ev.SubagentTitle,
			ElicitationID:          ev.ElicitationID,
			ElicitationURL:         ev.ElicitationURL,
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
		compactedUsage := false
		if ev.ContextWindow != nil {
			if ev.ContextWindow.Compacted {
				compactedUsage = true
				a.onContextCompacted(ctx, "", nil, nowMs, turnID, false, false, a.session.LatestSeq)
			}
			cw := a.calibrateContextWindow(ctx, ev.ContextWindow)
			a.attachContextComposition(ctx, cw, true)
			a.setLastContextWindow(cw)
			ctxWinProto = cw.ToProto()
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
		if compactedUsage {
			a.compactedCycleUsageSent = true
		}

	case contracts.CanonicalEventTurnSettled:
		// BUG 0098 & 0106: 收到已中断旧轮次的迟到驱动结算事件时，清空排空标记；若存在待排空续发的 SEND_NOW 队首则立即续发。
		if a.drainingTurnID != "" && ev.TurnID != "" && ev.TurnID == a.drainingTurnID {
			a.endComputerTurn(ctx, turnID, "turn_drained")
			a.standbyBrowserTurn(ctx, "turn_drained")
			a.releaseArtifactTurnLocks(turnID, "turn_drained")
			a.drainingTurnID = ""
			if a.session.ActiveTurnID == "" {
				a.maybeResumeDeferredSendNow(ctx)
				return
			}
		}
		if a.continueAtBoundary(ctx, &ev) {
			return
		}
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
		// 回合终态漏报兜底：仅对强产出未认领写操作（且无活跃外部子代理运行同名未归因工具）
		// 发射 synthetic=true 的 NativeToolUpdatedEvent，绝不污染父主线 a.acc.blocks（design/0093 §工作方式.4）。
		a.emitSyntheticNativeToolFallbacks(ctx, turnID, nowMs)

		assistantMsg := a.acc.finalize(a.sessionID, a.session.LatestSeq+1, nowMs)
		if ev.ContextWindow != nil && ev.ContextWindow.Compacted {
			a.onContextCompacted(ctx, "", nil, nowMs, turnID, false, false, a.session.LatestSeq)
		}
		a.recordAssistantCommittedInContextTracker(ctx, assistantMsg)
		if ev.ContextWindow != nil {
			cw := a.calibrateContextWindow(ctx, ev.ContextWindow)
			a.attachContextComposition(ctx, cw, false)
			a.setLastContextWindow(cw)
		} else if a.lastContextWindow != nil {
			cw := a.lastContextWindow.Clone()
			a.attachContextComposition(ctx, cw, false)
			a.setLastContextWindow(cw)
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

		settledReason, settledMeta := classifyTurnSettledError(finalStatus, ev.ErrorReason, ev.ErrorMetadata, ev.ErrorMessage)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_TurnSettled{
				TurnSettled: &corev1.TurnSettledEvent{
					Status:        finalStatus,
					ErrorMessage:  ev.ErrorMessage,
					ErrorReason:   settledReason,
					ErrorMetadata: settledMeta,
					TurnUsage:     turnUsageProto,
					UndoCount:     a.session.UndoCount,
					ContextWindow: ctxWinProto,
				},
			},
		}
		seq, persistErr := a.persistAndFanout(ctx, "turn_settled", frame, assistantMsg, statusUpd)
		if persistErr == nil && assistantMsg != nil && seq > 0 {
			assistantMsg.Seq = seq
			a.noteCommittedMessageSeq(seq)
		}
		// BUG 0159：若本轮因上游明确提示未决提问拒单而以 FAILED 结算，须立即恢复决策等待态并广播，
		// 禁止过早清零 waitingForDecision 导致问答卡消失与后续队列抢跑盲跑。
		restoredDecisionWait := false
		clearedDecisionWaitOnAbnormalSettle := false
		if finalStatus == corev1.TurnStatus_TURN_STATUS_FAILED &&
			a.activeTurnPrevWaitingForDecision &&
			(ev.PreserveWaitingForDecision || isPendingQuestionRejectionErrorMessage(ev.ErrorMessage)) {
			a.waitingForDecision = true
			a.waitingDecisionTurnID = a.activeTurnPrevWaitingDecisionTurnID
			restoredDecisionWait = true
		} else if finalStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED && !restoredDecisionWait && a.waitingForDecision {
			// 提问轮自身以 FAILED / 驱动 ABORTED 异常结束（非上一轮拒单恢复）时，同步清零未决决策等待态避免侧栏卡死。
			a.waitingForDecision = false
			a.waitingDecisionTurnID = ""
			a.waitingDecisionToolStartSeq = 0
			clearedDecisionWaitOnAbnormalSettle = true
		}
		waitingDecision := a.isWaitingForDecision()
		hasPendingApprovals := a.hasPendingApprovalsForTurnEndArchiveInLoop(ctx)
		activeTurnBeforeSettle := a.session.ActiveTurnID
		var (
			turnEndArchiveToRun    *pendingTurnEndArchive
			turnEndArchiveAbortLvl string
			turnEndArchiveAbortCod string
			pendingArchiveCleared  bool
		)
		if scheduled := a.pendingArchive; scheduled != nil {
			matchedTurn := turnID != "" && (scheduled.turnID == turnID || (activeTurnBeforeSettle != "" && scheduled.turnID == activeTurnBeforeSettle))
			a.setPendingArchiveLocked(nil)
			pendingArchiveCleared = true
			if matchedTurn {
				// 严格按 design/0042 §6.3 逐项核验七道「出问题中止」守卫（E1–E5；E7 由单轮内存态+turnID 天然保证；E6 在异步执行期兜底）。
				switch {
				case finalStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || persistErr != nil:
					// E1：本轮未正常完成或落盘异常
					turnEndArchiveAbortLvl = "warning"
					turnEndArchiveAbortCod = "turn_end_archive_aborted_turn"
				case waitingDecision || hasPendingApprovals:
					// E2：仍在等待人工决策（如 ask_question）或存在未决审批
					turnEndArchiveAbortLvl = "warning"
					turnEndArchiveAbortCod = "turn_end_archive_aborted_waiting"
				case a.hasPendingTurnEndQueueInLoop(ctx):
					// E3：存在未消费待发/插队/追问队列
					turnEndArchiveAbortLvl = "info"
					turnEndArchiveAbortCod = "turn_end_archive_aborted_queue"
				case a.pendingModeSwitch != nil || a.continuationOp != nil || strings.TrimSpace(a.session.PendingContinuationID) != "":
					// E4：存在待执行权限模式切换或跨渠道接续
					turnEndArchiveAbortLvl = "info"
					turnEndArchiveAbortCod = "turn_end_archive_cancelled"
				case a.hasActiveChildSessionsInLoop(ctx):
					// E5：仍有运行中或待审批直属子会话
					turnEndArchiveAbortLvl = "warning"
					turnEndArchiveAbortCod = "turn_end_archive_aborted_subsession"
				default:
					turnEndArchiveToRun = scheduled
				}
			}
		}
		canAdvance := persistErr == nil && turnID != "" && turnID == a.session.ActiveTurnID && finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED && a.pendingModeSwitch == nil && a.pendingWorkspaceSync == nil && !hasPendingApprovals && !waitingDecision && turnEndArchiveToRun == nil
		if waitingDecision || hasPendingApprovals || turnEndArchiveToRun != nil {
			// 等待用户答复（如非阻塞 ask_question）、待审批或本轮即将自动归档时，
			// 禁止触发回合后高阶合并总结（对话回顾 / 下一步推荐 / 自动打标），并取消残余防抖排期。
			if a.recaps != nil {
				a.recaps.pause(a.sessionID)
			}
		} else if persistErr == nil && a.store != nil && finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED &&
			a.session.ParentSessionID == "" && a.session.SubSessionDepth == 0 &&
			turnID != "" && turnID == a.session.ActiveTurnID && assistantMsg != nil && assistantMsg.TurnID == turnID && contracts.RecapText(assistantMsg) != "" {
			// 回合结束后统一经由单一合并调度器按需执行对话回顾、下一步推荐与已有标签管理，避免多次重复调用模型。
			if a.recaps != nil {
				recapCtx := ctx
				if loc := a.lastRecordedClientLocale(); loc != "" {
					recapCtx = i18n.WithLocale(ctx, loc)
				}
				a.recaps.enqueueWithContext(recapCtx, a.sessionID, turnID, seq)
			}
		}
		settledEditDiff := a.finalizeRollbackAfterTurn(ctx, turnID, false)
		if finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED && turnID != "" {
			a.lastSettledTurnID = turnID
		} else {
			a.lastSettledTurnID = ""
		}
		clearedPromptSuggestionOnAbnormalSettle := false
		if finalStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED && (a.promptSuggestion != "" || a.promptSuggestionTurnID != "") {
			a.promptSuggestion = ""
			a.promptSuggestionTurnID = ""
			clearedPromptSuggestionOnAbnormalSettle = true
		}
		a.session.ActiveTurnID = ""
		a.setActiveTurnID("")
		a.session.TurnStatus = finalStatus
		a.session.UpdatedUnixMs = nowMs
		a.endComputerTurn(ctx, turnID, "turn_settled_"+finalStatus.String())
		a.standbyBrowserTurn(ctx, "turn_settled_"+finalStatus.String())
		a.releaseArtifactTurnLocks(turnID, "turn_settled_"+finalStatus.String())
		a.turnUsageEmitted = false
		a.activeToolCalls = make(map[string]struct{})
		a.toolStartUnixMs = make(map[string]int64)
		a.toolStartSeq = 0
		a.mainToolStartOrder = nil
		a.waitingDecisionToolStartSeq = 0
		a.boundApprovalToolCallIDs = make(map[string]string)
		a.harnessApprovalIDs = make(map[string]struct{})
		if a.nativeTools != nil {
			a.nativeTools.Reset()
		}
		if len(a.activeTurnAskQuestionToolIDs) > 0 {
			if a.priorAskQuestionToolIDs == nil {
				a.priorAskQuestionToolIDs = make(map[string]struct{}, len(a.activeTurnAskQuestionToolIDs))
			}
			for id := range a.activeTurnAskQuestionToolIDs {
				a.priorAskQuestionToolIDs[id] = struct{}{}
			}
		}
		a.activeTurnAskQuestionToolIDs = nil
		a.activeTurnPrevWaitingForDecision = false
		a.activeTurnPrevWaitingDecisionTurnID = ""
		// 父回合结算后：保留底层 Harness 存活且支持跨回合后台运行的外部子代理（Claude Agent / Codex / 原生 ACP L1），
		// 以及正常完成时通过 WAITING_ASYNC 热交接继承且仍由底层 transcript 桥活跃监控的子代理（BUG 0195 Q-05）；
		// 异常中止/失败或失联句柄下的孤儿运行态统一收敛为 unknown，并同步只读镜像。
		if finalStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || a.harness == nil {
			clear(a.inheritedExternalSubagents)
		}
		for _, snap := range a.externalSubagents {
			if snap == nil || !isSubagentActiveState(snap.State) {
				continue
			}
			if a.harness != nil && (isCrossTurnCapableSubagent(snap) ||
				(finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED && a.isInheritedExternalSubagent(snap.GetSubagentId()))) {
				continue
			}
			snap.State = "unknown"
			delete(a.inheritedExternalSubagents, strings.TrimSpace(snap.GetSubagentId()))
		}
		a.syncExternalSubagentsMirror()
		prevForegroundBeforeSettle := a.foregroundPhase
		a.resetTurnForegroundTracking(nowMs, false)
		postSettleWaitingAsync := a.foregroundPhase == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC
		if restoredDecisionWait || clearedDecisionWaitOnAbnormalSettle || pendingArchiveCleared || clearedPromptSuggestionOnAbnormalSettle || a.foregroundPhase != prevForegroundBeforeSettle || postSettleWaitingAsync {
			a.publishRuntimeStateChanged()
		} else {
			a.buildRuntimeStateLocked()
		}
		if turnEndArchiveAbortCod != "" {
			a.emitTurnEndArchiveNoticeLocked(ctx, turnID, turnEndArchiveAbortLvl, turnEndArchiveAbortCod, nil)
		}

		var previewSummary string
		var errorSummary string
		switch finalStatus {
		case corev1.TurnStatus_TURN_STATUS_COMPLETED:
			previewSummary = buildTurnNotificationPreview(assistantMsg, turnNotificationSummaryMaxRunes)
		case corev1.TurnStatus_TURN_STATUS_FAILED:
			errorSummary = sanitizeTurnNotificationError(ev.ErrorMessage, turnNotificationSummaryMaxRunes)
		}
		if finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED && !waitingDecision && postSettleWaitingAsync {
			a.deferredCompletionNotice = &deferredCompletionNoticeState{
				previewSummary: previewSummary,
				editDiff:       settledEditDiff,
			}
		} else {
			a.deferredCompletionNotice = nil
		}

		if a.noticeBus != nil {
			a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				SessionId:          a.sessionID,
				Action:             "turn_settled",
				Title:              a.Title(),
				TurnStatus:         finalStatus,
				LatestSeq:          seq,
				PreviewSummary:     previewSummary,
				ErrorSummary:       errorSummary,
				WaitingForDecision: waitingDecision,
				ForegroundPhase:    a.foregroundPhase,
				EditDiff:           settledEditDiff,
			})
		}
		if a.onAutomationTurnSettled != nil && turnID != "" {
			cb := a.onAutomationTurnSettled
			sid := a.sessionID
			tid := turnID
			st := finalStatus
			errMsg := ev.ErrorMessage
			go cb(context.Background(), sid, tid, st, errMsg)
		}
		if a.onTurnSettledWorktreeReconcile != nil {
			if projID := strings.TrimSpace(a.ProjectID()); projID != "" {
				cb := a.onTurnSettledWorktreeReconcile
				go cb(projID)
			}
		}

		// BUG 0108 / BUG 0147: 若回合已结算但仍有悬挂未回执、已受理未消费或审批期暂存的原生插入，
		// 立即收敛为可追踪状态，绝不误标为已消费，并在存在结果未知项时暂停普通队列抢跑。
		if len(a.delivery.steering) > 0 || len(a.delivery.steerQueued) > 0 || len(a.delivery.steerDeferred) > 0 {
			if a.convergePendingSteerOnInterrupt(ctx, "turn settled before steer confirmation") {
				canAdvance = false
			}
		}

		// 若原轮次在工具完成后直接自然结束，则在循环外异步完成目标权限/模型/思考深度重启或挂载目录重建，严禁阻塞 Actor 主循环（BUG 0108）。
		if a.pendingModeSwitch != nil {
			pending := a.pendingModeSwitch
			a.pendingModeSwitch = nil
			a.pendingWorkspaceSync = nil
			a.stopWorkspaceSyncTimer()
			idleKind := reopenKindModeIdle
			if strings.TrimSpace(pending.targetValue) == "" {
				if strings.TrimSpace(pending.targetModel) != "" {
					idleKind = reopenKindModelIdle
				} else if strings.TrimSpace(pending.targetEffort) != "" {
					idleKind = reopenKindEffortIdle
				}
			}
			a.startAsyncReopen(reopenHarnessSpec{
				kind:           idleKind,
				targetMode:     pending.targetValue,
				isYOLO:         pending.isYOLO,
				modelOptionID:  pending.modelOptionID,
				targetModel:    pending.targetModel,
				effortOptionID: pending.effortOptionID,
				targetEffort:   pending.targetEffort,
			})
		} else if a.pendingWorkspaceSync != nil && a.workspaceSyncTimer == nil {
			a.startAsyncReopen(reopenHarnessSpec{
				kind: reopenKindWorkspaceSync,
			})
		}

		// BUG 0098: 若本轮结算后底层驱动已进入不可复用态（如边界停止超时），立即冻结队列禁止自动出队，
		// 并在下一轮发起或显式恢复前自动安全关闭换代重建。
		if isHarnessUnusable(a.harness) {
			a.pauseDeliveries()
			canAdvance = false
			slog.Warn("harness became unusable after turn settled; deliveries paused pending recovery",
				"session_id", a.sessionID,
				"harness_gen", a.harnessGen,
				"pid", harnessProcessPID(a.harness),
				"turn_id", turnID,
				"status", finalStatus.String(),
			)
		}

		if a.delivery.store != nil {
			if a.onDeliveryBoundary(canAdvance) {
				return
			}
		} else if canAdvance {
			a.dispatchQueuedTurn(ctx)
			if a.session.ActiveTurnID != "" {
				return
			}
		}

		// 网络代理热切换延后休眠：若活跃回合期间发生代理变更且此刻已回归安全空闲态，立即休眠释放旧代理进程（design/0089）。
		if a.hibernateAfterTurn.Load() && a.session.ActiveTurnID == "" {
			seqBefore := a.proxyRefreshSeq.Load()
			if a.handleHibernateIfIdle(hibernateReq{idleTTL: 0, forceLRU: true}) {
				if a.proxyRefreshSeq.Load() == seqBefore {
					a.hibernateAfterTurn.Store(false)
				}
			}
		}

		// 仅在回合正常完成、未触发排队续发/归档/重启/休眠且底层句柄健康时，在空闲窗口异步预热下一轮快照（BUG 0197 P2-1）。
		if persistErr == nil &&
			finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED &&
			turnEndArchiveToRun == nil &&
			a.pendingModeSwitch == nil &&
			a.pendingWorkspaceSync == nil &&
			a.session.ActiveTurnID == "" &&
			a.harness != nil &&
			!isHarnessUnusable(a.harness) &&
			a.rollback != nil {
			a.rollback.ScheduleIdlePreFork(ctx, turnID)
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
		a.autoHandoverNewSessionIfNeeded(ctx, nowMs)
		if turnEndArchiveToRun != nil {
			a.launchTurnEndArchiveAsync(turnEndArchiveToRun, a.resolveNoticeLocale(ctx))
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
					Params:  redact.SanitizeErrorMetadata(ev.NoticeParams),
				},
			},
		}
		preNoticeSeq := a.session.LatestSeq
		_, _ = a.persistAndFanout(ctx, "system_notice", frame, nil, nil)
		if ev.NoticeCode == "pi_compaction_end" || ev.NoticeCode == "context_compacted" {
			// NoticeMessage 是 UI 提示文案（如「上下文压缩已完成」），严禁写入 CompactionSummary；
			// 若当前周期已由前序 UsageUpdated(Compacted=true) 完成重置且本次未带新水位，直接幂等跳过。
			if !(a.compactedCycleActive && ev.ContextWindow == nil) {
				a.onContextCompacted(ctx, "", ev.ContextWindow, nowMs, turnID, ev.ContextWindow != nil, false, preNoticeSeq)
			}
		}

	case contracts.CanonicalEventConfigOptionsUpdated:
		nextOpts := preservePermissionModeOptionIfOmitted(a.session.ConfigOptions, ev.ConfigOptions)
		_, _, _ = a.persistConfigOptionsIfChanged(ctx, turnID, nextOpts, "")

	case contracts.CanonicalEventQueueUpdated:
		a.delivery.engineSteer = append([]string(nil), ev.QueuedSteering...)
		a.delivery.engineFollow = append([]string(nil), ev.QueuedFollowUp...)
		a.publishQueue(ctx)

	case contracts.CanonicalEventSteerConsumed:
		a.handleSteerConsumed(ctx, turnID, ev.ItemID, ev.TextDelta)

	case contracts.CanonicalEventSubagentUpdated:
		subID := strings.TrimSpace(ev.SubagentID)
		if subID == "" {
			return
		}
		subCWD := ev.SubagentCWD
		if subCWD != "" && a.projects != nil && a.session.ProjectID != "" {
			projDir := a.currentProjectionDir()
			if projDir != "" && filepath.Clean(subCWD) == filepath.Clean(projDir) {
				subCWD = ""
			} else {
				subCWD = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, subCWD, nowMs)
			}
		}
		prevSnap := a.externalSubagents[subID]
		wasSubActive := prevSnap != nil && isSubagentActiveState(prevSnap.GetState())
		snap := &corev1.ExternalSubagentSnapshot{
			SubagentId:       subID,
			ParentSubagentId: ev.ParentSubagentID,
			ParentToolCallId: ev.ParentToolCallID,
			RecognitionTier:  ev.RecognitionTier,
			Title:            ev.SubagentTitle,
			Description:      ev.SubagentDescription,
			State:            ev.SubagentState,
			CanCancel:        ev.SubagentCanCancel,
			Cwd:              subCWD,
			UpdatedUnixMs:    nowMs,
			ModelId:          runtimesnapshot.NormalizeSubagentModel(ev.SubagentModel),
			ModelProvider:    strings.TrimSpace(ev.SubagentModelProvider),
		}
		runtimesnapshot.FillSubagentMetadata(snap, prevSnap)
		a.externalSubagents[subID] = proto.Clone(snap).(*corev1.ExternalSubagentSnapshot)
		nowSubActive := isSubagentActiveState(snap.GetState())
		if a.externalSubagentOriginTurns == nil {
			a.externalSubagentOriginTurns = make(map[string]string)
		}
		if nowSubActive {
			if !wasSubActive {
				a.externalSubagentOriginTurns[subID] = a.session.ActiveTurnID
			}
		} else {
			delete(a.externalSubagentOriginTurns, subID)
			delete(a.inheritedExternalSubagents, subID)
		}
		a.syncExternalSubagentsMirror()
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_SubagentUpdated{
				SubagentUpdated: &corev1.SubagentUpdatedEvent{
					Subagent: snap,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "subagent_updated", frame, nil, nil)
		if nowSubActive {
			originTurn := a.externalSubagentOriginTurns[subID]
			if originTurn == "" || originTurn == a.session.ActiveTurnID {
				a.noteAsyncWaiterDispatched()
			}
		}
		// 仅当子代理明确进入终态（idle / failed / cancelled）时清理其残留工具槽位（state == null 或 unknown 不代表工具已停止，严禁提前触发热切）。
		clearedSubTools := false
		if ev.SubagentState == "idle" || ev.SubagentState == "failed" || ev.SubagentState == "cancelled" {
			clearedSubTools = clearSubagentToolCallSlots(a.activeToolCalls, subID)
		}
		a.evaluateForegroundPhaseLocked(nowMs, true)
		if !nowSubActive && len(a.activeToolCalls) == 0 && !a.hasTurnBlockingAsyncWaiters() {
			if a.pendingModeSwitch != nil {
				_ = a.executeMidTurnModeCutover(ctx)
			} else if a.pendingWorkspaceSync != nil && a.workspaceSyncTimer == nil {
				_ = a.executeMidTurnWorkspaceSyncCutover(ctx)
			} else if clearedSubTools {
				a.requestBoundaryStop(ctx)
			}
		}

	case contracts.CanonicalEventSubagentMessage:
		content := ev.TextDelta
		if content != "" && a.projects != nil && a.session.ProjectID != "" {
			content = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), content, nowMs)
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_SubagentMessage{
				SubagentMessage: &corev1.SubagentMessageEvent{
					MessageId:           ev.ItemID,
					SenderSubagentId:    ev.SenderSubagentID,
					RecipientSubagentId: ev.RecipientSubagentID,
					Content:             content,
					IsChunk:             ev.IsMessageChunk,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "subagent_message", frame, nil, nil)

	case contracts.CanonicalEventCompactionUpdated:
		summary := ev.CompactionSummary
		if summary != "" && a.projects != nil && a.session.ProjectID != "" {
			summary = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), summary, nowMs)
		}
		compReason, compMeta := classifyCompactionError(ev.CompactionStatus, ev.ErrorReason, ev.ErrorMetadata, ev.ErrorMessage)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_CompactionUpdated{
				CompactionUpdated: &corev1.CompactionUpdatedEvent{
					CompactionId:  ev.CompactionID,
					Status:        ev.CompactionStatus,
					Summary:       summary,
					ErrorMessage:  ev.ErrorMessage,
					ErrorReason:   compReason,
					ErrorMetadata: compMeta,
				},
			},
		}
		preCompactSeq := a.session.LatestSeq
		_, _ = a.persistAndFanout(ctx, "compaction_updated", frame, nil, nil)
		if ev.SubagentID == "" {
			a.noteMainForegroundActivity(mainActivityOther, nowMs)
		}
		if strings.EqualFold(strings.TrimSpace(ev.CompactionStatus), "completed") {
			a.onContextCompacted(ctx, summary, ev.ContextWindow, nowMs, turnID, true, false, preCompactSeq)
		}

	case contracts.CanonicalEventAvailableCommandsUpdated:
		cloned := runtimesnapshot.CloneSlashCommands(ev.AvailableCommands)
		a.cachedCommands.Store(&cloned)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_AvailableCommandsUpdated{
				AvailableCommandsUpdated: &corev1.AvailableCommandsUpdatedEvent{
					Commands: runtimesnapshot.CloneSlashCommands(ev.AvailableCommands),
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "available_commands_updated", frame, nil, nil)

	case contracts.CanonicalEventPromptSuggestionUpdated:
		a.handlePromptSuggestionUpdatedEvent(ev)

	case contracts.CanonicalEventPlanUpdated:
		a.handlePlanUpdatedEvent(ctx, ev, turnID, nowMs)

	case contracts.CanonicalEventSessionInfoUpdated:
		newTitle := strings.TrimSpace(ev.SessionTitle)
		current := a.Title()
		if ev.SubagentID != "" || newTitle == "" || a.IsUserRenamed() || a.TitleSource() != contracts.SessionTitleSourceDefault {
			return
		}
		if !isDefaultPlaceholderTitle(current) && !a.session.TitleIsPreview && current != a.firstPromptTitle {
			return
		}
		if a.store != nil {
			// 原标题、来源和手工锁在同一条 UPDATE 中校验，避免读写间隙覆盖用户改名。
			if err := a.store.UpdateSessionBasicMetadata(ctx, a.sessionID, contracts.SessionBasicMetadataUpdate{
				Title: &newTitle, TitleSource: contracts.SessionTitleSourceHarness, ExpectedTitle: current,
			}); err != nil {
				return
			}
		}
		a.session.Title = newTitle
		a.session.TitleSource = contracts.SessionTitleSourceHarness
		a.session.TitleIsPreview = false
		a.MarkAutoTitleUpdated(newTitle, contracts.SessionTitleSourceHarness)
		syncOwnedProjectDisplayName(ctx, a.store, a.projects, a.noticeBus, a.sessionID, a.ProjectID(), newTitle)
		if a.noticeBus != nil {
			a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				SessionId:  a.sessionID,
				Action:     "updated",
				Title:      newTitle,
				TurnStatus: a.session.TurnStatus,
				LatestSeq:  a.session.LatestSeq,
			})
		}

	case contracts.CanonicalEventApprovalCanceled:
		approvalID := strings.TrimSpace(ev.ApprovalID)
		if approvalID == "" {
			return
		}
		delete(a.harnessApprovalIDs, approvalID)
		delete(a.pendingExternalApprovalIDs, approvalID)
		decKind := corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY
		if ev.AutoAllowed {
			decKind = corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW
		}
		reason := strings.TrimSpace(ev.ApprovalReason)
		if reason == "" {
			reason = "approval_canceled"
		}
		resolvedBy := "acp_agent"
		toolCallID := ev.ToolCallID
		if a.approvals != nil {
			rec, alreadyResolved, err := a.approvals.Resolve(ctx, a.sessionID, approvalID, contracts.ApprovalDecision{
				Kind:   decKind,
				Reason: reason,
			}, resolvedBy)
			if err != nil {
				// 取消事件先于 ApprovalRequested 到达：暂存标记供迟到的 ApprovalRequested 直接丢弃，杜绝永久 pending 僵尸卡。
				if a.earlyCanceledApprovals == nil {
					a.earlyCanceledApprovals = make(map[string]earlyApprovalCancel)
				}
				a.earlyCanceledApprovals[approvalID] = earlyApprovalCancel{
					autoAllowed: ev.AutoAllowed,
					reason:      reason,
					toolCallID:  toolCallID,
				}
				return
			}
			if alreadyResolved {
				return
			}
			if rec != nil && rec.ToolCallID != "" {
				toolCallID = rec.ToolCallID
			}
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ApprovalResolved{
				ApprovalResolved: &corev1.ApprovalResolvedEvent{
					ApprovalId:         approvalID,
					ToolCallId:         toolCallID,
					Decision:           decKind,
					Reason:             reason,
					ResolvedByClientId: resolvedBy,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "approval_resolved", frame, nil, nil)
		// 若本会话为内置 SubSession，同步向父 Watch 推送消卡镜像帧并恢复子会话状态（incidents/0011）。
		if a.parentSessionID != "" && a.onSubSessionApprovalResolved != nil {
			a.onSubSessionApprovalResolved(a.parentSessionID, &corev1.SessionServerFrame{
				SessionId:       a.parentSessionID,
				Seq:             0,
				TimestampUnixMs: nowMs,
				TurnId:          turnID,
				Event: &corev1.SessionServerFrame_ApprovalResolved{
					ApprovalResolved: &corev1.ApprovalResolvedEvent{
						ApprovalId:         approvalID,
						ToolCallId:         toolCallID,
						Decision:           decKind,
						Reason:             reason,
						ResolvedByClientId: resolvedBy,
					},
				},
			})
		}
		if a.noticeBus != nil {
			a.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
				SessionId:          a.sessionID,
				ApprovalId:         approvalID,
				Decision:           decKind,
				ResolvedByClientId: resolvedBy,
			})
		}
		a.resumeDeliveriesAfterGateClear(ctx)
		a.evaluateForegroundPhaseLocked(nowMs, true)
	}
}

func (a *SessionActor) handlePlanUpdatedEvent(ctx context.Context, ev contracts.CanonicalEvent, turnID string, nowMs int64) {
	if ev.Plan == nil {
		return
	}
	planProto := contractPlanToProto(ev.Plan, ev.SubagentID, turnID, nowMs)
	if planProto == nil {
		return
	}

	// 写时虚拟项目路径脱敏：覆盖 Title / Explanation / FilePath / MarkdownContent 及全部条目文本（design/0075）。
	if a.projects != nil && a.session.ProjectID != "" {
		translatePlanSnapshotInPlace(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), planProto, planProto.UpdatedUnixMs)
	}

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: planProto.UpdatedUnixMs,
		TurnId:          planProto.TurnId,
		Event: &corev1.SessionServerFrame_PlanUpdated{
			PlanUpdated: &corev1.PlanUpdatedEvent{
				Plan:    planProto,
				Removed: ev.Plan.Removed,
			},
		},
	}

	var seq uint64
	if a.store != nil {
		storedEv := &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          planProto.TurnId,
			EventType:       string(contracts.CanonicalEventPlanUpdated),
			TimestampUnixMs: planProto.UpdatedUnixMs,
			Frame:           frame,
		}
		if ps, ok := a.store.(contracts.PlanStore); ok && ps != nil {
			var err error
			seq, err = ps.AppendPlanEventTx(ctx, a.sessionID, storedEv, planProto, ev.Plan.Removed)
			if err != nil {
				slog.Warn("persist plan_updated via PlanStore failed",
					"session_id", a.sessionID,
					"plan_id", planProto.GetPlanId(),
					"subagent_id", planProto.GetSubagentId(),
					"error", sanitizeLogError(err),
				)
				return
			}
		} else {
			planProto.Revision = a.session.LatestSeq + 1
			var err error
			seq, err = a.store.AppendEventTx(ctx, a.sessionID, storedEv, nil, nil)
			if err != nil {
				slog.Warn("persist plan_updated via AppendEventTx failed",
					"session_id", a.sessionID,
					"plan_id", planProto.GetPlanId(),
					"error", sanitizeLogError(err),
				)
				return
			}
		}
	} else {
		seq = a.session.LatestSeq + 1
	}

	planProto.Revision = seq
	frame.Seq = seq
	a.session.LatestSeq = seq
	if planProto.UpdatedUnixMs > 0 {
		a.session.UpdatedUnixMs = planProto.UpdatedUnixMs
	}

	slot := planSlotKey(planProto.GetSubagentId(), planProto.GetPlanId())
	if ev.Plan.Removed {
		delete(a.activePlans, slot)
	} else {
		a.activePlans[slot] = proto.Clone(planProto).(*corev1.SessionPlanSnapshot)
	}
	a.syncActivePlansMirror()
	a.recordAndFanout(frame)
	if planProto.GetSubagentId() == "" && !ev.Plan.Removed {
		a.noteMainForegroundActivity(mainActivityOther, planProto.GetUpdatedUnixMs())
	}
}

func contractPlanToProto(src *contracts.PlanSnapshot, fallbackSubagentID, fallbackTurnID string, fallbackNowMs int64) *corev1.SessionPlanSnapshot {
	if src == nil {
		return nil
	}
	subID := strings.TrimSpace(src.SubagentID)
	if subID == "" {
		subID = strings.TrimSpace(fallbackSubagentID)
	}
	planID := normalizeActorPlanID(src.PlanID)
	kind := protoPlanKindFromContract(src.Kind, src.MarkdownContent, len(src.Entries))
	turnID := strings.TrimSpace(src.TurnID)
	if turnID == "" {
		turnID = strings.TrimSpace(fallbackTurnID)
	}
	ts := src.UpdatedUnixMs
	if ts <= 0 {
		ts = fallbackNowMs
	}
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}

	var entries []*corev1.SessionPlanEntry
	if len(src.Entries) > 0 {
		entries = make([]*corev1.SessionPlanEntry, 0, len(src.Entries))
		for _, e := range src.Entries {
			entries = append(entries, &corev1.SessionPlanEntry{
				Id:          e.ID,
				Content:     e.Content,
				ActiveLabel: e.ActiveLabel,
				Description: e.Description,
				Status:      protoPlanEntryStatusFromContract(e.Status),
				Priority:    e.Priority,
				BlockedBy:   append([]string(nil), e.BlockedBy...),
				Owner:       e.Owner,
			})
		}
	}

	return &corev1.SessionPlanSnapshot{
		PlanId:          planID,
		SubagentId:      subID,
		Kind:            kind,
		Title:           src.Title,
		Explanation:     src.Explanation,
		Entries:         entries,
		MarkdownContent: src.MarkdownContent,
		FilePath:        src.FilePath,
		TurnId:          turnID,
		Revision:        src.Revision,
		UpdatedUnixMs:   ts,
	}
}

func protoPlanKindFromContract(raw, markdownContent string, entryCount int) corev1.PlanKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "markdown", "plan_kind_markdown":
		return corev1.PlanKind_PLAN_KIND_MARKDOWN
	case "checklist", "plan_kind_checklist":
		return corev1.PlanKind_PLAN_KIND_CHECKLIST
	default:
		if strings.TrimSpace(markdownContent) != "" && entryCount == 0 {
			return corev1.PlanKind_PLAN_KIND_MARKDOWN
		}
		return corev1.PlanKind_PLAN_KIND_CHECKLIST
	}
}

func protoPlanEntryStatusFromContract(raw string) corev1.PlanEntryStatus {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "pending", "plan_entry_status_pending":
		return corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING
	case "in_progress", "inprogress", "running", "plan_entry_status_in_progress":
		return corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_IN_PROGRESS
	case "completed", "done", "plan_entry_status_completed":
		return corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_COMPLETED
	case "skipped", "plan_entry_status_skipped":
		return corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_SKIPPED
	case "failed", "error", "plan_entry_status_failed":
		return corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_FAILED
	default:
		return corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING
	}
}

func (a *SessionActor) handleExternalApproval(ctx context.Context, rec *contracts.ApprovalRecord) error {
	if rec == nil {
		return nil
	}
	if _, earlyCanceled := a.earlyCanceledApprovals[rec.ApprovalID]; earlyCanceled {
		delete(a.earlyCanceledApprovals, rec.ApprovalID)
		delete(a.harnessApprovalIDs, rec.ApprovalID)
		return nil
	}
	if rec.SessionID == "" {
		rec.SessionID = a.sessionID
	}
	hostID := a.attentionHostSessionID()
	if rec.OriginSessionID == "" && hostID != "" {
		rec.OriginSessionID = a.sessionID
	}
	if hostID != "" {
		if rec.OriginHarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			rec.OriginHarnessKind = a.session.HarnessKind
		}
		if strings.TrimSpace(rec.OriginModelID) == "" {
			rec.OriginModelID = a.session.ModelID
		}
		if strings.TrimSpace(rec.OriginTitle) == "" {
			rec.OriginTitle = a.session.Title
		}
		if strings.TrimSpace(rec.DecisionContext) == "" {
			rec.DecisionContext = a.extractApprovalDecisionContext(ctx, rec.CreatedUnixMs)
		}
	}
	if rec.TurnID == "" {
		rec.TurnID = a.session.ActiveTurnID
	}
	if rec.CreatedUnixMs == 0 {
		rec.CreatedUnixMs = time.Now().UnixMilli()
	}
	// 统一将 MCP / 插件 / request_project_mount / spawn_subsession 等外部审批的空或占位 ToolCallID
	// 回溯为上游 Harness 当前活跃的真实 ToolCallID，便于前端时间线将「已授权」直接合入操作行。
	a.reconcileExternalApprovalToolCallID(rec)
	if a.approvals != nil {
		if err := a.approvals.Register(ctx, rec); err != nil {
			return err
		}
	}
	pendingProto := rec.ToPendingProto()
	nativetool.HydratePendingApprovalMeta(pendingProto)
	if pendingProto != nil && pendingProto.ToolMeta != nil && pendingProto.ToolMeta.NativeExecutionId == "" && rec.NativeExecutionID != "" {
		pendingProto.ToolMeta.NativeExecutionId = rec.NativeExecutionID
	}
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
	if a.pendingExternalApprovalIDs == nil {
		a.pendingExternalApprovalIDs = make(map[string]struct{})
	}
	if rec.ApprovalID != "" {
		a.pendingExternalApprovalIDs[rec.ApprovalID] = struct{}{}
	}
	a.evaluateForegroundPhaseLocked(rec.CreatedUnixMs, true)
	if hostID != "" && a.onSubSessionApprovalRequested != nil {
		parentApproval := proto.Clone(pendingProto).(*corev1.PendingApproval)
		if parentApproval.OriginSessionId == "" {
			parentApproval.OriginSessionId = a.sessionID
		}
		if a.projects != nil && a.session.ProjectID != "" {
			projDir := a.currentProjectionDir()
			parentApproval.InputJson = translateJSONVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, parentApproval.InputJson, parentApproval.CreatedUnixMs)
			parentApproval.Reason = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, parentApproval.Reason, parentApproval.CreatedUnixMs)
			if parentApproval.DecisionContext != "" {
				parentApproval.DecisionContext = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, projDir, parentApproval.DecisionContext, parentApproval.CreatedUnixMs)
			}
		}
		a.onSubSessionApprovalRequested(hostID, &corev1.SessionServerFrame{
			SessionId:       hostID,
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
		if originID == "" && hostID != "" {
			originID = a.sessionID
		}
		a.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
			SessionId:          a.sessionID,
			ApprovalId:         rec.ApprovalID,
			ToolCallId:         rec.ToolCallID,
			ToolName:           rec.ToolName,
			Summary:            rec.Reason,
			OriginSessionId:    originID,
			ParentSessionId:    hostID,
			ExpandsParentScope: rec.ExpandsParentScope,
			SubagentId:         rec.SubagentID,
			SubagentTitle:      rec.SubagentTitle,
			InteractionKind:    rec.InteractionKind,
			OriginHarnessKind:  rec.OriginHarnessKind,
			OriginModelId:      rec.OriginModelID,
			OriginTitle:        rec.OriginTitle,
			DecisionContext:    rec.DecisionContext,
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
				Params:  sanitizeTurnEndArchiveNoticeParams(req.code, req.params, a.currentProjectionDir()),
			},
		},
	}
	_, err := a.persistAndFanout(req.ctx, "system_notice", frame, nil, nil)
	return err
}

func (a *SessionActor) hasPendingApprovalsForTurnEndArchiveInLoop(ctx context.Context) bool {
	if len(a.harnessApprovalIDs) > 0 || a.hasPendingApprovalsInLoop() {
		return true
	}
	if a.approvals == nil && a.store != nil {
		checkCtx := ctx
		if checkCtx == nil || checkCtx.Err() != nil {
			var cancel context.CancelFunc
			checkCtx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
		}
		pending, err := a.store.ListPendingApprovals(checkCtx, a.sessionID)
		if err != nil {
			return true
		}
		return len(pending) > 0
	}
	return false
}

func (a *SessionActor) hasPendingTurnEndQueueInLoop(ctx context.Context) bool {
	if len(a.delivery.pending) > 0 ||
		len(a.delivery.steering) > 0 ||
		len(a.delivery.steerQueued) > 0 ||
		len(a.delivery.steerDeferred) > 0 ||
		len(a.delivery.boundary.items) > 0 ||
		a.delivery.boundary.stopping != "" ||
		len(a.delivery.engineSteer) > 0 ||
		len(a.delivery.engineFollow) > 0 ||
		len(a.queuedTurns) > 0 ||
		a.queuedTurnCount.Load() > 0 {
		return true
	}
	ds := a.delivery.store
	if ds == nil && a.store != nil {
		ds, _ = a.store.(contracts.DeliveryStore)
	}
	if ds != nil {
		checkCtx := ctx
		if checkCtx == nil || checkCtx.Err() != nil {
			var cancel context.CancelFunc
			checkCtx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
		}
		rows, err := ds.ListDeliveries(checkCtx, a.sessionID)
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

func (a *SessionActor) hasActiveChildSessionsInLoop(ctx context.Context) bool {
	if a.store == nil {
		return false
	}
	checkCtx := ctx
	if checkCtx == nil || checkCtx.Err() != nil {
		var cancel context.CancelFunc
		checkCtx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
	}
	cnt, err := a.store.CountActiveChildSessions(checkCtx, a.sessionID)
	if err != nil {
		// 查询异常采取 Fail-Closed，避免在子会话状态未知时自动归档。
		return true
	}
	return cnt > 0
}

// launchTurnEndArchiveAsync 在 Actor 事件循环外的独立协程中执行已获人工审批且通过 E1–E5 守卫的自动归档，
// 严禁在 Actor 回调中同步阻塞 ArchiveSession；执行期触发异常（E6）时绝不降级强删，保持会话活跃并推送告警通知。
func (a *SessionActor) launchTurnEndArchiveAsync(scheduled *pendingTurnEndArchive, noticeLocale string) {
	if scheduled == nil || scheduled.executeFn == nil {
		return
	}
	execFn := scheduled.executeFn
	action := scheduled.worktreeAction
	sid := a.sessionID
	go func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if noticeLocale != "" {
			bgCtx = i18n.WithLocale(bgCtx, noticeLocale)
		}
		if err := execFn(bgCtx, action); err != nil {
			params := extractTurnEndArchiveFailureParams(err)
			msg := i18n.T(noticeLocale, "notices.turn_end_archive_aborted_worktree", nil)
			noticeCtx, nCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer nCancel()
			if deliverErr := a.DeliverSystemNoticeWithParams(
				noticeCtx,
				"warning",
				"turn_end_archive_aborted_worktree",
				msg,
				params,
			); deliverErr != nil {
				slog.Warn("failed to deliver E6 turn-end archive abort notice",
					"session_id", sid,
					"error", sanitizeLogError(deliverErr),
					"archive_error", sanitizeLogError(err),
				)
			}
		}
	}()
}

func classifyTurnSettledError(
	status corev1.TurnStatus,
	explicitReason contracts.ErrorReason,
	explicitMeta map[string]string,
	errMsg string,
) (string, map[string]string) {
	safeMeta := redact.SanitizeErrorMetadata(explicitMeta)
	if r := strings.TrimSpace(string(explicitReason)); r != "" {
		return r, safeMeta
	}
	if status == corev1.TurnStatus_TURN_STATUS_COMPLETED {
		return "", nil
	}
	if isPendingQuestionRejectionErrorMessage(errMsg) {
		return string(contracts.ReasonSessionPendingQuestionTextOnly), safeMeta
	}
	lower := strings.ToLower(strings.TrimSpace(errMsg))
	switch {
	case strings.Contains(lower, "authentication required") || strings.Contains(lower, "auth required") || strings.Contains(lower, "login required") || strings.Contains(lower, "unauthorized"):
		return string(contracts.ReasonSessionAuthRequired), safeMeta
	case status == corev1.TurnStatus_TURN_STATUS_ABORTED || strings.Contains(lower, "canceled") || strings.Contains(lower, "cancelled") || strings.Contains(lower, "interrupted"):
		return string(contracts.ReasonCanceled), safeMeta
	case strings.Contains(lower, "deadline exceeded") || strings.Contains(lower, "timed out") || strings.Contains(lower, "timeout"):
		return string(contracts.ReasonDeadlineExceeded), safeMeta
	case status == corev1.TurnStatus_TURN_STATUS_FAILED && lower != "":
		return string(contracts.ReasonInternal), safeMeta
	default:
		return "", safeMeta
	}
}

func classifyCompactionError(
	compactionStatus string,
	explicitReason contracts.ErrorReason,
	explicitMeta map[string]string,
	errMsg string,
) (string, map[string]string) {
	safeMeta := redact.SanitizeErrorMetadata(explicitMeta)
	if r := strings.TrimSpace(string(explicitReason)); r != "" {
		return r, safeMeta
	}
	st := strings.ToLower(strings.TrimSpace(compactionStatus))
	lower := strings.ToLower(strings.TrimSpace(errMsg))
	if st != "failed" && st != "cancelled" && st != "canceled" && lower == "" {
		return "", nil
	}
	switch {
	case st == "cancelled" || st == "canceled" || strings.Contains(lower, "canceled") || strings.Contains(lower, "cancelled"):
		return string(contracts.ReasonCanceled), safeMeta
	case strings.Contains(lower, "deadline exceeded") || strings.Contains(lower, "timed out") || strings.Contains(lower, "timeout"):
		return string(contracts.ReasonDeadlineExceeded), safeMeta
	case strings.Contains(lower, "authentication required") || strings.Contains(lower, "unauthorized"):
		return string(contracts.ReasonSessionAuthRequired), safeMeta
	default:
		return string(contracts.ReasonInternal), safeMeta
	}
}

func extractSubSessionOutcomeSummary(msg *contracts.StoredMessage, errMsg string) string {
	// 只读取足以判断截断的前缀，避免为整段长回复分配拼接字符串及 []rune。
	const maxRunes = 240
	var prefix [maxRunes]rune
	n := 0
	appendPart := func(text string) bool {
		text = strings.TrimSpace(text)
		if text == "" {
			return true
		}
		if n > 0 {
			if n == maxRunes {
				return false
			}
			prefix[n] = '\n'
			n++
		}
		for _, r := range text {
			if n == maxRunes {
				return false
			}
			prefix[n] = r
			n++
		}
		return true
	}
	if msg != nil {
		for _, blk := range msg.Blocks {
			if !appendPart(blk.GetText().GetText()) {
				return string(prefix[:maxRunes-3]) + "..."
			}
		}
	}
	if n == 0 && !appendPart(errMsg) {
		return string(prefix[:maxRunes-3]) + "..."
	}
	return string(prefix[:n])
}

func (a *SessionActor) handleExternalApprovalResolved(req externalApprovalResolvedReq) error {
	delete(a.boundApprovalToolCallIDs, req.approvalID)
	delete(a.harnessApprovalIDs, req.approvalID)
	delete(a.pendingExternalApprovalIDs, req.approvalID)
	nowMs := time.Now().UnixMilli()
	toolCallID := ""
	toolName := ""
	turnID := a.session.ActiveTurnID
	if req.rec != nil {
		toolCallID = req.rec.ToolCallID
		toolName = req.rec.ToolName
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
				ToolName:           toolName,
			},
		},
	}
	if _, err := a.persistAndFanout(req.ctx, "approval_resolved", frame, nil, nil); err != nil {
		return err
	}
	a.evaluateForegroundPhaseLocked(nowMs, true)
	hostID := a.attentionHostSessionID()
	if hostID != "" && !req.skipParentForward && a.onSubSessionApprovalResolved != nil {
		a.onSubSessionApprovalResolved(hostID, &corev1.SessionServerFrame{
			SessionId:       hostID,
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
					ToolName:           toolName,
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

// backfillFinishedToolInput 在快速完成的工具先收到 tool_result（甚至已随 TurnSettled finalize 落盘）后
// 才收到完整 tool_use 入参或真实 ask_question 名称时，原位补全 InputJson 或将占位工具名升级为 ask_question
// （并同步更新匹配 ToolResult），确保落库与实时流不丢失提问卡片（BUG 0130 / BUG 0204 #5a）。
func (a *SessionActor) backfillFinishedToolInput(
	toolCallID, toolName string,
	inputJSON *string,
) (changed bool, upgradedToAskQuestion bool, updatedFinalizedMsg *contracts.StoredMessage, matchedResult *corev1.ToolResultContentBlock) {
	if toolCallID == "" || inputJSON == nil {
		return false, false, nil, nil
	}
	backfillBlocks := func(blocks []*corev1.ContentBlock) (bool, bool, *corev1.ToolResultContentBlock) {
		for i := len(blocks) - 1; i >= 0; i-- {
			tu := blocks[i].GetToolUse()
			if tu == nil || tu.ToolCallId != toolCallID {
				continue
			}
			var trMatch *corev1.ToolResultContentBlock
			for j := len(blocks) - 1; j >= 0; j-- {
				if tr := blocks[j].GetToolResult(); tr != nil && tr.ToolCallId == toolCallID {
					trMatch = tr
					break
				}
			}
			askUpgrade := isAskQuestionToolName(toolName) && !isAskQuestionToolName(tu.ToolName)
			richerInput := harness.IsRicherToolInput(tu.InputJson, *inputJSON)
			if !richerInput && !askUpgrade {
				return false, false, trMatch
			}
			localChanged := false
			if askUpgrade {
				tu.ToolName = toolName
				if trMatch != nil {
					trMatch.ToolName = toolName
				}
			} else if toolName != "" && tu.ToolName == "" {
				tu.ToolName = toolName
			}
			if richerInput {
				merged := harness.PreserveToolPath(tu.InputJson, *inputJSON)
				if merged != tu.InputJson {
					tu.InputJson = merged
					*inputJSON = merged
					localChanged = true
				}
			} else {
				*inputJSON = tu.InputJson
			}
			if askUpgrade {
				localChanged = true
			}
			return localChanged, askUpgrade, trMatch
		}
		return false, false, nil
	}
	if len(a.acc.blocks) > 0 {
		if chg, upg, tr := backfillBlocks(a.acc.blocks); chg || upg {
			return chg, upg, nil, tr
		}
	}
	if a.acc.lastFinalizedMsg != nil && len(a.acc.lastFinalizedMsg.Blocks) > 0 {
		if chg, upg, tr := backfillBlocks(a.acc.lastFinalizedMsg.Blocks); chg || upg {
			return chg, upg, a.acc.lastFinalizedMsg, tr
		}
	}
	return false, false, nil, nil
}

// calibrateContextWindow 按四引擎统一键空间与 design/0069 五级优先级校准运行时上报的上下文窗口上限。
//
// 对 Claude Code 与 Codex 非官方原生第三方模型过滤外部 CLI 默认兜底的假 200000 上限，
// 交由用户显式配置、标准目录绑定（含离线快照）、原生配置及高置信度自动匹配逐级判定；
// 仍无法识别时诚实置零并通知未命中观察回调。
func (a *SessionActor) calibrateContextWindow(
	ctx context.Context,
	cw *contracts.ContextWindowSnapshot,
) *contracts.ContextWindowSnapshot {
	if cw == nil {
		return nil
	}
	calibrated := cw.Clone()

	scopeProv, modelID := a.resolveContextWindowScopeAndModel()
	if modelID == "" {
		return calibrated
	}

	var modelsCfg *contracts.ModelsConfig
	if a.config != nil {
		if cfg, err := a.config.Models(ctx); err == nil {
			modelsCfg = cfg
		}
	}

	accountID := strings.TrimSpace(a.session.AccountID)
	var nativeCtx uint64
	var nativeSrc string
	if a.lookupNativeModelContext != nil {
		nativeCtx, nativeSrc = a.lookupNativeModelContext(scopeProv, accountID, modelID)
	}

	runtimeCtx := cw.MaxTokens
	switch a.session.HarnessKind {
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		if !isNativeClaudeModel(modelID, a.session.ConfigOptions) {
			runtimeCtx = 0
		}
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		hasNativeCodex := nativeSrc == modelcatalog.MatchSourceNativeCodex && nativeCtx > 0
		if !isNativeCodexModel(modelID) && !hasNativeCodex {
			runtimeCtx = 0
		}
	}

	res := modelcatalog.ResolveEffectiveSpec(modelsCfg, a.modelCatalog, modelcatalog.EffectiveSpecInput{
		ScopeProviderID:      scopeProv,
		AccountID:            accountID,
		ModelID:              modelID,
		NativeContextWindow:  nativeCtx,
		NativeSource:         nativeSrc,
		RuntimeContextWindow: runtimeCtx,
		RuntimeSource:        modelcatalog.MatchSourceRuntime,
	})
	if res.Matched && res.ContextWindow > 0 {
		calibrated.MaxTokens = res.ContextWindow
	} else {
		calibrated.MaxTokens = 0
		if a.onUnmatchedModel != nil {
			a.onUnmatchedModel(scopeProv, accountID, modelID)
		}
	}
	return calibrated
}

func (a *SessionActor) resolveContextWindowScopeAndModel() (scopeProv, modelID string) {
	modelID = strings.TrimSpace(a.session.ModelID)
	if modelID == "" {
		modelID = strings.TrimSpace(extractModelIDFromConfigOptions(a.session.ConfigOptions))
	}

	switch a.session.HarnessKind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		scopeProv = strings.TrimSpace(a.session.ModelProvider)
		if scopeProv == "" && strings.Contains(modelID, "::") {
			if p, m, ok := strings.Cut(modelID, "::"); ok && strings.TrimSpace(p) != "" && strings.TrimSpace(m) != "" {
				scopeProv = strings.TrimSpace(p)
				modelID = strings.TrimSpace(m)
			}
		}
	default:
		scopeProv = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
		if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_PI {
			if subProv := strings.TrimSpace(a.session.ModelProvider); subProv != "" && modelID != "" && !strings.Contains(modelID, "/") {
				modelID = subProv + "/" + modelID
			}
		}
	}
	return scopeProv, modelID
}

// isNativeClaudeModel 判断 modelID 是否属于 Claude Code 官方原生 Claude 家族或会话内置原生标识。
func isNativeClaudeModel(modelID string, opts []*corev1.SessionConfigOption) bool {
	low := strings.ToLower(strings.TrimSpace(modelID))
	if low == "" {
		return false
	}
	if strings.HasPrefix(low, "claude-") || strings.HasPrefix(low, "anthropic/") {
		return true
	}
	switch low {
	case "claude", "default", "sonnet", "opus", "haiku", "opusplan":
		return true
	}
	if strings.HasPrefix(low, "sonnet[") || strings.HasPrefix(low, "opus[") || strings.HasPrefix(low, "haiku[") {
		return true
	}
	for _, opt := range opts {
		if opt == nil || opt.GetKind() != "select" {
			continue
		}
		if !strings.EqualFold(opt.GetCategory(), "model") && !strings.EqualFold(opt.GetId(), "model") {
			continue
		}
		for _, ch := range opt.GetChoices() {
			if ch == nil {
				continue
			}
			if !strings.EqualFold(strings.TrimSpace(ch.GetValue()), low) {
				continue
			}
			if grp := strings.TrimSpace(ch.GetGroup()); grp == "Anthropic 内置" || grp == "Anthropic Built-in" {
				return true
			}
		}
	}
	return false
}

// isNativeCodexModel 判断 modelID 是否属于 Codex / OpenAI 官方原生模型家族。
func isNativeCodexModel(modelID string) bool {
	low := strings.ToLower(strings.TrimSpace(modelID))
	if low == "" {
		return false
	}
	if strings.HasPrefix(low, "openai/") ||
		strings.HasPrefix(low, "gpt-") ||
		strings.HasPrefix(low, "codex-") ||
		strings.HasPrefix(low, "chatgpt-") ||
		low == "codex" {
		return true
	}
	for _, series := range []string{"o1", "o3", "o4"} {
		if low == series || strings.HasPrefix(low, series+"-") || strings.HasPrefix(low, series+".") {
			return true
		}
	}
	return false
}

// isPassiveMetadataEvent 判定给定事件是否为底层引擎在空闲期后台被动推送的元数据事件（BUG 0202）。
// 在无活跃回合时，此类事件不得调用 touchActivity() 延长会话活跃时间，防止钉死 draining 超龄 ACP 进程。
func isPassiveMetadataEvent(kind contracts.CanonicalEventKind) bool {
	switch kind {
	case contracts.CanonicalEventUsageUpdated,
		contracts.CanonicalEventAvailableCommandsUpdated,
		contracts.CanonicalEventConfigOptionsUpdated,
		contracts.CanonicalEventSessionInfoUpdated,
		contracts.CanonicalEventPromptSuggestionUpdated:
		return true
	default:
		return false
	}
}
