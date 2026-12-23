package external

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 Pi JSONL 事件流分发与消息归集
// ==============================

func (s *piSession) handleStdoutLine(raw []byte) {
	// 依据 Pi JSONL 帧规范剥离行尾 LF 及可选 CR。
	line := bytes.TrimSuffix(raw, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return
	}
	// 安全忽略非 JSON 诊断前缀行（例如扩展启动期打印的普通日志）。
	if trimmed[0] != '{' {
		return
	}

	var env piEventEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return
	}

	switch env.Type {
	case "response":
		s.handleResponse(env)
	case "session":
		if env.ID != "" {
			s.setExternalSessionID(env.ID)
		}
	case "message_start":
		s.stateMu.Lock()
		if s.toolArgTracker != nil {
			s.toolArgTracker.ClearActiveStreams()
		}
		s.stateMu.Unlock()
	case "message_update":
		s.handleMessageUpdate(env)
	case "message_end":
		s.handleMessageEnd(env)
	case "tool_execution_start":
		s.handleToolExecutionStart(env)
	case "tool_execution_update":
		s.handleToolExecutionUpdate(env)
	case "tool_execution_end":
		s.handleToolExecutionEnd(env)
	case "bash_execution_update":
		// 注意：bash_execution_update 对应用户交互式 !cmd 流且使用独立 env.ID 键空间，
		// 严禁混入以 ToolCallID 归并智能体 bash/powershell 工具的 PiAdapter（design/0081 & research/0045）。
		if env.Delta != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:        contracts.CanonicalEventToolCallDelta,
				TurnID:      s.currentTurnID(),
				ToolCallID:  env.ID,
				ToolName:    "bash",
				OutputDelta: env.Delta,
			})
		}
	case "extension_ui_request":
		s.handleExtensionUIRequest(env)
	case "extension_error":
		msg := env.Error
		if env.ExtensionPath != "" {
			msg = fmt.Sprintf("%s (%s): %s", env.ExtensionPath, env.Event, env.Error)
		}
		if strings.Contains(env.ExtensionPath, "verdor-bridge") || strings.Contains(env.ExtensionPath, "verdor_bridge") {
			s.stateMu.Lock()
			if s.bridgeError == "" {
				s.bridgeError = msg
			}
			s.stateMu.Unlock()
			s.signalBridgeReady()
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "error",
			NoticeCode:    "pi_extension_error",
			NoticeMessage: msg,
		})
	case "thinking_level_changed":
		if lvl := normalizePiThinkingLevel(env.Level); lvl != "" {
			s.stateMu.Lock()
			s.thinkingLevel = lvl
			s.stateMu.Unlock()
			s.emitConfigOptions()
		}
	case "queue_update":
		steer := append([]string(nil), env.Steering...)
		follow := append([]string(nil), env.FollowUp...)
		s.stateMu.Lock()
		s.queuedSteering = steer
		s.queuedFollowUp = follow
		turnID := s.activeTurnID
		s.stateMu.Unlock()
		s.emit(contracts.CanonicalEvent{
			Kind:           contracts.CanonicalEventQueueUpdated,
			TurnID:         turnID,
			QueuedSteering: steer,
			QueuedFollowUp: follow,
		})
	case "session_info_changed":
		if title := strings.TrimSpace(env.Name); title != "" {
			s.emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: title})
		}
	case "summarization_retry_scheduled":
		msg := "正在重摘要历史分支"
		if env.MaxAttempts > 0 {
			msg = fmt.Sprintf("正在重摘要历史分支（第 %d/%d 次，%s）", env.Attempt, env.MaxAttempts, strings.TrimSpace(env.Source))
		} else if env.Source != "" {
			msg = fmt.Sprintf("正在重摘要历史分支（%s）", strings.TrimSpace(env.Source))
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "info",
			NoticeCode:    "pi_summarization_retry",
			NoticeMessage: msg,
		})
	case "compaction_start":
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "info",
			NoticeCode:    "pi_compaction_start",
			NoticeMessage: fmt.Sprintf("compaction started (%s)", env.Reason),
		})
	case "compaction_end":
		if env.ErrorMessage != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventSystemNotice,
				TurnID:        s.currentTurnID(),
				NoticeLevel:   "warning",
				NoticeCode:    "pi_compaction_failed",
				NoticeMessage: env.ErrorMessage,
			})
		} else if env.Aborted {
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventSystemNotice,
				TurnID:        s.currentTurnID(),
				NoticeLevel:   "info",
				NoticeCode:    "pi_compaction_aborted",
				NoticeMessage: "上下文压缩已取消",
			})
		} else {
			afterTokens := extractPiCompactionAfterTokens(env.Result)
			maxTokens := s.currentContextWindowMax()
			cw := &contracts.ContextWindowSnapshot{
				UsedTokens: afterTokens,
				MaxTokens:  maxTokens,
				Compacted:  true,
			}
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventUsageUpdated,
				TurnID:        s.currentTurnID(),
				ContextWindow: cw,
			})
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventSystemNotice,
				TurnID:        s.currentTurnID(),
				NoticeLevel:   "info",
				NoticeCode:    "pi_compaction_end",
				NoticeMessage: "上下文压缩已完成",
			})
		}
	case "auto_retry_start":
		noticeMsg := strings.TrimSpace(env.ErrorMessage)
		if env.Attempt > 0 {
			if env.MaxAttempts > 0 {
				if noticeMsg != "" {
					noticeMsg = fmt.Sprintf("正在自动重试（第 %d/%d 次）：%s", env.Attempt, env.MaxAttempts, noticeMsg)
				} else {
					noticeMsg = fmt.Sprintf("正在自动重试（第 %d/%d 次）", env.Attempt, env.MaxAttempts)
				}
			} else if noticeMsg != "" {
				noticeMsg = fmt.Sprintf("正在自动重试（第 %d 次）：%s", env.Attempt, noticeMsg)
			} else {
				noticeMsg = fmt.Sprintf("正在自动重试（第 %d 次）", env.Attempt)
			}
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "warning",
			NoticeCode:    "pi_auto_retry",
			NoticeMessage: noticeMsg,
		})
	case "auto_retry_end":
		// BUG 0142: 自动重试成功时必须清除先前已恢复的瞬态错误，避免最终 agent_settled 误判为 FAILED；
		// 重试耗尽失败时优先记录 finalError，且仅记录状态不提前结算（统一由 agent_settled 结算）。
		if env.Success {
			s.stateMu.Lock()
			s.lastError = ""
			s.stateMu.Unlock()
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventSystemNotice,
				TurnID:        s.currentTurnID(),
				NoticeLevel:   "info",
				NoticeCode:    "pi_auto_retry_succeeded",
				NoticeMessage: "自动重试已恢复",
			})
		} else {
			finalErr := strings.TrimSpace(env.FinalError)
			if finalErr == "" {
				finalErr = strings.TrimSpace(env.ErrorMessage)
			}
			s.stateMu.Lock()
			if finalErr != "" {
				s.lastError = finalErr
			} else if s.lastError == "" {
				s.lastError = "auto retry failed"
			}
			s.stateMu.Unlock()
		}
	case "turn_end", "agent_end":
		// Pi 1.9.0 在重试、压缩或队列续跑前也可能发 agent_end，只有 agent_settled 才能结算。
		s.flushPendingMessageUsage()
	case "agent_settled":
		s.handleAgentSettled(env)
	}
}

func (s *piSession) handleResponse(env piEventEnvelope) {
	resp := piRPCResponse{
		ID:      env.ID,
		Type:    env.Type,
		Command: env.Command,
		Success: env.Success,
		Error:   env.Error,
		Data:    env.Data,
	}

	if resp.Success && (resp.Command == "get_state" || resp.Command == "get_session_stats" || resp.Command == "set_model") {
		s.applyStateResponse(resp.Data)
	}

	if resp.ID != "" {
		s.cmdMu.Lock()
		ch, ok := s.pendingCmds[resp.ID]
		if ok {
			delete(s.pendingCmds, resp.ID)
		}
		s.cmdMu.Unlock()
		if ok {
			ch <- resp
			close(ch)
			return
		}
	}

	if !resp.Success {
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "error",
			NoticeCode:    "pi_rpc_error",
			NoticeMessage: fmt.Sprintf("pi command %q failed: %s", resp.Command, resp.Error),
		})
	}
}

func (s *piSession) applyStateResponse(data json.RawMessage) {
	if len(data) == 0 {
		return
	}
	var st piStateResponseData
	_ = json.Unmarshal(data, &st)
	var stats piSessionStatsData
	_ = json.Unmarshal(data, &stats)
	var directModel piModelEntry
	if st.Model == nil && st.SessionID == "" && st.SessionFile == "" {
		_ = json.Unmarshal(data, &directModel)
	}

	extID := strings.TrimSpace(st.SessionID)
	if extID == "" {
		extID = strings.TrimSpace(st.SessionFile)
	}

	s.stateMu.Lock()
	if !s.forkInspecting {
		if extID != "" {
			s.externalSessionID = extID
		}
		if sf := strings.TrimSpace(st.SessionFile); sf != "" {
			s.sessionFile = sf
		}
	}
	if st.Model != nil {
		if p := strings.TrimSpace(st.Model.Provider); p != "" {
			s.modelProvider = p
		}
		if id := strings.TrimSpace(st.Model.ID); id != "" {
			s.modelID = id
		}
		if st.Model.ContextWindow > 0 {
			s.contextWindowMax = st.Model.ContextWindow
		}
	} else if strings.TrimSpace(directModel.ID) != "" {
		if p := strings.TrimSpace(directModel.Provider); p != "" {
			s.modelProvider = p
		}
		s.modelID = strings.TrimSpace(directModel.ID)
		if directModel.ContextWindow > 0 {
			s.contextWindowMax = directModel.ContextWindow
		}
	}
	if lvl := normalizePiThinkingLevel(st.ThinkingLevel); lvl != "" {
		s.thinkingLevel = lvl
	}
	if mode := normalizePiQueueMode(st.SteeringMode); mode != "" {
		s.steeringMode = mode
	}
	if mode := normalizePiQueueMode(st.FollowUpMode); mode != "" {
		s.followUpMode = mode
	}
	if st.AutoCompactionEnabled != nil {
		s.autoCompactionEnabled = *st.AutoCompactionEnabled
	}
	if stats.ContextUsage != nil && stats.ContextUsage.ContextWindow > 0 {
		s.contextWindowMax = stats.ContextUsage.ContextWindow
	}
	s.stateMu.Unlock()
}

func (s *piSession) setExternalSessionID(id string) {
	s.stateMu.Lock()
	s.externalSessionID = id
	s.stateMu.Unlock()
}

func (s *piSession) handleMessageUpdate(env piEventEnvelope) {
	if !env.Usage.isZero() {
		u := env.Usage.toContracts()
		s.stateMu.Lock()
		s.pendingMsgUsage = &u
		s.stateMu.Unlock()
	}

	ev := env.AssistantMessageEvent
	if ev == nil {
		return
	}
	turnID := s.currentTurnID()

	switch ev.Type {
	case "text_delta":
		if ev.Delta != "" {
			s.stateMu.Lock()
			if s.streamTextByIdx == nil {
				s.streamTextByIdx = make(map[int]string)
			}
			s.streamTextByIdx[ev.ContentIndex] += ev.Delta
			s.stateMu.Unlock()
			s.emit(contracts.CanonicalEvent{
				Kind:      contracts.CanonicalEventTextDelta,
				TurnID:    turnID,
				ItemID:    "text-" + strconv.Itoa(ev.ContentIndex),
				TextDelta: ev.Delta,
			})
		}
	case "text_end":
		if ev.Content != "" {
			var suffix string
			s.stateMu.Lock()
			if s.streamTextByIdx == nil {
				s.streamTextByIdx = make(map[int]string)
			}
			prev := s.streamTextByIdx[ev.ContentIndex]
			if prev == "" {
				suffix = ev.Content
			} else if strings.HasPrefix(ev.Content, prev) && len(ev.Content) > len(prev) {
				suffix = ev.Content[len(prev):]
			}
			if suffix != "" {
				s.streamTextByIdx[ev.ContentIndex] = ev.Content
			}
			s.stateMu.Unlock()
			if suffix != "" {
				s.emit(contracts.CanonicalEvent{
					Kind:      contracts.CanonicalEventTextDelta,
					TurnID:    turnID,
					ItemID:    "text-" + strconv.Itoa(ev.ContentIndex),
					TextDelta: suffix,
				})
			}
		}
	case "thinking_delta":
		if ev.Delta != "" {
			s.stateMu.Lock()
			if s.streamThinkingByIdx == nil {
				s.streamThinkingByIdx = make(map[int]string)
			}
			s.streamThinkingByIdx[ev.ContentIndex] += ev.Delta
			s.stateMu.Unlock()
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventThinkingDelta,
				TurnID:        turnID,
				ItemID:        "thinking-" + strconv.Itoa(ev.ContentIndex),
				ThinkingDelta: ev.Delta,
			})
		}
	case "thinking_end":
		if ev.Content != "" {
			var suffix string
			s.stateMu.Lock()
			if s.streamThinkingByIdx == nil {
				s.streamThinkingByIdx = make(map[int]string)
			}
			prev := s.streamThinkingByIdx[ev.ContentIndex]
			if prev == "" {
				suffix = ev.Content
			} else if strings.HasPrefix(ev.Content, prev) && len(ev.Content) > len(prev) {
				suffix = ev.Content[len(prev):]
			}
			if suffix != "" {
				s.streamThinkingByIdx[ev.ContentIndex] = ev.Content
			}
			s.stateMu.Unlock()
			if suffix != "" {
				s.emit(contracts.CanonicalEvent{
					Kind:          contracts.CanonicalEventThinkingDelta,
					TurnID:        turnID,
					ItemID:        "thinking-" + strconv.Itoa(ev.ContentIndex),
					ThinkingDelta: suffix,
				})
			}
		}
	case "toolcall_start", "toolcall_delta", "toolcall_end":
		s.handleToolStream(ev)
	case "error":
		errMsg := extractPiErrorMessage(ev.Error)
		if errMsg == "" {
			errMsg = ev.Reason
		}
		s.stateMu.Lock()
		if ev.Reason == "aborted" {
			s.sawAborted = true
		} else if errMsg != "" {
			s.lastError = errMsg
		}
		s.stateMu.Unlock()
	}
}

func (s *piSession) handleMessageEnd(env piEventEnvelope) {
	if len(env.Message) == 0 {
		return
	}
	var msg piMessagePayload
	if err := json.Unmarshal(env.Message, &msg); err != nil {
		return
	}
	if msg.Role == "user" {
		s.handlePiUserMessageConsumed(msg.Content)
		return
	}
	if msg.Role != "assistant" {
		return
	}

	var finalUsage *contracts.UsageTotals
	if !msg.Usage.isZero() {
		u := msg.Usage.toContracts()
		finalUsage = &u
	}

	s.stateMu.Lock()
	if s.toolArgTracker != nil {
		s.toolArgTracker.ClearActiveStreams()
	}
	if finalUsage == nil && s.pendingMsgUsage != nil {
		u := *s.pendingMsgUsage
		finalUsage = &u
	}
	s.pendingMsgUsage = nil
	if finalUsage != nil {
		s.turnUsage.InputTokens += finalUsage.InputTokens
		s.turnUsage.OutputTokens += finalUsage.OutputTokens
		s.turnUsage.CacheReadTokens += finalUsage.CacheReadTokens
		s.turnUsage.CacheWriteTokens += finalUsage.CacheWriteTokens
		s.turnUsage.CostUSD += finalUsage.CostUSD
		s.hasTurnUsage = true
	}
	switch strings.TrimSpace(msg.StopReason) {
	case "aborted":
		s.sawAborted = true
	case "error":
		errMsg := strings.TrimSpace(msg.ErrorMessage)
		if errMsg == "" && s.lastError == "" {
			errMsg = "assistant message ended with error"
		}
		if errMsg != "" {
			s.lastError = errMsg
		}
	case "stop", "toolUse", "length":
		// BUG 0142: 后续助手消息正常完成（未以 error/aborted 结束）说明先前瞬态错误已恢复，
		// 清除旧的 lastError；若后续小轮再次发生新错误则会重新写入 s.lastError。
		s.lastError = ""
	default:
		if errMsg := strings.TrimSpace(msg.ErrorMessage); errMsg != "" {
			s.lastError = errMsg
		}
	}
	turnID := s.activeTurnID
	maxTokens := s.contextWindowMax
	s.stateMu.Unlock()

	if finalUsage != nil {
		cw := contracts.SingleStepContextWindow(*finalUsage)
		if cw != nil && maxTokens > 0 {
			cw.MaxTokens = maxTokens
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventUsageUpdated,
			TurnID:        turnID,
			Usage:         finalUsage,
			ContextWindow: cw,
		})
	}
}

func (s *piSession) handlePiUserMessageConsumed(rawContent json.RawMessage) {
	text := strings.TrimSpace(extractPiMessageContentText(rawContent))
	if text == "" {
		return
	}
	s.stateMu.Lock()
	if s.abortRequested || s.turnSettled || s.activeTurnID == "" || len(s.pendingSteers) == 0 {
		s.stateMu.Unlock()
		return
	}
	matchIdx := -1
	for i, p := range s.pendingSteers {
		if strings.TrimSpace(p.text) == text {
			matchIdx = i
			break
		}
	}
	if matchIdx < 0 {
		s.stateMu.Unlock()
		return
	}
	matched := s.pendingSteers[matchIdx]
	s.pendingSteers = append(s.pendingSteers[:matchIdx], s.pendingSteers[matchIdx+1:]...)
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventSteerConsumed,
		TurnID:    turnID,
		ItemID:    matched.deliveryID,
		TextDelta: matched.text,
	})
}

func extractPiMessageContentText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(trimmed, &s) == nil {
			return s
		}
		return ""
	}
	if trimmed[0] == '[' {
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(trimmed, &parts) == nil {
			var out []string
			for _, p := range parts {
				if (p.Type == "" || p.Type == "text") && p.Text != "" {
					out = append(out, p.Text)
				}
			}
			return strings.Join(out, "\n")
		}
	}
	return ""
}

func (s *piSession) flushPendingMessageUsage() {
	s.stateMu.Lock()
	pending := s.pendingMsgUsage
	s.pendingMsgUsage = nil
	if pending != nil {
		s.turnUsage.InputTokens += pending.InputTokens
		s.turnUsage.OutputTokens += pending.OutputTokens
		s.turnUsage.CacheReadTokens += pending.CacheReadTokens
		s.turnUsage.CacheWriteTokens += pending.CacheWriteTokens
		s.turnUsage.CostUSD += pending.CostUSD
		s.hasTurnUsage = true
	}
	turnID := s.activeTurnID
	maxTokens := s.contextWindowMax
	s.stateMu.Unlock()

	if pending != nil {
		cw := contracts.SingleStepContextWindow(*pending)
		if cw != nil && maxTokens > 0 {
			cw.MaxTokens = maxTokens
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventUsageUpdated,
			TurnID:        turnID,
			Usage:         pending,
			ContextWindow: cw,
		})
	}
}

func extractPiCompactionAfterTokens(raw json.RawMessage) uint64 {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0
	}
	var payload struct {
		EstimatedTokensAfter uint64 `json:"estimatedTokensAfter"`
		TokensAfter          uint64 `json:"tokensAfter"`
		PostCompactionTokens uint64 `json:"postCompactionTokens"`
		ContextTokens        uint64 `json:"contextTokens"`
		Tokens               uint64 `json:"tokens"`
	}
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return 0
	}
	if payload.EstimatedTokensAfter > 0 {
		return payload.EstimatedTokensAfter
	}
	if payload.TokensAfter > 0 {
		return payload.TokensAfter
	}
	if payload.PostCompactionTokens > 0 {
		return payload.PostCompactionTokens
	}
	if payload.ContextTokens > 0 {
		return payload.ContextTokens
	}
	return payload.Tokens
}
