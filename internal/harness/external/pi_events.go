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
	case "agent_start":
		s.stateMu.Lock()
		if s.agentEndTimer != nil {
			s.agentEndTimer.Stop()
			s.agentEndTimer = nil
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
			opts := contracts.CloneSessionConfigOptions(s.buildConfigOptionsLocked())
			turnID := s.activeTurnID
			s.stateMu.Unlock()
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventConfigOptionsUpdated,
				TurnID:        turnID,
				ConfigOptions: opts,
			})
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
		// 会话名称或元信息更新：外部状态同步安全确认，避免误报未识别事件。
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
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "warning",
			NoticeCode:    "pi_auto_retry",
			NoticeMessage: env.ErrorMessage,
		})
	case "auto_retry_end":
		if !env.Success && env.FinalError != "" {
			s.stateMu.Lock()
			s.lastError = env.FinalError
			s.stateMu.Unlock()
		}
	case "turn_end":
		s.flushPendingMessageUsage()
	case "agent_end":
		s.handleAgentEnd(env)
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
	case "toolcall_start":
		if callID := strings.TrimSpace(ev.ID); callID != "" {
			emitPrepared := false
			s.stateMu.Lock()
			if s.preparedToolCalls == nil {
				s.preparedToolCalls = make(map[string]bool)
			}
			if !s.preparedToolCalls[callID] {
				s.preparedToolCalls[callID] = true
				emitPrepared = true
			}
			s.stateMu.Unlock()
			if emitPrepared {
				s.emit(contracts.CanonicalEvent{
					Kind:       contracts.CanonicalEventToolCallStarted,
					TurnID:     turnID,
					ToolCallID: callID,
					ToolName:   ev.ToolName,
					InputJSON:  "{}",
				})
			}
		}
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
	if msg.Role != "assistant" {
		return
	}

	var finalUsage *contracts.UsageTotals
	if !msg.Usage.isZero() {
		u := msg.Usage.toContracts()
		finalUsage = &u
	}

	s.stateMu.Lock()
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
	if msg.StopReason == "aborted" {
		s.sawAborted = true
	} else if msg.StopReason == "error" && msg.ErrorMessage != "" {
		s.lastError = msg.ErrorMessage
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
