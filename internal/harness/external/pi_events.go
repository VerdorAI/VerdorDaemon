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
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "error",
			NoticeCode:    "pi_extension_error",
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
		} else {
			afterTokens := extractPiCompactionAfterTokens(env.Result)
			cw := &contracts.ContextWindowSnapshot{
				UsedTokens: afterTokens,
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

	if resp.Success && (resp.Command == "get_state" || resp.Command == "get_session_stats") {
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
	var st struct {
		SessionID   string `json:"sessionId"`
		SessionFile string `json:"sessionFile"`
		Model       *struct {
			Provider string `json:"provider"`
			ID       string `json:"id"`
		} `json:"model"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return
	}
	extID := strings.TrimSpace(st.SessionID)
	if extID == "" {
		extID = strings.TrimSpace(st.SessionFile)
	}
	s.stateMu.Lock()
	if extID != "" {
		s.externalSessionID = extID
	}
	if st.Model != nil {
		if st.Model.Provider != "" {
			s.modelProvider = st.Model.Provider
		}
		if st.Model.ID != "" {
			s.modelID = st.Model.ID
		}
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
			s.emit(contracts.CanonicalEvent{
				Kind:      contracts.CanonicalEventTextDelta,
				TurnID:    turnID,
				ItemID:    "text-" + strconv.Itoa(ev.ContentIndex),
				TextDelta: ev.Delta,
			})
		}
	case "thinking_delta":
		if ev.Delta != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventThinkingDelta,
				TurnID:        turnID,
				ItemID:        "thinking-" + strconv.Itoa(ev.ContentIndex),
				ThinkingDelta: ev.Delta,
			})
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
	s.stateMu.Unlock()

	if finalUsage != nil {
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventUsageUpdated,
			TurnID:        turnID,
			Usage:         finalUsage,
			ContextWindow: contracts.SingleStepContextWindow(*finalUsage),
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
	s.stateMu.Unlock()

	if pending != nil {
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventUsageUpdated,
			TurnID:        turnID,
			Usage:         pending,
			ContextWindow: contracts.SingleStepContextWindow(*pending),
		})
	}
}

func extractPiCompactionAfterTokens(raw json.RawMessage) uint64 {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0
	}
	var payload struct {
		TokensAfter          uint64 `json:"tokensAfter"`
		PostCompactionTokens uint64 `json:"postCompactionTokens"`
		ContextTokens        uint64 `json:"contextTokens"`
		Tokens               uint64 `json:"tokens"`
	}
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return 0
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
