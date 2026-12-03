package external

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ==============================
// 私有 Pi 工具执行追踪、交互 UI 审批与回合终态结算
// ==============================

func (s *piSession) handleToolExecutionStart(env piEventEnvelope) {
	inputJSON := "{}"
	if trimmed := bytes.TrimSpace(env.Args); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		inputJSON = string(trimmed)
	}
	s.stateMu.Lock()
	if env.ToolCallID != "" {
		s.toolStartTimes[env.ToolCallID] = time.Now()
		delete(s.toolPartialOutput, env.ToolCallID)
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     turnID,
		ToolCallID: env.ToolCallID,
		ToolName:   env.ToolName,
		InputJSON:  inputJSON,
	})
}

func (s *piSession) handleToolExecutionUpdate(env piEventEnvelope) {
	text := env.Delta
	if text == "" {
		text = extractPiToolText(env.PartialResult)
	}
	if text == "" {
		return
	}

	delta := text
	s.stateMu.Lock()
	if env.ToolCallID != "" && env.Delta == "" {
		prev := s.toolPartialOutput[env.ToolCallID]
		if prev != "" && strings.HasPrefix(text, prev) {
			delta = text[len(prev):]
		}
		s.toolPartialOutput[env.ToolCallID] = text
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	if delta == "" {
		return
	}
	s.emit(contracts.CanonicalEvent{
		Kind:        contracts.CanonicalEventToolCallDelta,
		TurnID:      turnID,
		ToolCallID:  env.ToolCallID,
		ToolName:    env.ToolName,
		OutputDelta: delta,
	})
}

func (s *piSession) handleToolExecutionEnd(env piEventEnvelope) {
	output := extractPiToolText(env.Result)
	durationMs := env.DurationMs

	s.stateMu.Lock()
	if env.ToolCallID != "" {
		if durationMs <= 0 {
			if start, ok := s.toolStartTimes[env.ToolCallID]; ok {
				durationMs = time.Since(start).Milliseconds()
			}
		}
		delete(s.toolStartTimes, env.ToolCallID)
		delete(s.toolPartialOutput, env.ToolCallID)
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		TurnID:     turnID,
		ToolCallID: env.ToolCallID,
		ToolName:   env.ToolName,
		Output:     output,
		IsError:    env.IsError,
		DurationMs: durationMs,
	})
}

func (s *piSession) handleExtensionUIRequest(env piEventEnvelope) {
	method := strings.TrimSpace(env.Method)
	switch method {
	case "confirm", "select", "input", "editor":
		reqID := strings.TrimSpace(env.ID)
		if reqID == "" {
			return
		}
		msgText := extractPiStringJSON(env.Message)
		inputPayload := map[string]any{
			"method": method,
		}
		if env.Title != "" {
			inputPayload["title"] = env.Title
		}
		if msgText != "" {
			inputPayload["message"] = msgText
		}
		if len(env.Options) > 0 {
			inputPayload["options"] = env.Options
		}
		if env.Placeholder != "" {
			inputPayload["placeholder"] = env.Placeholder
		}
		if env.Prefill != "" {
			inputPayload["prefill"] = env.Prefill
		}
		if env.Timeout > 0 {
			inputPayload["timeout"] = env.Timeout
		}
		rawInput, _ := json.Marshal(inputPayload)

		reason := env.Title
		if msgText != "" {
			if reason != "" {
				reason = reason + ": " + msgText
			} else {
				reason = msgText
			}
		}

		s.stateMu.Lock()
		s.pendingApprovals[reqID] = piPendingApproval{
			ID:      reqID,
			Method:  method,
			Options: append([]string(nil), env.Options...),
			Prefill: env.Prefill,
		}
		turnID := s.activeTurnID
		s.stateMu.Unlock()

		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventApprovalRequested,
			TurnID:          turnID,
			ApprovalID:      reqID,
			ToolCallID:      reqID,
			ToolName:        "pi_extension_ui:" + method,
			InputJSON:       string(rawInput),
			ApprovalReason:  reason,
			SupportsRewrite: false,
		})

	case "notify":
		level := strings.TrimSpace(env.NotifyType)
		if level == "" {
			level = "info"
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   level,
			NoticeCode:    "pi_extension_notify",
			NoticeMessage: extractPiStringJSON(env.Message),
		})

	default:
		// 即发即弃的 TUI widget/status/title 请求与未知的非交互扩展 UI 方法会被安全忽略，以免无头 RPC 会话阻塞。
	}
}

func (s *piSession) handleAgentEnd(env piEventEnvelope) {
	s.flushPendingMessageUsage()
	if env.WillRetry {
		return
	}

	// Pi 1.7+ 在无更多后续自动任务时会在 agent_end 后紧接着发出 agent_settled；
	// 为旧版省略 agent_settled 的 Pi 发行版挂载短时兜底定时器以保证回合正常结算。
	s.stateMu.Lock()
	turnID := s.activeTurnID
	if turnID == "" || s.turnSettled {
		s.stateMu.Unlock()
		return
	}
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
	}
	s.agentEndTimer = time.AfterFunc(piAgentEndFallbackDelay, func() {
		s.settleFromTrackedState(turnID, false)
	})
	s.stateMu.Unlock()
}

func (s *piSession) handleAgentSettled(env piEventEnvelope) {
	s.flushPendingMessageUsage()
	s.stateMu.Lock()
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
		s.agentEndTimer = nil
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	if turnID == "" {
		return
	}
	s.settleFromTrackedState(turnID, env.Aborted)
}

func (s *piSession) settleFromTrackedState(turnID string, aborted bool) {
	s.stateMu.Lock()
	if s.activeTurnID != turnID || s.turnSettled {
		s.stateMu.Unlock()
		return
	}
	isAborted := aborted || s.sawAborted || s.abortRequested
	errMsg := s.lastError
	s.stateMu.Unlock()

	status := corev1.TurnStatus_TURN_STATUS_COMPLETED
	if isAborted {
		status = corev1.TurnStatus_TURN_STATUS_ABORTED
		errMsg = ""
	} else if errMsg != "" {
		status = corev1.TurnStatus_TURN_STATUS_FAILED
	}
	s.settleTurn(turnID, status, errMsg)
}

func (s *piSession) settleTurn(turnID string, status corev1.TurnStatus, errMsg string) {
	s.stateMu.Lock()
	if s.turnSettled || (s.activeTurnID != "" && s.activeTurnID != turnID) {
		s.stateMu.Unlock()
		return
	}
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
		s.agentEndTimer = nil
	}
	s.turnSettled = true
	if turnID == "" {
		turnID = s.activeTurnID
	}
	s.activeTurnID = ""
	var usageCopy *contracts.UsageTotals
	if s.hasTurnUsage {
		u := s.turnUsage
		usageCopy = &u
	}
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:         contracts.CanonicalEventTurnSettled,
		TurnID:       turnID,
		TurnStatus:   status,
		ErrorMessage: errMsg,
		Usage:        usageCopy,
	})
}
