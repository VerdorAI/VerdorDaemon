package external

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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

	recTier := ""
	if isHeuristicSubagentTool(env.ToolName, "", env.Args) {
		recTier = "heuristic"
	}
	s.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          turnID,
		ToolCallID:      env.ToolCallID,
		ToolName:        env.ToolName,
		InputJSON:       inputJSON,
		RecognitionTier: recTier,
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
	case "setStatus":
		s.handleBridgeStatusUpdate(env.StatusKey, env.StatusText)

	case "confirm", "select", "input", "editor":
		reqID := strings.TrimSpace(env.ID)
		if reqID == "" {
			return
		}
		if method == "input" && strings.HasPrefix(env.Title, piBridgeApprovalPrefix) {
			if s.handleBridgeApprovalRequest(reqID, env) {
				return
			}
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
			ID:               reqID,
			Method:           method,
			InteractionKind:  method,
			Options:          append([]string(nil), env.Options...),
			Placeholder:      env.Placeholder,
			Prefill:          env.Prefill,
			IsBridgeApproval: false,
		}
		turnID := s.activeTurnID
		s.stateMu.Unlock()

		s.emit(contracts.CanonicalEvent{
			Kind:                   contracts.CanonicalEventApprovalRequested,
			TurnID:                 turnID,
			ApprovalID:             reqID,
			ToolCallID:             reqID,
			ToolName:               "pi_extension_ui:" + method,
			InputJSON:              string(rawInput),
			ApprovalReason:         reason,
			SupportsRewrite:        false,
			InteractionKind:        method,
			InteractionOptions:     append([]string(nil), env.Options...),
			InteractionPlaceholder: env.Placeholder,
			InteractionPrefill:     env.Prefill,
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
		// 即发即弃的 TUI widget/title 请求与未知的非交互扩展 UI 方法会被安全忽略，以免无头 RPC 会话阻塞。
	}
}

func (s *piSession) handleBridgeStatusUpdate(statusKey, statusText string) {
	switch strings.TrimSpace(statusKey) {
	case "verdor-bridge-ready":
		var payload piBridgeReadyPayload
		if err := json.Unmarshal([]byte(statusText), &payload); err != nil {
			return
		}
		s.stateMu.Lock()
		s.bridgeReady = true
		s.bridgeMCPRegistered = payload.MCPRegistered
		s.bridgeHasSetActiveTools = payload.HasSetActiveTools
		if m := normalizePiPermissionMode(payload.Mode); m != "" {
			s.permissionMode = m
		}
		opts := contracts.CloneSessionConfigOptions(s.buildConfigOptionsLocked())
		turnID := s.activeTurnID
		s.stateMu.Unlock()
		s.signalBridgeReady()
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventConfigOptionsUpdated,
			TurnID:        turnID,
			ConfigOptions: opts,
		})

	case "verdor-bridge-state":
		var payload piBridgeStatePayload
		if err := json.Unmarshal([]byte(statusText), &payload); err != nil {
			return
		}
		nextMode := normalizePiPermissionMode(payload.Mode)
		if nextMode == "" {
			return
		}
		var opts []*corev1.SessionConfigOption
		var turnID string
		changed := false
		s.stateMu.Lock()
		if s.permissionMode != nextMode {
			s.permissionMode = nextMode
			opts = contracts.CloneSessionConfigOptions(s.buildConfigOptionsLocked())
			turnID = s.activeTurnID
			changed = true
		}
		s.stateMu.Unlock()
		if changed {
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventConfigOptionsUpdated,
				TurnID:        turnID,
				ConfigOptions: opts,
			})
		}

	case "verdor-rewind-result":
		var res piBridgeRewindResult
		if err := json.Unmarshal([]byte(statusText), &res); err != nil {
			res = piBridgeRewindResult{OK: false, Error: "invalid rewind status payload"}
		}
		s.stateMu.Lock()
		waiter := s.rewindWaiter
		s.rewindWaiter = nil
		s.stateMu.Unlock()
		if waiter != nil {
			select {
			case waiter <- res:
			default:
			}
		}
	}
}

func (s *piSession) handleBridgeApprovalRequest(reqID string, env piEventEnvelope) bool {
	rawPayload := strings.TrimSpace(strings.TrimPrefix(env.Title, piBridgeApprovalPrefix))
	var payload piBridgeApprovalPayload
	if err := json.Unmarshal([]byte(rawPayload), &payload); err != nil {
		return false
	}

	inputJSON := "{}"
	if trimmed := bytes.TrimSpace(payload.Input); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		inputJSON = string(trimmed)
	}
	toolCallID := strings.TrimSpace(payload.ToolCallID)
	if toolCallID == "" {
		toolCallID = reqID
	}
	toolName := strings.TrimSpace(payload.ToolName)
	if toolName == "" {
		toolName = "pi_bridge_tool"
	}

	s.stateMu.Lock()
	s.pendingApprovals[reqID] = piPendingApproval{
		ID:               reqID,
		Method:           "input",
		InteractionKind:  "approval",
		Placeholder:      env.Placeholder,
		Prefill:          env.Prefill,
		IsBridgeApproval: true,
		SupportsRewrite:  payload.SupportsRewrite,
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventApprovalRequested,
		TurnID:          turnID,
		ApprovalID:      reqID,
		ToolCallID:      toolCallID,
		ToolName:        toolName,
		InputJSON:       inputJSON,
		ApprovalReason:  strings.TrimSpace(payload.Reason),
		SupportsRewrite: payload.SupportsRewrite,
		InteractionKind: "approval",
	})
	return true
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
	s.turnUsage = contracts.UsageTotals{}
	s.hasTurnUsage = false
	s.resetTurnStreamStateLocked()
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:         contracts.CanonicalEventTurnSettled,
		TurnID:       turnID,
		TurnStatus:   status,
		ErrorMessage: errMsg,
		Usage:        usageCopy,
	})
}
