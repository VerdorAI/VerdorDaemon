package external

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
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
		if s.toolArgTracker != nil {
			if ts, ok := s.toolArgTracker.ConsumeStartTime(env.ToolCallID); ok {
				s.toolStartTimes[env.ToolCallID] = ts
			} else if _, exists := s.toolStartTimes[env.ToolCallID]; !exists {
				s.toolStartTimes[env.ToolCallID] = time.Now()
			}
			s.toolArgTracker.MarkStarted(env.ToolCallID)
		} else {
			s.toolStartTimes[env.ToolCallID] = time.Now()
		}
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

	if adapter := s.ensureBgAdapter(); adapter != nil {
		adapter.OnToolExecutionStart(env.ToolCallID, env.ToolName, env.Args)
	}

	s.handlePiToolPlanStart(turnID, env.ToolCallID, env.ToolName, env.Args)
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

	if adapter := s.ensureBgAdapter(); adapter != nil {
		if env.Delta != "" {
			adapter.OnToolExecutionDelta(env.ToolCallID, env.ToolName, env.Delta)
		} else {
			adapter.OnToolExecutionUpdate(env.ToolCallID, env.ToolName, text)
		}
	}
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

	if adapter := s.ensureBgAdapter(); adapter != nil {
		adapter.OnToolExecutionEnd(env.ToolCallID, env.ToolName, output, extractPiToolDetails(env.Result), env.IsError)
	}

	s.handlePiToolPlanEnd(turnID, env.ToolCallID, env.ToolName, env.Result, output, env.IsError)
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

	case "setWidget":
		s.handlePiSetWidget(env.WidgetKey, env.WidgetLines)

	default:
		// 即发即弃的非任务类 TUI 请求与未知的非交互扩展 UI 方法会被安全忽略，以免无头 RPC 会话阻塞。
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
		s.stateMu.Unlock()
		s.signalBridgeReady()
		s.emitConfigOptions()

	case "verdor-bridge-state":
		var payload piBridgeStatePayload
		if err := json.Unmarshal([]byte(statusText), &payload); err != nil {
			return
		}
		nextMode := normalizePiPermissionMode(payload.Mode)
		if nextMode == "" {
			return
		}
		s.stateMu.Lock()
		changed := s.permissionMode != nextMode
		s.permissionMode = nextMode
		s.stateMu.Unlock()
		if changed {
			s.emitConfigOptions()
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

	case "verdor-bg-task":
		if adapter := s.ensureBgAdapter(); adapter != nil {
			adapter.OnExtensionBgTaskStatus(statusText)
		}

	case "verdor-plan-update":
		s.handleBridgePlanUpdate(statusText)
	}
}

func (s *piSession) handleBridgePlanUpdate(statusText string) {
	turnID := s.currentTurnID()
	snap, ok := plan.ParseToolPlan("", turnID, "update_steps", []byte(statusText), nil, time.Now().UnixMilli())
	if !ok {
		return
	}
	snap.Source = plan.SourceBridgeExtension
	tracker, _ := s.ensurePlanTrackers()
	if applied, changed := tracker.ApplyReplace(snap); changed {
		s.emitPlanUpdated(applied.ToContract())
	}
}

func (s *piSession) handlePiToolPlanStart(turnID, toolCallID, toolName string, rawArgs json.RawMessage) {
	tracker, tasks := s.ensurePlanTrackers()
	nowMs := time.Now().UnixMilli()
	if entries, changed, recognized := tasks.HandleToolStart("", toolCallID, toolName, rawArgs); recognized {
		if changed {
			snap := plan.Snapshot{
				PlanID:        plan.DefaultPlanID,
				Kind:          plan.KindChecklist,
				Entries:       entries,
				TurnID:        turnID,
				Source:        plan.SourceToolStructured,
				UpdatedUnixMs: nowMs,
			}
			if applied, ok := tracker.ApplyReplace(snap); ok {
				s.emitPlanUpdated(applied.ToContract())
			}
		}
		return
	}
	if snap, ok := plan.ParseToolPlan("", turnID, toolName, rawArgs, nil, nowMs); ok {
		if applied, changed := tracker.ApplyReplace(snap); changed {
			s.emitPlanUpdated(applied.ToContract())
		}
	}
}

func (s *piSession) handlePiToolPlanEnd(turnID, toolCallID, toolName string, rawResult json.RawMessage, output string, isError bool) {
	tracker, tasks := s.ensurePlanTrackers()
	nowMs := time.Now().UnixMilli()
	if entries, changed, recognized := tasks.HandleToolResult("", toolCallID, toolName, extractPiToolDetails(rawResult), output, isError); recognized {
		if changed {
			snap := plan.Snapshot{
				PlanID:        plan.DefaultPlanID,
				Kind:          plan.KindChecklist,
				Entries:       entries,
				TurnID:        turnID,
				Source:        plan.SourceToolStructured,
				UpdatedUnixMs: nowMs,
			}
			if applied, ok := tracker.ApplyReplace(snap); ok {
				s.emitPlanUpdated(applied.ToContract())
			}
		}
		return
	}
	if isError {
		return
	}
	// 优先从返回体（如官方 todo.ts 的 result.details.todos）提取权威全量步骤快照（design/0075）。
	if snap, ok := plan.ParseToolPlan("", turnID, toolName, nil, rawResult, nowMs); ok {
		if applied, changed := tracker.ApplyReplace(snap); changed {
			s.emitPlanUpdated(applied.ToContract())
		}
	}
}

func (s *piSession) handlePiSetWidget(widgetKey string, lines []string) {
	key := strings.TrimSpace(widgetKey)
	if key == "" {
		return
	}
	turnID := s.currentTurnID()
	nowMs := time.Now().UnixMilli()
	tracker, _ := s.ensurePlanTrackers()

	snap, isRemove, recognized := plan.ParsePiWidget("", turnID, key, lines, nowMs)
	if recognized {
		if isRemove {
			if removed, ok := tracker.ApplyRemove("", snap.PlanID, plan.SourceWidgetHeuristic, nowMs); ok {
				s.emitPlanUpdated(removed.ToContract())
			}
			return
		}
		if applied, ok := tracker.ApplyReplace(snap); ok {
			s.emitPlanUpdated(applied.ToContract())
		}
		return
	}

	// 若此前因全行复选框启发式曾登记过非关键字 widgetKey，收到空行或全空白行时同样安全移除；
	// 对从未登记的普通 TUI Widget，ApplyRemove 恒返回 false 不会产生任何事件。
	if allPiWidgetLinesBlank(lines) {
		if removed, ok := tracker.ApplyRemove("", "widget:"+key, plan.SourceWidgetHeuristic, nowMs); ok {
			s.emitPlanUpdated(removed.ToContract())
		}
	}
}

func allPiWidgetLinesBlank(lines []string) bool {
	for _, raw := range lines {
		if strings.TrimSpace(plan.StripANSI(raw)) != "" {
			return false
		}
	}
	return true
}

// extractPiToolDetails 从 Pi tool_execution_end.result 中提取 details 原始 JSON 载荷；
// 若 result 为扁平对象则原样返回以兼容扩展直接平铺 fullOutputPath / exitCode 的写法（design/0081）。
func extractPiToolDetails(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return nil
	}
	var env struct {
		Details json.RawMessage `json:"details"`
	}
	if err := json.Unmarshal(trimmed, &env); err == nil {
		if det := bytes.TrimSpace(env.Details); len(det) >= 2 && det[0] == '{' {
			return det
		}
	}
	return trimmed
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

func (s *piSession) handleAgentSettled(env piEventEnvelope) {
	s.flushPendingMessageUsage()
	s.stateMu.Lock()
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
