package external

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有 stream-json 协议结构与帧解析
// ==============================

type streamJSONEnvelope struct {
	Type            string          `json:"type"`                         // NDJSON 顶层帧类型（如 system、stream_event、result）
	Subtype         string          `json:"subtype,omitempty"`            // 子类型标记（如 init、success、interrupted）
	Status          string          `json:"status,omitempty"`             // 回合或事件结果状态字段
	SessionID       string          `json:"session_id,omitempty"`         // 代理上报的会话 ID
	ConversationID  string          `json:"conversation_id,omitempty"`    // Antigravity 对话 ID（可作外部会话 ID）
	Text            string          `json:"text,omitempty"`               // 顶层直接携带的文本内容
	Index           int             `json:"index,omitempty"`              // Anthropic 风格内容块索引（用于关联 input_json_delta）
	ContentBlock    json.RawMessage `json:"content_block,omitempty"`      // content_block_start 载荷 JSON
	Delta           json.RawMessage `json:"delta,omitempty"`              // 增量负载 JSON（文本字符串或结构体）
	Content         json.RawMessage `json:"content,omitempty"`            // 工具输出或消息内容原始 JSON
	Event           json.RawMessage `json:"event,omitempty"`              // 嵌套的流式事件原始 JSON
	Message         json.RawMessage `json:"message,omitempty"`            // 完整助手消息负载 JSON
	ToolCallID      string          `json:"tool_call_id,omitempty"`       // 工具调用唯一 ID（snake_case 字段）
	ToolUseID       string          `json:"tool_use_id,omitempty"`        // Claude 风格工具调用 ID 兼容字段
	ParentToolUseID string          `json:"parent_tool_use_id,omitempty"` // 嵌套子代理事件关联的父级工具调用 ID
	ID              string          `json:"id,omitempty"`                 // 通用回退标识符
	ToolName        string          `json:"tool_name,omitempty"`          // 工具名称（tool_name 字段）
	Name            string          `json:"name,omitempty"`               // 工具名称备用字段（name 字段）
	Input           json.RawMessage `json:"input,omitempty"`              // 工具输入参数 JSON
	Output          json.RawMessage `json:"output,omitempty"`             // 工具输出负载 JSON
	Result          string          `json:"result,omitempty"`             // 结果文本或错误详情
	Error           string          `json:"error,omitempty"`              // 顶层错误描述消息
	IsError         bool            `json:"is_error,omitempty"`           // 标识工具或回合是否执行出错
	Usage           *streamUsage    `json:"usage,omitempty"`              // 令牌用量统计结构
	CostUSD         float64         `json:"cost_usd,omitempty"`           // 费用开销（美元，cost_usd 键）
	TotalCostUSD    float64         `json:"total_cost_usd,omitempty"`     // 总费用开销（美元，total_cost_usd 键）
}

type streamUsage struct {
	InputTokens              uint64  `json:"input_tokens,omitempty"`                // 输入 Token 数量
	OutputTokens             uint64  `json:"output_tokens,omitempty"`               // 输出 Token 数量
	CacheReadInputTokens     uint64  `json:"cache_read_input_tokens,omitempty"`     // 缓存命中读取 Token（兼容 Anthropic 命名）
	CacheReadTokens          uint64  `json:"cache_read_tokens,omitempty"`           // 缓存命中读取 Token（简写命名）
	CacheCreationInputTokens uint64  `json:"cache_creation_input_tokens,omitempty"` // 缓存创建写入 Token（兼容 Anthropic 命名）
	CacheWriteTokens         uint64  `json:"cache_write_tokens,omitempty"`          // 缓存创建写入 Token（简写命名）
	CostUSD                  float64 `json:"cost_usd,omitempty"`                    // 费用开销（美元）
}

func buildAgyStreamJSONArgs(opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) []string {
	// 实测 `agy` 表明单独传递 `-p` 会吞掉下一个参数作为提示词；
	// 必须使用 `-p=` 配合 `--input-format stream-json --output-format stream-json` 开启 NDJSON 多轮模式。
	args := []string{
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"-p=",
	}

	if mode := mapAgyMode(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "mode"), configOption(cfg, "mode"), configPermissionMode(cfg))); mode != "" {
		args = append(args, "--mode", mode)
	}
	if model := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "model"), opts.ModelID, configOption(cfg, "model")); model != "" {
		args = append(args, "--model", model)
	}
	explicitEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
	if effort := utility.FirstNonBlank(explicitEffort, configOption(cfg, "effort"), configOption(cfg, "thought_level")); effort != "" {
		args = append(args, "--effort", effort)
	}
	if isTruthyOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "sandbox"), configOption(cfg, "sandbox"))) {
		args = append(args, "--sandbox")
	}
	if agent := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "agent"), configOption(cfg, "agent")); agent != "" {
		args = append(args, "--agent", agent)
	}
	addDirs := mergeAllowedDirs(
		parseListOption(utility.FirstNonBlank(
			optionValue(opts.HarnessOptions, "add_dir"),
			optionValue(opts.HarnessOptions, "add_dirs"),
			configOption(cfg, "add_dir"),
			configOption(cfg, "add_dirs"),
		)),
		opts.SandboxAllowedPaths,
	)
	for _, dir := range addDirs {
		args = append(args, "--add-dir", dir)
	}
	if extID := strings.TrimSpace(opts.ExternalSessionID); extID != "" {
		args = append(args, "--conversation", extID)
	}
	if shouldSkipPermissions(cfg, opts.HarnessOptions) {
		args = append(args, "--dangerously-skip-permissions")
	}
	if logFile := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "log_file"), configOption(cfg, "log_file")); logFile != "" {
		args = append(args, "--log-file", logFile)
	}
	if extra := parseArgsOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "extra_args"), configOption(cfg, "extra_args"))); len(extra) > 0 {
		args = append(args, extra...)
	}
	return args
}

func (s *antigravityStreamSession) handleNDJSONLine(line []byte) {
	var env streamJSONEnvelope
	if err := json.Unmarshal(line, &env); err != nil {
		return
	}

	if id := utility.FirstNonBlank(env.SessionID, env.ConversationID); id != "" {
		s.updateExternalSessionID(id)
	}
	nowMs := time.Now().UnixMilli()
	parentTCID := strings.TrimSpace(env.ParentToolUseID)
	subID := ""
	if parentTCID != "" {
		subID = "meta:" + parentTCID
		s.ensureMetaSubagentAnnounced(subID, parentTCID, nowMs)
	}

	switch strings.ToLower(strings.TrimSpace(env.Type)) {
	case "system", "init":
		msg := utility.FirstNonBlank(env.Subtype, env.Text, "session initialized")
		lowerSub := strings.ToLower(strings.TrimSpace(env.Subtype))
		if strings.Contains(lowerSub, "compact") {
			cw := &contracts.ContextWindowSnapshot{
				UsedTokens: 0,
				Compacted:  true,
			}
			s.mu.Lock()
			if s.lastContextWindow != nil {
				cw.MaxTokens = s.lastContextWindow.MaxTokens
			}
			s.lastContextWindow = cw.Clone()
			if s.activeTurn != nil {
				s.activeTurn.sawContextWindowUpdate = true
			}
			s.mu.Unlock()
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventUsageUpdated,
				ContextWindow:   cw,
				TimestampUnixMs: nowMs,
			})
		}
		if strings.TrimSpace(msg) != "" {
			if s.agyAdapter != nil {
				s.agyAdapter.OnScheduleNotificationText(msg)
			}
			s.observeAgySubagentNotificationText(msg)
		}
		s.emit(contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventSystemNotice,
			NoticeLevel:       "info",
			NoticeCode:        "stream_json_init",
			NoticeMessage:     msg,
			ExternalSessionID: s.ExternalSessionID(),
			TimestampUnixMs:   nowMs,
		})

	case "notice", "notification":
		msg := utility.FirstNonBlank(env.Text, env.Result, extractStringFromRaw(env.Content), env.Subtype)
		if strings.TrimSpace(msg) != "" {
			if s.agyAdapter != nil {
				s.agyAdapter.OnScheduleNotificationText(msg)
			}
			s.observeAgySubagentNotificationText(msg)
		}

	case "stream_event":
		s.handleStreamEventPayload(env.Event, subID, parentTCID, nowMs)

	case "content_block_start":
		s.handleContentBlockStart(env.Index, env.ContentBlock, subID, parentTCID)

	case "content_block_delta":
		s.handleDeltaPayload(env.Index, env.Delta, subID, parentTCID, nowMs)

	case "content_block_stop":
		s.handleContentBlockStop(env.Index, subID)

	case "text", "text_delta":
		text := utility.FirstNonBlank(env.Text, extractStringFromRaw(env.Delta))
		if text != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventTextDelta,
				TextDelta:        text,
				SubagentID:       subID,
				ParentToolCallID: parentTCID,
				TimestampUnixMs:  nowMs,
			})
		}

	case "thinking", "thinking_delta":
		thinking := utility.FirstNonBlank(env.Text, extractStringFromRaw(env.Delta))
		if thinking != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventThinkingDelta,
				ThinkingDelta:    thinking,
				SubagentID:       subID,
				ParentToolCallID: parentTCID,
				TimestampUnixMs:  nowMs,
			})
		}

	case "assistant", "message":
		s.handleAssistantMessage(env, subID, parentTCID, nowMs)

	case "tool_use", "tool_call":
		toolName := utility.FirstNonBlank(env.ToolName, env.Name)
		toolCallID := utility.FirstNonBlank(env.ToolCallID, env.ToolUseID, env.ID)
		inputJSON := rawJSONToString(env.Input)
		s.recordToolStart(toolCallID)
		s.rememberToolCall(toolCallID, toolName, inputJSON)
		recTier := ""
		if subID != "" {
			recTier = "meta_transcript"
		} else if isHeuristicSubagentTool(toolName, "", env.Input) {
			recTier = "heuristic"
		}
		s.emit(contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventToolCallStarted,
			ToolCallID:       toolCallID,
			ToolName:         toolName,
			InputJSON:        inputJSON,
			SubagentID:       subID,
			ParentToolCallID: parentTCID,
			RecognitionTier:  recTier,
			TimestampUnixMs:  nowMs,
		})
		s.observePlanTool(subID, toolName, env.Input, nil, nowMs)
		s.observeAgySubagentToolStart(toolCallID, toolName, inputJSON, subID, nowMs)
		if s.agyAdapter != nil {
			s.agyAdapter.OnToolStart(toolCallID, toolName, inputJSON, subID)
		}

	case "tool_delta", "tool_progress", "tool_output", "tool_call_update":
		toolCallID := utility.FirstNonBlank(env.ToolCallID, env.ToolUseID, env.ID)
		savedName, _ := s.peekToolCallMeta(toolCallID)
		toolName := utility.FirstNonBlank(env.ToolName, env.Name, savedName)
		incremental := extractTextDeltaFromRaw(env.Delta)
		if incremental == "" {
			incremental = env.Text
		}
		outputDelta := incremental
		if outputDelta == "" {
			cumulative := utility.FirstNonBlank(
				extractTextDeltaFromRaw(env.Output),
				extractTextDeltaFromRaw(env.Content),
			)
			if cumulative != "" {
				outputDelta = s.diffCumulativeToolOutput(toolCallID, cumulative)
			}
		}
		if toolCallID != "" && outputDelta != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallDelta,
				ToolCallID:      toolCallID,
				ToolName:        toolName,
				OutputDelta:     outputDelta,
				SubagentID:      subID,
				TimestampUnixMs: nowMs,
			})
			if s.agyAdapter != nil {
				s.agyAdapter.OnToolDelta(toolCallID, toolName, outputDelta, env.IsError)
			}
		}

	case "tool_result":
		output := utility.FirstNonBlank(extractStringFromRaw(env.Output), extractStringFromRaw(env.Content), env.Result)
		toolCallID := utility.FirstNonBlank(env.ToolCallID, env.ToolUseID, env.ID)
		savedName, savedInput := s.consumeToolCallMeta(toolCallID)
		toolName := utility.FirstNonBlank(env.ToolName, env.Name, savedName)
		durMs := s.consumeToolDurationMs(toolCallID)
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallCompleted,
			ToolCallID:      toolCallID,
			ToolName:        toolName,
			InputJSON:       savedInput,
			Output:          output,
			IsError:         env.IsError,
			DurationMs:      durMs,
			SubagentID:      subID,
			TimestampUnixMs: nowMs,
		})
		if !env.IsError {
			s.observePlanTool(subID, toolName, nil, env.Output, nowMs)
		}
		s.observeAgySubagentToolEnd(toolCallID, toolName, savedInput, output, env.IsError, subID, nowMs)
		if s.agyAdapter != nil {
			s.agyAdapter.OnToolEnd(toolCallID, toolName, output, env.IsError)
		}

	case "result":
		sub := strings.ToLower(utility.FirstNonBlank(env.Subtype, env.Status))
		aborted := sub == "interrupted" || sub == "aborted" || sub == "cancelled" || sub == "canceled"
		failed := env.IsError || env.Error != "" || sub == "failed" || strings.HasPrefix(sub, "error")
		s.mu.Lock()
		turn := s.activeTurn
		if turn == nil || s.boundary.returned {
			s.mu.Unlock()
			return
		}
		interrupted := turn.isInterrupted()
		s.boundary.result(turn.id, !interrupted && !failed && sub == "success")
		if s.boundary.attempted && !aborted && sub != "success" {
			failed = true
		}
		emittedStep := turn.turnEmittedStepUsage
		lastCW := s.lastContextWindow.Clone()
		s.mu.Unlock()

		var usage *contracts.UsageTotals
		if env.Usage != nil || env.CostUSD > 0 || env.TotalCostUSD > 0 {
			usage = streamUsageToTotals(env.Usage, env.CostUSD, env.TotalCostUSD)
			if !emittedStep {
				// 本轮未曾按单步 assistant 消息上报过用量：使用 result.usage 记账并仅在无历史压缩重置时推导上下文水位。
				cw := lastCW
				if cw == nil && env.Usage != nil {
					cw = contracts.SingleStepContextWindow(*usage)
					s.mu.Lock()
					s.lastContextWindow = cw.Clone()
					s.mu.Unlock()
				}
				s.emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventUsageUpdated,
					Usage:           usage,
					ContextWindow:   cw,
					TimestampUnixMs: nowMs,
				})
			}
		}

		status := corev1.TurnStatus_TURN_STATUS_COMPLETED
		errMsg := ""
		switch {
		case interrupted || (aborted && !failed):
			status = corev1.TurnStatus_TURN_STATUS_ABORTED
		case failed:
			status = corev1.TurnStatus_TURN_STATUS_FAILED
			errMsg = utility.FirstNonBlank(env.Error, env.Result, "stream-json turn failed")
		}
		s.settleTurn(turn, status, errMsg, usage)

	case "error":
		errMsg := utility.FirstNonBlank(env.Error, env.Text, "stream-json error")
		s.mu.Lock()
		turn := s.activeTurn
		s.mu.Unlock()
		if turn != nil {
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, errMsg, nil)
		} else {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSystemNotice,
				NoticeLevel:     "error",
				NoticeCode:      "stream_json_error",
				NoticeMessage:   errMsg,
				TimestampUnixMs: nowMs,
			})
		}
	}
}

func (s *antigravityStreamSession) ensureMetaSubagentAnnounced(virtualID, parentTCID string, nowMs int64) {
	if virtualID == "" {
		return
	}
	s.mu.Lock()
	if s.metaSubagents == nil {
		s.metaSubagents = make(map[string]struct{})
	}
	if _, exists := s.metaSubagents[virtualID]; exists {
		s.mu.Unlock()
		return
	}
	s.metaSubagents[virtualID] = struct{}{}
	s.mu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:              contracts.CanonicalEventSubagentUpdated,
		SubagentID:        virtualID,
		ParentToolCallID:  parentTCID,
		RecognitionTier:   "meta_transcript",
		SubagentState:     "running",
		SubagentCanCancel: false,
		TimestampUnixMs:   nowMs,
	})
}

func (s *antigravityStreamSession) ensureToolArgTrackerLocked() *harness.ToolArgStreamTracker {
	if s.toolArgTracker == nil {
		s.toolArgTracker = harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{})
	}
	return s.toolArgTracker
}

func (s *antigravityStreamSession) recordToolStart(toolCallID string) {
	if toolCallID == "" {
		return
	}
	s.mu.Lock()
	if s.toolStartTimes == nil {
		s.toolStartTimes = make(map[string]time.Time)
	}
	tracker := s.ensureToolArgTrackerLocked()
	if ts, ok := tracker.ConsumeStartTime(toolCallID); ok {
		s.toolStartTimes[toolCallID] = ts
	} else if _, exists := s.toolStartTimes[toolCallID]; !exists {
		s.toolStartTimes[toolCallID] = time.Now()
	}
	tracker.MarkStarted(toolCallID)
	s.mu.Unlock()
}

func (s *antigravityStreamSession) consumeToolDurationMs(toolCallID string) int64 {
	if toolCallID == "" {
		return 0
	}
	s.mu.Lock()
	ts, ok := s.toolStartTimes[toolCallID]
	delete(s.toolStartTimes, toolCallID)
	if !ok && s.toolArgTracker != nil {
		ts, ok = s.toolArgTracker.ConsumeStartTime(toolCallID)
	}
	s.mu.Unlock()
	if !ok || ts.IsZero() {
		return 0
	}
	if d := time.Since(ts).Milliseconds(); d > 0 {
		return d
	}
	return 0
}

func agyToolStreamKey(subID string, index int) string {
	return subID + ":" + strconv.Itoa(index)
}

func (s *antigravityStreamSession) handleContentBlockStart(index int, raw json.RawMessage, subID, parentTCID string) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	var blk struct {
		Type string `json:"type"`
		ID   string `json:"id,omitempty"`
		Name string `json:"name,omitempty"`
	}
	if err := json.Unmarshal(raw, &blk); err != nil || blk.Type != "tool_use" || strings.TrimSpace(blk.ID) == "" {
		return
	}
	s.mu.Lock()
	turnID := ""
	if s.activeTurn != nil {
		turnID = s.activeTurn.id
	}
	events := s.ensureToolArgTrackerLocked().Start(agyToolStreamKey(subID, index), blk.ID, blk.Name, turnID, subID, parentTCID)
	s.mu.Unlock()

	nowMs := time.Now().UnixMilli()
	for _, ev := range events {
		if subID != "" && ev.RecognitionTier == "" {
			ev.RecognitionTier = "meta_transcript"
		}
		s.emit(ev)
		if ev.Kind == contracts.CanonicalEventToolCallStarted && ev.ToolCallID != "" {
			s.rememberToolCall(ev.ToolCallID, ev.ToolName, ev.InputJSON)
			s.observeAgySubagentToolStart(ev.ToolCallID, ev.ToolName, ev.InputJSON, ev.SubagentID, nowMs)
			if s.agyAdapter != nil {
				s.agyAdapter.OnToolStart(ev.ToolCallID, ev.ToolName, ev.InputJSON, ev.SubagentID)
			}
		}
	}
}

func (s *antigravityStreamSession) handleContentBlockStop(index int, subID string) {
	s.mu.Lock()
	var events []contracts.CanonicalEvent
	if s.toolArgTracker != nil {
		events = s.toolArgTracker.StopEvents(agyToolStreamKey(subID, index))
	}
	s.mu.Unlock()
	nowMs := time.Now().UnixMilli()
	for _, ev := range events {
		if subID != "" && ev.RecognitionTier == "" {
			ev.RecognitionTier = "meta_transcript"
		}
		s.emit(ev)
		if ev.Kind == contracts.CanonicalEventToolCallStarted && ev.ToolCallID != "" {
			s.rememberToolCall(ev.ToolCallID, ev.ToolName, ev.InputJSON)
			s.observeAgySubagentToolStart(ev.ToolCallID, ev.ToolName, ev.InputJSON, ev.SubagentID, nowMs)
			if s.agyAdapter != nil {
				s.agyAdapter.OnToolStart(ev.ToolCallID, ev.ToolName, ev.InputJSON, ev.SubagentID)
			}
		}
	}
}

func (s *antigravityStreamSession) handleStreamEventPayload(raw json.RawMessage, subID, parentTCID string, nowMs int64) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	var inner struct {
		Type         string          `json:"type"`
		Index        int             `json:"index,omitempty"`
		ContentBlock json.RawMessage `json:"content_block,omitempty"`
		Delta        json.RawMessage `json:"delta,omitempty"`
	}
	if err := json.Unmarshal(raw, &inner); err != nil {
		return
	}
	switch inner.Type {
	case "content_block_start":
		s.handleContentBlockStart(inner.Index, inner.ContentBlock, subID, parentTCID)
	case "content_block_delta":
		s.handleDeltaPayload(inner.Index, inner.Delta, subID, parentTCID, nowMs)
	case "content_block_stop":
		s.handleContentBlockStop(inner.Index, subID)
	}
}

func (s *antigravityStreamSession) handleDeltaPayload(index int, raw json.RawMessage, subID, parentTCID string, nowMs int64) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	var d struct {
		Type        string `json:"type"`
		Text        string `json:"text,omitempty"`
		Thinking    string `json:"thinking,omitempty"`
		PartialJSON string `json:"partial_json,omitempty"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return
	}
	switch d.Type {
	case "text_delta":
		if d.Text != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventTextDelta,
				TextDelta:        d.Text,
				SubagentID:       subID,
				ParentToolCallID: parentTCID,
				TimestampUnixMs:  nowMs,
			})
		}
	case "thinking_delta":
		if d.Thinking != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventThinkingDelta,
				ThinkingDelta:    d.Thinking,
				SubagentID:       subID,
				ParentToolCallID: parentTCID,
				TimestampUnixMs:  nowMs,
			})
		}
	case "input_json_delta":
		if d.PartialJSON == "" {
			return
		}
		s.mu.Lock()
		events := s.ensureToolArgTrackerLocked().AppendDelta(agyToolStreamKey(subID, index), d.PartialJSON)
		s.mu.Unlock()
		for _, ev := range events {
			if subID != "" && ev.RecognitionTier == "" {
				ev.RecognitionTier = "meta_transcript"
			}
			s.emit(ev)
		}
	}
}

func (s *antigravityStreamSession) handleAssistantMessage(env streamJSONEnvelope, subID, parentTCID string, nowMs int64) {
	if env.Text != "" {
		s.emit(contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventTextDelta,
			TextDelta:        env.Text,
			SubagentID:       subID,
			ParentToolCallID: parentTCID,
			TimestampUnixMs:  nowMs,
		})
	}
	if len(bytes.TrimSpace(env.Message)) == 0 {
		return
	}
	var msg struct {
		Model   string `json:"model,omitempty"`
		Content []struct {
			Type     string          `json:"type"`
			Text     string          `json:"text,omitempty"`
			Thinking string          `json:"thinking,omitempty"`
			ID       string          `json:"id,omitempty"`
			Name     string          `json:"name,omitempty"`
			Input    json.RawMessage `json:"input,omitempty"`
		} `json:"content"`
		Usage *streamUsage `json:"usage,omitempty"`
	}
	if err := json.Unmarshal(env.Message, &msg); err != nil {
		return
	}
	if subID != "" {
		if observed := runtimesnapshot.NormalizeSubagentModel(msg.Model); observed != "" {
			s.mu.Lock()
			if s.metaSubagentModels == nil {
				s.metaSubagentModels = make(map[string]string)
			}
			selected := runtimesnapshot.SelectAuthoritativeSubagentModel(s.metaSubagentModels[subID], observed)
			changed := selected != "" && selected != s.metaSubagentModels[subID]
			if changed {
				s.metaSubagentModels[subID] = selected
			}
			s.mu.Unlock()
			if changed {
				s.emit(contracts.CanonicalEvent{
					Kind:             contracts.CanonicalEventSubagentUpdated,
					SubagentID:       subID,
					ParentToolCallID: parentTCID,
					RecognitionTier:  "meta_transcript",
					SubagentState:    "running",
					SubagentModel:    selected,
					TimestampUnixMs:  nowMs,
				})
			}
		}
	}
	for _, blk := range msg.Content {
		switch blk.Type {
		case "text":
			if blk.Text != "" {
				s.emit(contracts.CanonicalEvent{
					Kind:             contracts.CanonicalEventTextDelta,
					TextDelta:        blk.Text,
					SubagentID:       subID,
					ParentToolCallID: parentTCID,
					TimestampUnixMs:  nowMs,
				})
			}
		case "thinking":
			if blk.Thinking != "" {
				s.emit(contracts.CanonicalEvent{
					Kind:             contracts.CanonicalEventThinkingDelta,
					ThinkingDelta:    blk.Thinking,
					SubagentID:       subID,
					ParentToolCallID: parentTCID,
					TimestampUnixMs:  nowMs,
				})
			}
		case "tool_use":
			inputJSON := rawJSONToString(blk.Input)
			s.recordToolStart(blk.ID)
			s.rememberToolCall(blk.ID, blk.Name, inputJSON)
			recTier := ""
			if subID != "" {
				recTier = "meta_transcript"
			} else if isHeuristicSubagentTool(blk.Name, "", blk.Input) {
				recTier = "heuristic"
			}
			s.emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventToolCallStarted,
				ToolCallID:       blk.ID,
				ToolName:         blk.Name,
				InputJSON:        inputJSON,
				SubagentID:       subID,
				ParentToolCallID: parentTCID,
				RecognitionTier:  recTier,
				TimestampUnixMs:  nowMs,
			})
			s.observePlanTool(subID, blk.Name, blk.Input, nil, nowMs)
			s.observeAgySubagentToolStart(blk.ID, blk.Name, inputJSON, subID, nowMs)
			if s.agyAdapter != nil {
				s.agyAdapter.OnToolStart(blk.ID, blk.Name, inputJSON, subID)
			}
		}
	}
	if msg.Usage != nil {
		stepTotals := streamUsageToTotals(msg.Usage, 0, 0)
		cw := contracts.SingleStepContextWindow(*stepTotals)
		s.mu.Lock()
		if s.lastContextWindow != nil && s.lastContextWindow.MaxTokens > 0 {
			cw.MaxTokens = s.lastContextWindow.MaxTokens
		}
		s.lastContextWindow = cw.Clone()
		if s.activeTurn != nil {
			s.activeTurn.turnEmittedStepUsage = true
			s.activeTurn.sawContextWindowUpdate = true
		}
		s.mu.Unlock()
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			Usage:           stepTotals,
			ContextWindow:   cw,
			TimestampUnixMs: nowMs,
		})
	}
}

func streamUsageToTotals(u *streamUsage, costUSD, totalCostUSD float64) *contracts.UsageTotals {
	totals := &contracts.UsageTotals{}
	if u != nil {
		totals.InputTokens = u.InputTokens
		totals.OutputTokens = u.OutputTokens
		totals.CacheReadTokens = u.CacheReadTokens
		if totals.CacheReadTokens == 0 {
			totals.CacheReadTokens = u.CacheReadInputTokens
		}
		totals.CacheWriteTokens = u.CacheWriteTokens
		if totals.CacheWriteTokens == 0 {
			totals.CacheWriteTokens = u.CacheCreationInputTokens
		}
		totals.CostUSD = u.CostUSD
	}
	if totalCostUSD > 0 {
		totals.CostUSD = totalCostUSD
	} else if costUSD > 0 {
		totals.CostUSD = costUSD
	}
	return totals
}

func extractStringFromRaw(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return s
	}
	return string(trimmed)
}

// extractTextDeltaFromRaw 仅从 JSON 字符串、含文本字段的对象或内容块数组中提取可读文本增量，
// 绝不把空数组 `[]` 或空对象 `{}` 原样转成字面量灌入终端日志流。
func extractTextDeltaFromRaw(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return s
	}
	var obj struct {
		Text    string          `json:"text"`
		Delta   string          `json:"delta"`
		Output  string          `json:"output"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(trimmed, &obj); err == nil {
		if text := utility.FirstNonBlank(obj.Text, obj.Delta, obj.Output); text != "" {
			return text
		}
		if len(bytes.TrimSpace(obj.Content)) > 0 {
			return extractTextDeltaFromRaw(obj.Content)
		}
		return ""
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(trimmed, &arr); err == nil {
		var sb strings.Builder
		for _, item := range arr {
			if part := extractTextDeltaFromRaw(item); part != "" {
				sb.WriteString(part)
			}
		}
		return sb.String()
	}
	return ""
}
