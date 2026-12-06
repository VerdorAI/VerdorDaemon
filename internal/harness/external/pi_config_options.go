package external

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 Pi 动态配置项水合与热切换实现
// ==============================

var piAllThinkingLevels = []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"}

// ConfigOptions 返回当前 Pi 会话的运行时动态配置项列表（model、thought_level、mode、steering_mode、follow_up_mode、auto_compaction）深拷贝。
func (s *piSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.stateMu.Lock()
	opts := s.buildConfigOptionsLocked()
	s.stateMu.Unlock()
	return contracts.CloneSessionConfigOptions(opts)
}

// SetConfigOption 请求运行中 Pi 会话热切换指定配置项，并在切换模型后自动刷新可用思考深度与上下文窗口上限。
func (s *piSession) SetConfigOption(
	ctx context.Context,
	optionID string,
	value string,
	boolVal bool,
	isBool bool,
) ([]*corev1.SessionConfigOption, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isDone() {
		return nil, fmt.Errorf("%w: pi session is closed", contracts.ErrPreconditionFailed)
	}

	optID := strings.ToLower(strings.TrimSpace(optionID))
	val := strings.TrimSpace(value)

	switch optID {
	case "model":
		if val == "" {
			return nil, fmt.Errorf("%w: model value is required", contracts.ErrInvalidArgument)
		}
		provider, modelID := s.resolveTargetModel("", val)
		if provider == "" || modelID == "" {
			return nil, fmt.Errorf("%w: model %q must include provider (e.g. provider/modelId)", contracts.ErrInvalidArgument, val)
		}
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:     "set_model",
			Provider: provider,
			ModelID:  modelID,
		})
		if err != nil {
			return nil, fmt.Errorf("pi set_model: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("%w: pi set_model rejected: %s", contracts.ErrInvalidArgument, resp.Error)
		}

		s.applySelectedModelResponse(resp.Data, provider, modelID)

		// 切模型后立即补查该模型支持的思考深度档位与最新上下文窗口上限。
		refreshCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		s.refreshThinkingAndState(refreshCtx)
		cancel()

	case "thought_level", "effort", "thinking", "reasoning_effort":
		normalized := normalizePiThinkingLevel(val)
		if normalized == "" {
			return nil, fmt.Errorf("%w: invalid thinking level %q", contracts.ErrInvalidArgument, value)
		}
		s.stateMu.Lock()
		allowedLevels := append([]string(nil), s.availableThinkingLevels...)
		s.stateMu.Unlock()
		if len(allowedLevels) > 0 && !containsStringIgnoreCase(allowedLevels, normalized) {
			return nil, fmt.Errorf("%w: thinking level %q is not supported by active model (supported: %s)", contracts.ErrInvalidArgument, normalized, strings.Join(allowedLevels, ", "))
		}

		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:  "set_thinking_level",
			Level: normalized,
		})
		if err != nil {
			return nil, fmt.Errorf("pi set_thinking_level: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("%w: pi set_thinking_level rejected: %s", contracts.ErrInvalidArgument, resp.Error)
		}
		s.stateMu.Lock()
		s.thinkingLevel = normalized
		s.stateMu.Unlock()

	case "mode", "permission_mode", "permission-mode":
		targetMode := normalizePiPermissionMode(val)
		if targetMode == "" {
			return nil, fmt.Errorf("%w: invalid pi permission mode %q", contracts.ErrInvalidArgument, value)
		}
		s.stateMu.Lock()
		bridgeReady := s.bridgeReady
		s.stateMu.Unlock()
		if !bridgeReady {
			return nil, contracts.ErrModeSwitchRequiresRestart
		}

		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:    "prompt",
			Message: "/verdor-set-mode " + targetMode,
		})
		if err != nil {
			return nil, fmt.Errorf("pi /verdor-set-mode: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("pi /verdor-set-mode rejected: %s", resp.Error)
		}
		s.stateMu.Lock()
		s.permissionMode = targetMode
		s.stateMu.Unlock()

	case "steering_mode":
		modeVal := normalizePiQueueMode(val)
		if modeVal == "" {
			return nil, fmt.Errorf("%w: invalid steering_mode %q (expected one-at-a-time or all)", contracts.ErrInvalidArgument, value)
		}
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type: "set_steering_mode",
			Mode: modeVal,
		})
		if err != nil {
			return nil, fmt.Errorf("pi set_steering_mode: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("pi set_steering_mode rejected: %s", resp.Error)
		}
		s.stateMu.Lock()
		s.steeringMode = modeVal
		s.stateMu.Unlock()

	case "follow_up_mode":
		modeVal := normalizePiQueueMode(val)
		if modeVal == "" {
			return nil, fmt.Errorf("%w: invalid follow_up_mode %q (expected one-at-a-time or all)", contracts.ErrInvalidArgument, value)
		}
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type: "set_follow_up_mode",
			Mode: modeVal,
		})
		if err != nil {
			return nil, fmt.Errorf("pi set_follow_up_mode: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("pi set_follow_up_mode rejected: %s", resp.Error)
		}
		s.stateMu.Lock()
		s.followUpMode = modeVal
		s.stateMu.Unlock()

	case "auto_compaction":
		enabled := boolVal
		if !isBool {
			if val == "" {
				return nil, fmt.Errorf("%w: auto_compaction boolean value is required", contracts.ErrInvalidArgument)
			}
			enabled = isTruthyOption(val)
		}
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:    "set_auto_compaction",
			Enabled: &enabled,
		})
		if err != nil {
			return nil, fmt.Errorf("pi set_auto_compaction: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("pi set_auto_compaction rejected: %s", resp.Error)
		}
		s.stateMu.Lock()
		s.autoCompactionEnabled = enabled
		s.stateMu.Unlock()

	default:
		return nil, fmt.Errorf("%w: unknown pi config option %q", contracts.ErrNotFound, optionID)
	}

	return s.ConfigOptions(), nil
}

func (s *piSession) hydrateRuntimeState(ctx context.Context) {
	probeSubCtx := func(parent context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
		if parent == nil {
			parent = context.Background()
		}
		return context.WithTimeout(parent, limit)
	}

	// 1. 拉取全量可用模型目录。
	mCtx, mCancel := probeSubCtx(ctx, 3*time.Second)
	if modelsResp, err := s.sendCommand(mCtx, piRPCRequest{Type: "get_available_models"}); err == nil && modelsResp.Success && len(modelsResp.Data) > 0 {
		if parsed := parsePiModelEntries(modelsResp.Data); len(parsed) > 0 {
			s.stateMu.Lock()
			s.availableModels = parsed
			s.stateMu.Unlock()
		}
	}
	mCancel()

	// 2. 拉取当前模型支持思考深度与统计窗口。
	tCtx, tCancel := probeSubCtx(ctx, 3*time.Second)
	if lvlResp, err := s.sendCommand(tCtx, piRPCRequest{Type: "get_available_thinking_levels"}); err == nil && lvlResp.Success && len(lvlResp.Data) > 0 {
		if lvls := parsePiThinkingLevels(lvlResp.Data); len(lvls) > 0 {
			s.stateMu.Lock()
			s.availableThinkingLevels = lvls
			s.stateMu.Unlock()
		}
	}
	tCancel()

	sCtx, sCancel := probeSubCtx(ctx, 3*time.Second)
	_, _ = s.sendCommand(sCtx, piRPCRequest{Type: "get_session_stats"})
	sCancel()

	cCtx, cCancel := probeSubCtx(ctx, 3*time.Second)
	if cmdResp, err := s.sendCommand(cCtx, piRPCRequest{Type: "get_commands"}); err == nil && cmdResp.Success && len(cmdResp.Data) > 0 {
		if cmds := parsePiSlashCommands(cmdResp.Data); len(cmds) > 0 {
			s.stateMu.Lock()
			s.cachedCommands = cmds
			s.stateMu.Unlock()
		}
	}
	cCancel()
}

func (s *piSession) refreshThinkingAndState(ctx context.Context) {
	if lvlResp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_available_thinking_levels"}); err == nil && lvlResp.Success && len(lvlResp.Data) > 0 {
		if lvls := parsePiThinkingLevels(lvlResp.Data); len(lvls) > 0 {
			s.stateMu.Lock()
			s.availableThinkingLevels = lvls
			s.stateMu.Unlock()
		}
	}
	_, _ = s.sendCommand(ctx, piRPCRequest{Type: "get_state"})
}

// resolveTargetModel 将调用方传入的 (provider, modelID) 归一化为 Pi RPC 认可的单一 (provider, bareModelID)，
// 并优先对照已水合的 availableModels 与当前会话状态修正大小写或误填的默认供应方前缀。
func (s *piSession) resolveTargetModel(provider, modelID string) (string, string) {
	rawProvider := strings.TrimSpace(provider)
	rawModel := strings.TrimSpace(modelID)
	if rawModel == "" {
		return rawProvider, ""
	}

	targetProvider, targetModelID := splitPiCompositeModel(rawProvider, rawModel)

	s.stateMu.Lock()
	curProvider := strings.TrimSpace(s.modelProvider)
	curModelID := strings.TrimSpace(s.modelID)
	avail := append([]piModelEntry(nil), s.availableModels...)
	s.stateMu.Unlock()

	if targetProvider != "" {
		for _, m := range avail {
			ep := strings.TrimSpace(m.Provider)
			em := strings.TrimSpace(m.ID)
			if strings.EqualFold(ep, targetProvider) && strings.EqualFold(em, targetModelID) {
				return ep, em
			}
		}
	}

	if splitRawProvider, splitRawModel := splitPiCompositeModel("", rawModel); splitRawProvider != "" && splitRawModel != "" {
		for _, m := range avail {
			ep := strings.TrimSpace(m.Provider)
			em := strings.TrimSpace(m.ID)
			if strings.EqualFold(ep, splitRawProvider) && strings.EqualFold(em, splitRawModel) {
				return ep, em
			}
		}
		if curProvider != "" && curModelID != "" &&
			strings.EqualFold(curProvider, splitRawProvider) && strings.EqualFold(curModelID, splitRawModel) {
			return curProvider, curModelID
		}
	}

	if targetProvider == "" {
		for _, m := range avail {
			em := strings.TrimSpace(m.ID)
			if strings.EqualFold(em, targetModelID) {
				return strings.TrimSpace(m.Provider), em
			}
		}
		if curProvider != "" && curModelID != "" && strings.EqualFold(curModelID, targetModelID) {
			return curProvider, curModelID
		}
	}

	return targetProvider, targetModelID
}

// applySelectedModelResponse 将 set_model RPC 返回的模型对象同步到本地会话状态；
// 若返回体为空或缺少字段，则回退使用已归一化的目标 (provider, modelID)。
func (s *piSession) applySelectedModelResponse(respData json.RawMessage, fallbackProvider, fallbackModelID string) {
	var updatedModel piModelEntry
	if len(respData) > 0 && json.Unmarshal(respData, &updatedModel) == nil && strings.TrimSpace(updatedModel.ID) != "" {
		prov := strings.TrimSpace(updatedModel.Provider)
		if prov == "" {
			prov = fallbackProvider
		}
		normProvider, normModelID := splitPiCompositeModel(prov, updatedModel.ID)
		s.stateMu.Lock()
		s.modelProvider = normProvider
		s.modelID = normModelID
		if updatedModel.ContextWindow > 0 {
			s.contextWindowMax = updatedModel.ContextWindow
		}
		s.stateMu.Unlock()
		return
	}

	s.stateMu.Lock()
	s.modelProvider = fallbackProvider
	s.modelID = fallbackModelID
	s.stateMu.Unlock()
}

func (s *piSession) buildConfigOptionsLocked() []*corev1.SessionConfigOption {
	var out []*corev1.SessionConfigOption

	// 1. model
	currentModel := formatPiCompositeModel(s.modelProvider, s.modelID)
	modelChoices := make([]*corev1.SessionConfigChoice, 0, len(s.availableModels)+1)
	seenModels := make(map[string]struct{}, len(s.availableModels)+1)
	for _, entry := range s.availableModels {
		val := formatPiCompositeModel(entry.Provider, entry.ID)
		if val == "" {
			continue
		}
		if _, dup := seenModels[val]; dup {
			continue
		}
		seenModels[val] = struct{}{}
		label := strings.TrimSpace(entry.Name)
		if label == "" {
			label = strings.TrimSpace(entry.ID)
		}
		modelChoices = append(modelChoices, &corev1.SessionConfigChoice{
			Value: val,
			Label: label,
			Group: strings.TrimSpace(entry.Provider),
		})
	}
	if currentModel != "" {
		found := false
		for _, c := range modelChoices {
			if c.GetValue() == currentModel || c.GetValue() == s.modelID {
				found = true
				currentModel = c.GetValue()
				break
			}
		}
		if !found {
			label := strings.TrimSpace(s.modelID)
			if label == "" {
				label = currentModel
			}
			modelChoices = append([]*corev1.SessionConfigChoice{{
				Value: currentModel,
				Label: label,
				Group: strings.TrimSpace(s.modelProvider),
			}}, modelChoices...)
		}
	}
	if len(modelChoices) > 0 {
		if currentModel == "" {
			currentModel = modelChoices[0].GetValue()
		}
		out = append(out, &corev1.SessionConfigOption{
			Id:           "model",
			Name:         "模型",
			Category:     "model",
			Kind:         "select",
			CurrentValue: currentModel,
			Choices:      modelChoices,
		})
	}

	// 2. thought_level（完整保留真实 7 档，不做折叠）
	levels := s.availableThinkingLevels
	if len(levels) == 0 && s.thinkingLevel != "" {
		levels = piAllThinkingLevels
	}
	if len(levels) > 0 || s.thinkingLevel != "" {
		seenLvls := make(map[string]struct{}, len(levels)+1)
		effortChoices := make([]*corev1.SessionConfigChoice, 0, len(levels)+1)
		for _, rawLvl := range levels {
			lvl := normalizePiThinkingLevel(rawLvl)
			if lvl == "" {
				continue
			}
			if _, dup := seenLvls[lvl]; dup {
				continue
			}
			seenLvls[lvl] = struct{}{}
			effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
				Value: lvl,
				Label: formatPiThinkingLevelLabel(lvl),
			})
		}
		curLevel := normalizePiThinkingLevel(s.thinkingLevel)
		if curLevel != "" {
			if _, dup := seenLvls[curLevel]; !dup {
				effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
					Value: curLevel,
					Label: formatPiThinkingLevelLabel(curLevel),
				})
			}
		} else if len(effortChoices) > 0 {
			curLevel = effortChoices[0].GetValue()
		}
		if len(effortChoices) > 0 {
			out = append(out, &corev1.SessionConfigOption{
				Id:           "thought_level",
				Name:         "思考深度",
				Category:     "thought_level",
				Kind:         "select",
				CurrentValue: curLevel,
				Choices:      effortChoices,
			})
		}
	}

	// 3. mode（桥接扩展就绪时暴露 4 档；纯 CLI 降级态诚实暴露 plan/yolo 2 档）
	curMode := normalizePiPermissionMode(s.permissionMode)
	if curMode == "" {
		curMode = "default"
	}
	var modeChoices []*corev1.SessionConfigChoice
	if s.bridgeReady {
		modeChoices = []*corev1.SessionConfigChoice{
			{Value: "plan", Label: "只读计划 (Plan)", Description: "仅允许只读检查工具，禁止修改文件或执行命令"},
			{Value: "default", Label: "默认（按需确认）", Description: "修改文件或执行命令前请求确认"},
			{Value: "accept-edits", Label: "自动编辑", Description: "自动放行文件编辑与写入，命令执行仍需确认"},
			{Value: "yolo", Label: "全自动 (YOLO)", Description: "跳过工具审批，全程自动执行编辑与命令"},
		}
	} else {
		if curMode != "plan" {
			curMode = "yolo"
		}
		modeChoices = []*corev1.SessionConfigChoice{
			{Value: "plan", Label: "只读计划 (Plan)", Description: "仅启用只读检查工具，切换模式需重启会话"},
			{Value: "yolo", Label: "全自动 (YOLO)", Description: "开放全量内置工具执行，切换模式需重启会话"},
		}
	}
	out = append(out, &corev1.SessionConfigOption{
		Id:           "mode",
		Name:         "权限模式",
		Description:  "控制 Pi 工具调用的拦截与审批策略",
		Category:     "mode",
		Kind:         "select",
		CurrentValue: curMode,
		Choices:      modeChoices,
	})

	// 4. steering_mode
	steerMode := normalizePiQueueMode(s.steeringMode)
	if steerMode == "" {
		steerMode = "one-at-a-time"
	}
	out = append(out, &corev1.SessionConfigOption{
		Id:           "steering_mode",
		Name:         "引导排队策略",
		Description:  "控制运行中注入引导指令（Steer）的投递方式",
		Category:     "steering_mode",
		Kind:         "select",
		CurrentValue: steerMode,
		Choices: []*corev1.SessionConfigChoice{
			{Value: "one-at-a-time", Label: "逐条投递"},
			{Value: "all", Label: "全部合并投递"},
		},
	})

	// 5. follow_up_mode
	followUpMode := normalizePiQueueMode(s.followUpMode)
	if followUpMode == "" {
		followUpMode = "one-at-a-time"
	}
	out = append(out, &corev1.SessionConfigOption{
		Id:           "follow_up_mode",
		Name:         "追问排队策略",
		Description:  "控制本轮结束后待发追问（FollowUp）的处理方式",
		Category:     "follow_up_mode",
		Kind:         "select",
		CurrentValue: followUpMode,
		Choices: []*corev1.SessionConfigChoice{
			{Value: "one-at-a-time", Label: "逐条执行"},
			{Value: "all", Label: "全部合并执行"},
		},
	})

	// 6. auto_compaction
	out = append(out, &corev1.SessionConfigOption{
		Id:          "auto_compaction",
		Name:        "自动上下文压缩",
		Description: "接近上下文窗口上限时自动摘要早期历史",
		Category:    "auto_compaction",
		Kind:        "boolean",
		CurrentBool: s.autoCompactionEnabled,
	})

	return out
}

func parsePiModelEntries(raw json.RawMessage) []piModelEntry {
	var entries []piModelEntry
	if err := json.Unmarshal(raw, &entries); err == nil {
		return entries
	}
	var wrapper struct {
		Models          []piModelEntry `json:"models"`
		AvailableModels []piModelEntry `json:"availableModels"`
	}
	if err := json.Unmarshal(raw, &wrapper); err == nil {
		if len(wrapper.Models) > 0 {
			return wrapper.Models
		}
		return wrapper.AvailableModels
	}
	return nil
}

func parsePiThinkingLevels(raw json.RawMessage) []string {
	var wrapper struct {
		Levels []string `json:"levels"`
	}
	if err := json.Unmarshal(raw, &wrapper); err == nil && len(wrapper.Levels) > 0 {
		return wrapper.Levels
	}
	var direct []string
	if err := json.Unmarshal(raw, &direct); err == nil && len(direct) > 0 {
		return direct
	}
	return nil
}

func normalizePiThinkingLevel(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "none", "off":
		return "off"
	case "minimal", "low", "medium", "high", "xhigh", "max":
		return v
	default:
		return ""
	}
}

func formatPiThinkingLevelLabel(level string) string {
	switch level {
	case "off":
		return "关闭 (Off)"
	case "minimal":
		return "极简 (Minimal)"
	case "low":
		return "低 (Low)"
	case "medium":
		return "中 (Medium)"
	case "high":
		return "高 (High)"
	case "xhigh":
		return "极高 (XHigh)"
	case "max":
		return "最大 (Max)"
	default:
		if level == "" {
			return ""
		}
		return strings.ToUpper(level[:1]) + level[1:]
	}
}

func normalizePiPermissionMode(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "":
		return ""
	case "plan":
		return "plan"
	case "default":
		return "default"
	case "accept-edits", "accept_edits", "acceptedits":
		return "accept-edits"
	case "yolo", "bypass", "bypasspermissions", "dangerously-skip-permissions", "dangerously_skip_permissions", "full":
		return "yolo"
	default:
		return ""
	}
}

func normalizePiQueueMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "one-at-a-time":
		return "one-at-a-time"
	case "all":
		return "all"
	default:
		return ""
	}
}

func containsStringIgnoreCase(items []string, target string) bool {
	for _, it := range items {
		if strings.EqualFold(strings.TrimSpace(it), target) {
			return true
		}
	}
	return false
}
