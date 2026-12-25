package external

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有 Pi 动态配置项水合与热切换实现
// ==============================

var piAllThinkingLevels = []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"}

// ConfigOptions 返回 Pi 模型与运行时选项的深拷贝；队列策略由宿主管理。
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
			if s.isDone() {
				return nil, fmt.Errorf("%w: pi session is closed", contracts.ErrPreconditionFailed)
			}
			if ctx != nil && ctx.Err() != nil {
				return nil, fmt.Errorf("pi set_model: %w", err)
			}
			if isInvalidConfigParamError(err) {
				return nil, fmt.Errorf("%w: pi set_model: %v", contracts.ErrInvalidArgument, err)
			}
			return nil, fmt.Errorf("%w: pi set_model: %v", contracts.ErrModelSwitchRequiresRestart, err)
		}
		if !resp.Success {
			if isInvalidConfigParamMessage(resp.Error) {
				return nil, fmt.Errorf("%w: pi set_model rejected: %s", contracts.ErrInvalidArgument, resp.Error)
			}
			return nil, fmt.Errorf("%w: pi set_model rejected: %s", contracts.ErrModelSwitchRequiresRestart, resp.Error)
		}

		s.applySelectedModelResponse(resp.Data, provider, modelID)

		// 切模型后立即补查该模型支持的思考深度档位与最新上下文窗口上限。
		refreshCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = s.refreshThinkingAndState(refreshCtx)
		cancel()
		if err != nil {
			return nil, err
		}

	case "thought_level", "effort", "thinking", "reasoning_effort":
		normalized := normalizePiThinkingLevel(val)
		if normalized == "" {
			return nil, fmt.Errorf("%w: invalid thinking level %q", contracts.ErrInvalidArgument, value)
		}
		s.stateMu.Lock()
		allowedLevels := append([]string(nil), s.availableThinkingLevels...)
		s.stateMu.Unlock()
		if len(allowedLevels) > 0 && !utility.ContainsTrimmedFold(allowedLevels, normalized) {
			return nil, fmt.Errorf("%w: thinking level %q is not supported by active model (supported: %s)", contracts.ErrInvalidArgument, normalized, strings.Join(allowedLevels, ", "))
		}

		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:  "set_thinking_level",
			Level: normalized,
		})
		if err != nil {
			if s.isDone() {
				return nil, fmt.Errorf("%w: pi session is closed", contracts.ErrPreconditionFailed)
			}
			if ctx != nil && ctx.Err() != nil {
				return nil, fmt.Errorf("pi set_thinking_level: %w", err)
			}
			if isInvalidConfigParamError(err) {
				return nil, fmt.Errorf("%w: pi set_thinking_level: %v", contracts.ErrInvalidArgument, err)
			}
			return nil, fmt.Errorf("%w: pi set_thinking_level: %v", contracts.ErrEffortSwitchRequiresRestart, err)
		}
		if !resp.Success {
			if isInvalidConfigParamMessage(resp.Error) {
				return nil, fmt.Errorf("%w: pi set_thinking_level rejected: %s", contracts.ErrInvalidArgument, resp.Error)
			}
			return nil, fmt.Errorf("%w: pi set_thinking_level rejected: %s", contracts.ErrEffortSwitchRequiresRestart, resp.Error)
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
		if lvls, ok := parsePiThinkingLevelsWithPresence(lvlResp.Data); ok {
			s.stateMu.Lock()
			s.availableThinkingLevels = lvls
			s.recordActiveModelThinkingLevelsLocked(lvls)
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

	// Open 返回后由会话创建方读取完整 ConfigOptions；早到的桥接事件只更新状态。
	s.stateMu.Lock()
	s.configReady = true
	s.stateMu.Unlock()
}

// emitConfigOptions 在初始化完成后才广播，避免启动期不完整选项排队覆盖完整目录。
func (s *piSession) emitConfigOptions() {
	s.stateMu.Lock()
	if !s.configReady {
		s.stateMu.Unlock()
		return
	}
	opts := s.buildConfigOptionsLocked()
	turnID := s.activeTurnID
	s.stateMu.Unlock()
	s.emit(contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventConfigOptionsUpdated,
		TurnID:        turnID,
		ConfigOptions: opts,
	})
}

// ensureAutoCompaction 仅在运行时未确认开启时写入，并以 Pi 回读结果为准。
func (s *piSession) ensureAutoCompaction(ctx context.Context, state piRPCResponse) error {
	enabled := func(resp piRPCResponse) bool {
		var data struct {
			Enabled bool `json:"autoCompactionEnabled"`
		}
		return resp.Success && json.Unmarshal(resp.Data, &data) == nil && data.Enabled
	}
	if enabled(state) {
		return nil
	}
	on := true
	resp, err := s.sendCommand(ctx, piRPCRequest{Type: "set_auto_compaction", Enabled: &on})
	if err != nil {
		return fmt.Errorf("pi set_auto_compaction: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi set_auto_compaction rejected: %s", resp.Error)
	}
	state, err = s.sendCommand(ctx, piRPCRequest{Type: "get_state"})
	if err != nil {
		return fmt.Errorf("pi verify auto compaction: %w", err)
	}
	if !enabled(state) {
		return fmt.Errorf("pi did not confirm auto compaction enabled")
	}
	return nil
}

func (s *piSession) refreshThinkingAndState(ctx context.Context) error {
	state, err := s.sendCommand(ctx, piRPCRequest{Type: "get_state"})
	if err != nil {
		return fmt.Errorf("pi get_state after set_model: %w", err)
	}
	if err := s.ensureAutoCompaction(ctx, state); err != nil {
		return err
	}
	if lvlResp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_available_thinking_levels"}); err == nil && lvlResp.Success && len(lvlResp.Data) > 0 {
		if lvls, ok := parsePiThinkingLevelsWithPresence(lvlResp.Data); ok {
			s.stateMu.Lock()
			s.availableThinkingLevels = lvls
			s.recordActiveModelThinkingLevelsLocked(lvls)
			s.stateMu.Unlock()
		}
	}
	return nil
}

func piModelCacheKey(provider, modelID string) string {
	return strings.ToLower(strings.TrimSpace(formatPiCompositeModel(provider, modelID)))
}

func (s *piSession) recordActiveModelThinkingLevelsLocked(levels []string) {
	key := piModelCacheKey(s.modelProvider, s.modelID)
	if key == "" {
		return
	}
	if s.modelThinkingLevels == nil {
		s.modelThinkingLevels = make(map[string][]string)
	}
	copied := make([]string, len(levels))
	copy(copied, levels)
	s.modelThinkingLevels[key] = copied
}

// derivePiModelThinkingLevels 根据 Pi `get_available_models` 返回的原生 `thinkingLevelMap`
// 静态推导模型支持的思考深度档位；仅当模型显式声明 `thinkingLevelMap` 时返回 ok=true，
// 其余模型留交运行时 `get_available_thinking_levels` 探测。
func derivePiModelThinkingLevels(entry piModelEntry) ([]string, bool) {
	if len(entry.ThinkingLevelMap) == 0 {
		return nil, false
	}
	normMap := make(map[string]*string, len(entry.ThinkingLevelMap))
	for rawKey, mapped := range entry.ThinkingLevelMap {
		if norm := normalizePiThinkingLevel(rawKey); norm != "" {
			normMap[norm] = mapped
		}
	}
	if len(normMap) == 0 {
		return nil, false
	}
	levels := make([]string, 0, len(piAllThinkingLevels))
	for _, lvl := range piAllThinkingLevels {
		if mapped, declared := normMap[lvl]; declared {
			if mapped == nil || strings.TrimSpace(*mapped) == "" {
				continue
			}
		}
		levels = append(levels, lvl)
	}
	return levels, true
}

// probePerModelThinkingLevels 在 Pi 预热阶段探测未自带 thinkingLevelMap 的候选模型真实支持档位，
// 完成后恢复初始激活模型快照，确保预热结果既准确又不改变默认选中模型。
func (s *piSession) probePerModelThinkingLevels(ctx context.Context, priorityModel string) {
	s.stateMu.Lock()
	origProvider := s.modelProvider
	origModelID := s.modelID
	origThinkingLevel := s.thinkingLevel
	origAvailableLevels := append([]string(nil), s.availableThinkingLevels...)
	origContextWindow := s.contextWindowMax
	models := append([]piModelEntry(nil), s.availableModels...)
	existingProbed := make(map[string]struct{}, len(s.modelThinkingLevels))
	for k := range s.modelThinkingLevels {
		existingProbed[k] = struct{}{}
	}
	s.stateMu.Unlock()

	if len(models) == 0 {
		return
	}

	activeKey := piModelCacheKey(origProvider, origModelID)
	priorityKey := strings.ToLower(strings.TrimSpace(priorityModel))
	candidates := make([]piModelEntry, 0, len(models))
	var prioritized []piModelEntry
	for _, entry := range models {
		key := piModelCacheKey(entry.Provider, entry.ID)
		if key == "" || key == activeKey {
			continue
		}
		if _, already := existingProbed[key]; already {
			continue
		}
		isPriority := priorityKey != "" && (key == priorityKey || strings.EqualFold(strings.TrimSpace(entry.ID), priorityKey))
		if !isPriority {
			if _, ok := derivePiModelThinkingLevels(entry); ok {
				continue
			}
		}
		if isPriority {
			prioritized = append(prioritized, entry)
		} else {
			candidates = append(candidates, entry)
		}
	}
	if len(prioritized) > 0 {
		candidates = append(prioritized, candidates...)
	}
	if len(candidates) == 0 {
		return
	}

	parentCtx := ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	deadline := time.Now().Add(4 * time.Second)
	probed := 0
	for _, entry := range candidates {
		if probed >= maxWarmupModelEffortProbeCount || parentCtx.Err() != nil {
			break
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		callTimeout := 1200 * time.Millisecond
		if remaining < callTimeout {
			callTimeout = remaining
		}
		prov := strings.TrimSpace(entry.Provider)
		mid := strings.TrimSpace(entry.ID)
		if prov == "" || mid == "" {
			continue
		}

		setCtx, setCancel := context.WithTimeout(parentCtx, callTimeout)
		setResp, err := s.sendCommand(setCtx, piRPCRequest{
			Type:     "set_model",
			Provider: prov,
			ModelID:  mid,
		})
		setCancel()
		probed++
		if err != nil || !setResp.Success {
			continue
		}

		rem := time.Until(deadline)
		if rem <= 0 || parentCtx.Err() != nil {
			break
		}
		lvlTimeout := 1200 * time.Millisecond
		if rem < lvlTimeout {
			lvlTimeout = rem
		}
		lvlCtx, lvlCancel := context.WithTimeout(parentCtx, lvlTimeout)
		lvlResp, lvlErr := s.sendCommand(lvlCtx, piRPCRequest{Type: "get_available_thinking_levels"})
		lvlCancel()
		if lvlErr == nil && lvlResp.Success && len(lvlResp.Data) > 0 {
			if lvls, ok := parsePiThinkingLevelsWithPresence(lvlResp.Data); ok {
				key := piModelCacheKey(prov, mid)
				copied := make([]string, len(lvls))
				copy(copied, lvls)
				s.stateMu.Lock()
				if s.modelThinkingLevels == nil {
					s.modelThinkingLevels = make(map[string][]string)
				}
				s.modelThinkingLevels[key] = copied
				s.stateMu.Unlock()
			}
		}
	}

	s.stateMu.Lock()
	s.modelProvider = origProvider
	s.modelID = origModelID
	s.thinkingLevel = origThinkingLevel
	s.availableThinkingLevels = origAvailableLevels
	s.contextWindowMax = origContextWindow
	s.stateMu.Unlock()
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
	loc := s.locale
	if strings.TrimSpace(loc) == "" {
		loc = i18n.LocaleZhCN
	}
	return s.buildConfigOptionsLockedForLocale(loc)
}

func (s *piSession) buildConfigOptionsLockedForLocale(locale string) []*corev1.SessionConfigOption {
	loc := i18n.ResolveLocale(locale)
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
		choice := &corev1.SessionConfigChoice{
			Value: val,
			Label: label,
			Group: strings.TrimSpace(entry.Provider),
		}
		key := strings.ToLower(val)
		if probedLvls, ok := s.modelThinkingLevels[key]; ok {
			choice.EffortChoices = buildPiThinkingChoices(probedLvls, loc)
			choice.EffortProbed = true
		} else if currentModel != "" && strings.EqualFold(val, currentModel) && len(s.availableThinkingLevels) > 0 {
			choice.EffortChoices = buildPiThinkingChoices(s.availableThinkingLevels, loc)
			choice.EffortProbed = true
		} else if derivedLvls, ok := derivePiModelThinkingLevels(entry); ok {
			choice.EffortChoices = buildPiThinkingChoices(derivedLvls, loc)
			choice.EffortProbed = true
		}
		modelChoices = append(modelChoices, choice)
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
			choice := &corev1.SessionConfigChoice{
				Value: currentModel,
				Label: label,
				Group: strings.TrimSpace(s.modelProvider),
			}
			if probedLvls, ok := s.modelThinkingLevels[strings.ToLower(currentModel)]; ok {
				choice.EffortChoices = buildPiThinkingChoices(probedLvls, loc)
				choice.EffortProbed = true
			} else if len(s.availableThinkingLevels) > 0 {
				choice.EffortChoices = buildPiThinkingChoices(s.availableThinkingLevels, loc)
				choice.EffortProbed = true
			}
			modelChoices = append([]*corev1.SessionConfigChoice{choice}, modelChoices...)
		}
	}
	if len(modelChoices) > 0 {
		if currentModel == "" {
			currentModel = modelChoices[0].GetValue()
		}
		out = append(out, &corev1.SessionConfigOption{
			Id:           "model",
			Name:         i18n.T(loc, "config_options.model", nil),
			Category:     "model",
			Kind:         "select",
			CurrentValue: currentModel,
			Choices:      modelChoices,
		})
	}

	// 2. thought_level（完整保留真实 7 档，不做折叠；若当前模型显式探测无档位则诚实省略）
	activeProbedEmpty := false
	if currentModel != "" {
		if probedLvls, ok := s.modelThinkingLevels[strings.ToLower(currentModel)]; ok && len(probedLvls) == 0 {
			activeProbedEmpty = true
		}
	}
	levels := s.availableThinkingLevels
	if len(levels) == 0 && !activeProbedEmpty && s.thinkingLevel != "" {
		levels = piAllThinkingLevels
	}
	if !activeProbedEmpty && (len(levels) > 0 || s.thinkingLevel != "") {
		effortChoices := buildPiThinkingChoices(levels, loc)
		curLevel := normalizePiThinkingLevel(s.thinkingLevel)
		if curLevel != "" {
			hasCur := false
			for _, c := range effortChoices {
				if c.GetValue() == curLevel {
					hasCur = true
					break
				}
			}
			if !hasCur {
				effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
					Value: curLevel,
					Label: formatPiThinkingLevelLabelLocalized(curLevel, loc),
				})
			}
		} else if len(effortChoices) > 0 {
			curLevel = effortChoices[0].GetValue()
		}
		if len(effortChoices) > 0 {
			out = append(out, &corev1.SessionConfigOption{
				Id:           "thought_level",
				Name:         i18n.T(loc, "config_options.thought_level", nil),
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
			{Value: "plan", Label: i18n.T(loc, "config_options.pi_mode_plan", nil), Description: i18n.T(loc, "config_options.pi_mode_plan_desc", nil)},
			{Value: "default", Label: i18n.T(loc, "config_options.pi_mode_default", nil), Description: i18n.T(loc, "config_options.pi_mode_default_desc", nil)},
			{Value: "accept-edits", Label: i18n.T(loc, "config_options.pi_mode_accept_edits", nil), Description: i18n.T(loc, "config_options.pi_mode_accept_edits_desc", nil)},
			{Value: "yolo", Label: i18n.T(loc, "config_options.pi_mode_yolo", nil), Description: i18n.T(loc, "config_options.pi_mode_yolo_desc", nil)},
		}
	} else {
		if curMode != "plan" {
			curMode = "yolo"
		}
		modeChoices = []*corev1.SessionConfigChoice{
			{Value: "plan", Label: i18n.T(loc, "config_options.pi_mode_plan", nil), Description: i18n.T(loc, "config_options.pi_mode_plan_restart_desc", nil)},
			{Value: "yolo", Label: i18n.T(loc, "config_options.pi_mode_yolo", nil), Description: i18n.T(loc, "config_options.pi_mode_yolo_restart_desc", nil)},
		}
	}
	out = append(out, &corev1.SessionConfigOption{
		Id:           "mode",
		Name:         i18n.T(loc, "config_options.permission_mode", nil),
		Description:  i18n.T(loc, "config_options.pi_mode_desc", nil),
		Category:     "mode",
		Kind:         "select",
		CurrentValue: curMode,
		Choices:      modeChoices,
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

func buildPiThinkingChoices(levels []string, locale string) []*corev1.SessionConfigChoice {
	if len(levels) == 0 {
		return nil
	}
	seenLvls := make(map[string]struct{}, len(levels))
	effortChoices := make([]*corev1.SessionConfigChoice, 0, len(levels))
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
			Label: formatPiThinkingLevelLabelLocalized(lvl, locale),
		})
	}
	return effortChoices
}

func parsePiThinkingLevels(raw json.RawMessage) []string {
	lvls, _ := parsePiThinkingLevelsWithPresence(raw)
	if len(lvls) == 0 {
		return nil
	}
	return lvls
}

func parsePiThinkingLevelsWithPresence(raw json.RawMessage) ([]string, bool) {
	var wrapper struct {
		Levels []string `json:"levels"`
	}
	if err := json.Unmarshal(raw, &wrapper); err == nil && wrapper.Levels != nil {
		return wrapper.Levels, true
	}
	var direct []string
	if err := json.Unmarshal(raw, &direct); err == nil && direct != nil {
		return direct, true
	}
	return nil, false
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
	return formatPiThinkingLevelLabelLocalized(level, i18n.LocaleZhCN)
}

func formatPiThinkingLevelLabelLocalized(level, locale string) string {
	loc := i18n.ResolveLocale(locale)
	switch level {
	case "off":
		return i18n.T(loc, "config_options.pi_thought_off", nil)
	case "minimal":
		return i18n.T(loc, "config_options.pi_thought_minimal", nil)
	case "low":
		return i18n.T(loc, "config_options.pi_thought_low", nil)
	case "medium":
		return i18n.T(loc, "config_options.pi_thought_medium", nil)
	case "high":
		return i18n.T(loc, "config_options.pi_thought_high", nil)
	case "xhigh":
		return i18n.T(loc, "config_options.pi_thought_xhigh", nil)
	case "max":
		return i18n.T(loc, "config_options.pi_thought_max", nil)
	default:
		if level == "" {
			return ""
		}
		return strings.ToUpper(level[:1]) + level[1:]
	}
}

func normalizePiPermissionMode(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if contracts.IsYOLOPermissionMode(v) {
		return "yolo"
	}
	switch v {
	case "":
		return ""
	case "plan":
		return "plan"
	case "default", "ask":
		return "default"
	case "accept-edits", "accept_edits", "acceptedits":
		return "accept-edits"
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
