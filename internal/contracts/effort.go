package contracts

import (
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 思考深度（Effort）配置项约定辅助函数
// ==============================

const (
	// DefaultEffortOptionID 是未由底层引擎声明自定义 ID 时的默认思考深度配置项标识。
	DefaultEffortOptionID = "thought_level"
)

// IsEffortOption 判断指定配置项或其 ID 是否代表模型思考深度（Effort）选择器。
func IsEffortOption(opt *corev1.SessionConfigOption, optionID string) bool {
	if opt != nil {
		switch strings.ToLower(strings.TrimSpace(opt.GetCategory())) {
		case "thought_level", "effort", "thinking", "reasoning_effort":
			return true
		}
	}
	switch strings.ToLower(strings.TrimSpace(optionID)) {
	case "thought_level", "effort", "thinking", "reasoning_effort":
		return true
	default:
		return false
	}
}

// ExtractEffortFromConfigOptions 从会话配置项快照中提取当前思考深度（Effort）取值。
func ExtractEffortFromConfigOptions(opts []*corev1.SessionConfigOption) string {
	for _, opt := range opts {
		if opt == nil || opt.GetKind() == "boolean" {
			continue
		}
		if IsEffortOption(opt, opt.GetId()) {
			if val := strings.TrimSpace(opt.GetCurrentValue()); val != "" {
				return val
			}
		}
	}
	return ""
}

// ExtractEffortFromHarnessOptions 从 HarnessOptions 映射中按优先级提取显式指定的思考深度。
// 按 `thought_level` -> `effort` -> `reasoning_effort` -> `thinking`（大小写不敏感）顺序解析。
func ExtractEffortFromHarnessOptions(opts map[string]string) (string, bool) {
	if len(opts) == 0 {
		return "", false
	}
	keys := []string{"thought_level", "effort", "reasoning_effort", "thinking"}
	for _, k := range keys {
		if v := strings.TrimSpace(opts[k]); v != "" {
			return v, true
		}
	}
	for _, target := range keys {
		for k, v := range opts {
			if strings.EqualFold(strings.TrimSpace(k), target) {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					return trimmed, true
				}
			}
		}
	}
	return "", false
}

// HarnessOptionsForEffort 将思考深度值标准化为跨引擎兼容的启动参数映射（同时写入 effort 与 thought_level）。
func HarnessOptionsForEffort(effort string) map[string]string {
	trimmed := strings.TrimSpace(effort)
	if trimmed == "" {
		return nil
	}
	return map[string]string{
		"effort":        trimmed,
		"thought_level": trimmed,
	}
}

// HasExplicitEmptyChoice 判断候选项切片中是否显式声明了空字符串值且带非空标签的合法选项
// （例如 DeepSeek Harness ACP 的 `{ value: "", name: "Provider default" }`）。
func HasExplicitEmptyChoice(choices []*corev1.SessionConfigChoice) bool {
	for _, choice := range choices {
		if choice != nil && strings.TrimSpace(choice.GetValue()) == "" && strings.TrimSpace(choice.GetLabel()) != "" {
			return true
		}
	}
	return false
}

// EffortChoiceMatches 判断候选项切片是否为空或包含与 target 大小写不敏感匹配的选项，并返回规范值。
// 当 target 为空字符串时，仅在 choices 显式声明了合法空值候选项（如 "Provider default"）时才放行匹配。
func EffortChoiceMatches(choices []*corev1.SessionConfigChoice, target string) (string, bool) {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		if HasExplicitEmptyChoice(choices) {
			return "", true
		}
		return "", false
	}
	if len(choices) == 0 {
		return trimmed, true
	}
	for _, choice := range choices {
		if choice != nil && strings.EqualFold(strings.TrimSpace(choice.GetValue()), trimmed) {
			return choice.GetValue(), true
		}
	}
	return "", false
}

// EnsureEffortOption 更新会话配置项快照中思考深度选项的当前值（返回深拷贝）。
// 若快照中尚未包含思考深度选项且 preferredEffort 非空，则追加一条最小持久化选项以便休眠唤醒与重建透传；
// 若快照中既有思考深度选项显式声明了合法空值候选项且 preferredEffort 为空，则将其当前值写回 `""`。
func EnsureEffortOption(opts []*corev1.SessionConfigOption, optionID, preferredEffort string) []*corev1.SessionConfigOption {
	cloned := CloneSessionConfigOptions(opts)
	preferred := strings.TrimSpace(preferredEffort)

	var effortOpt *corev1.SessionConfigOption
	for _, opt := range cloned {
		if opt != nil && opt.GetKind() != "boolean" && IsEffortOption(opt, opt.GetId()) {
			effortOpt = opt
			break
		}
	}

	if preferred == "" {
		if effortOpt != nil && HasExplicitEmptyChoice(effortOpt.GetChoices()) {
			effortOpt.CurrentValue = ""
		}
		return cloned
	}

	if effortOpt == nil {
		id := strings.TrimSpace(optionID)
		if id == "" {
			id = DefaultEffortOptionID
		}
		effortOpt = &corev1.SessionConfigOption{
			Id:           id,
			Name:         "思考深度",
			Category:     DefaultEffortOptionID,
			Kind:         "select",
			CurrentValue: preferred,
		}
		return append(cloned, effortOpt)
	}

	if canonical, ok := EffortChoiceMatches(effortOpt.GetChoices(), preferred); ok {
		effortOpt.CurrentValue = canonical
	} else if len(effortOpt.GetChoices()) == 0 {
		effortOpt.CurrentValue = preferred
	}
	return cloned
}

// ApplySavedEffortToLiveConfigOptions 在新拉起的实时配置项上对齐已持久化的思考深度：
//   - 若实时配置包含思考深度选项且候选列表接受 savedEffort，则对齐当前值；
//   - 若实时配置明确裁剪了不支持的档位，则尊重引擎权威列表不强行覆写；
//   - 若实时配置完全缺失思考深度选项且 preserveWhenAbsent 为 true，则补充持久化选项。
func ApplySavedEffortToLiveConfigOptions(
	liveOpts []*corev1.SessionConfigOption,
	optionID string,
	savedEffort string,
	preserveWhenAbsent bool,
) []*corev1.SessionConfigOption {
	cloned := CloneSessionConfigOptions(liveOpts)
	trimmed := strings.TrimSpace(savedEffort)
	if trimmed == "" {
		return cloned
	}
	for _, opt := range cloned {
		if opt == nil || opt.GetKind() == "boolean" || !IsEffortOption(opt, opt.GetId()) {
			continue
		}
		if canonical, ok := EffortChoiceMatches(opt.GetChoices(), trimmed); ok {
			opt.CurrentValue = canonical
		}
		return cloned
	}
	if preserveWhenAbsent {
		return EnsureEffortOption(cloned, optionID, trimmed)
	}
	return cloned
}
