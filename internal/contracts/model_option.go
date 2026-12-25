package contracts

import (
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 模型（Model）配置项约定辅助函数
// ==============================

const (
	// DefaultModelOptionID 是未由底层引擎声明自定义 ID 时的默认模型配置项标识。
	DefaultModelOptionID = "model"
)

// IsModelOption 判断指定配置项或其 ID 是否代表会话模型选择器。
func IsModelOption(opt *corev1.SessionConfigOption, optionID string) bool {
	if opt != nil && strings.EqualFold(strings.TrimSpace(opt.GetCategory()), "model") {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(optionID), "model")
}

// ExtractModelFromConfigOptions 从会话配置项快照中提取当前选中的模型取值。
func ExtractModelFromConfigOptions(opts []*corev1.SessionConfigOption) string {
	for _, opt := range opts {
		if opt == nil || opt.GetKind() == "boolean" {
			continue
		}
		if IsModelOption(opt, opt.GetId()) {
			if val := strings.TrimSpace(opt.GetCurrentValue()); val != "" {
				return val
			}
		}
	}
	return ""
}

// ModelChoiceMatches 判断模型候选项切片是否为空或包含与 target 匹配的选项，并返回规范值。
func ModelChoiceMatches(choices []*corev1.SessionConfigChoice, target string) (string, bool) {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return "", false
	}
	if len(choices) == 0 {
		return trimmed, true
	}
	for _, choice := range choices {
		if choice != nil && strings.TrimSpace(choice.GetValue()) == trimmed {
			return choice.GetValue(), true
		}
	}
	for _, choice := range choices {
		if choice != nil && strings.EqualFold(strings.TrimSpace(choice.GetValue()), trimmed) {
			return choice.GetValue(), true
		}
	}
	return "", false
}

// EnsureModelOption 更新会话配置项快照中模型选项的当前值（返回深拷贝）。
// 若快照中尚未包含模型选项且 targetModel 非空，则追加一条最小持久化选项以便重建透传。
func EnsureModelOption(opts []*corev1.SessionConfigOption, optionID, targetModel string) []*corev1.SessionConfigOption {
	cloned := CloneSessionConfigOptions(opts)
	preferred := strings.TrimSpace(targetModel)
	if preferred == "" {
		return cloned
	}

	var modelOpt *corev1.SessionConfigOption
	for _, opt := range cloned {
		if opt != nil && opt.GetKind() != "boolean" && IsModelOption(opt, opt.GetId()) {
			modelOpt = opt
			break
		}
	}

	if modelOpt == nil {
		id := strings.TrimSpace(optionID)
		if id == "" {
			id = DefaultModelOptionID
		}
		modelOpt = &corev1.SessionConfigOption{
			Id:           id,
			Name:         "模型",
			Category:     DefaultModelOptionID,
			Kind:         "select",
			CurrentValue: preferred,
		}
		return append(cloned, modelOpt)
	}

	if canonical, ok := ModelChoiceMatches(modelOpt.GetChoices(), preferred); ok {
		modelOpt.CurrentValue = canonical
	} else if len(modelOpt.GetChoices()) == 0 {
		modelOpt.CurrentValue = preferred
	}
	return cloned
}

// ApplySavedModelToLiveConfigOptions 在新拉起的实时配置项上对齐已持久化的模型取值：
//   - 若实时配置包含模型选项且候选列表接受 savedModel，则对齐当前值；
//   - 若实时配置明确不包含该模型（如远端下线），则尊重引擎权威列表不强行覆写；
//   - 若实时配置缺失模型选项且 preserveWhenAbsent 为 true，则补充持久化选项。
func ApplySavedModelToLiveConfigOptions(
	liveOpts []*corev1.SessionConfigOption,
	optionID string,
	savedModel string,
	preserveWhenAbsent bool,
) []*corev1.SessionConfigOption {
	cloned := CloneSessionConfigOptions(liveOpts)
	trimmed := strings.TrimSpace(savedModel)
	if trimmed == "" {
		return cloned
	}
	for _, opt := range cloned {
		if opt == nil || opt.GetKind() == "boolean" || !IsModelOption(opt, opt.GetId()) {
			continue
		}
		if canonical, ok := ModelChoiceMatches(opt.GetChoices(), trimmed); ok {
			opt.CurrentValue = canonical
		}
		return cloned
	}
	if preserveWhenAbsent {
		return EnsureModelOption(cloned, optionID, trimmed)
	}
	return cloned
}
