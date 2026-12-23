package contracts

import (
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 权限模式与 YOLO 约定辅助函数
// ==============================

const (
	// DefaultPermissionModeOptionID 是未由底层引擎声明自定义 ID 时的默认权限模式配置项标识。
	DefaultPermissionModeOptionID = "mode"
	// DefaultYOLOModeValue 是全自动免审批（YOLO）权限模式的统一标准值。
	DefaultYOLOModeValue = "yolo"
	// DefaultPermissionModeDefaultValue 是默认交互审批权限模式的标准值。
	DefaultPermissionModeDefaultValue = "default"
	// DefaultModeSwitchResumePrompt 是轮次内安全边界重启至新权限模式后自动下发的续跑指令。
	DefaultModeSwitchResumePrompt = "继续上述未完成的工作流程"
)

// IsYOLOPermissionMode 判断权限模式取值是否表示全自动免审批（YOLO / bypass）模式。
func IsYOLOPermissionMode(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "yolo", "bypass", "bypass-permissions", "bypass_permissions", "bypasspermissions", "dangerously-skip-permissions", "dangerously_skip_permissions", "full":
		return true
	default:
		return false
	}
}

// IsPermissionModeOption 判断指定配置项或其 ID 是否代表会话权限模式选择器。
func IsPermissionModeOption(opt *corev1.SessionConfigOption, optionID string) bool {
	if opt != nil && strings.EqualFold(strings.TrimSpace(opt.GetCategory()), "mode") {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(optionID)) {
	case "mode", "permission_mode", "permission-mode":
		return true
	default:
		return false
	}
}

// ExtractPermissionModeFromConfigOptions 从会话配置项快照中提取当前权限模式取值。
func ExtractPermissionModeFromConfigOptions(opts []*corev1.SessionConfigOption) string {
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if IsPermissionModeOption(opt, opt.GetId()) {
			if val := strings.TrimSpace(opt.GetCurrentValue()); val != "" {
				return val
			}
		}
	}
	return ""
}

// ExtractPermissionModeFromHarnessOptions 从 HarnessOptions 映射中解析显式指定的权限模式。
// 按 `mode` -> `permission_mode` -> `permission-mode` -> `dangerously_skip_permissions` / `dangerously-skip-permissions`
// 的优先级提取（键名大小写不敏感）；未显式指定或均为空时返回 ("", false)。
func ExtractPermissionModeFromHarnessOptions(opts map[string]string) (string, bool) {
	if len(opts) == 0 {
		return "", false
	}
	lookup := func(keys ...string) string {
		for _, k := range keys {
			if v := strings.TrimSpace(opts[k]); v != "" {
				return v
			}
		}
		for _, target := range keys {
			for k, v := range opts {
				if strings.EqualFold(strings.TrimSpace(k), target) {
					if trimmed := strings.TrimSpace(v); trimmed != "" {
						return trimmed
					}
				}
			}
		}
		return ""
	}

	if val := lookup("mode", "permission_mode", "permission-mode"); val != "" {
		return val, true
	}
	if rawSkip := lookup("dangerously_skip_permissions", "dangerously-skip-permissions"); rawSkip != "" {
		switch strings.ToLower(rawSkip) {
		case "1", "true", "yes", "on":
			return DefaultYOLOModeValue, true
		case "0", "false", "no", "off":
			return DefaultPermissionModeDefaultValue, true
		}
	}
	return "", false
}

// HarnessOptionsForPermissionMode 将权限模式值标准化为传递给外部 Harness 的启动参数映射。
func HarnessOptionsForPermissionMode(mode string) map[string]string {
	trimmed := strings.TrimSpace(mode)
	if trimmed == "" {
		return nil
	}
	out := map[string]string{
		"mode":            trimmed,
		"permission_mode": trimmed,
	}
	if IsYOLOPermissionMode(trimmed) {
		out["dangerously_skip_permissions"] = "true"
	} else {
		out["dangerously_skip_permissions"] = "false"
	}
	return out
}

// ModeSwitchResumePrompt 按目标 locale 返回轮次内安全边界重启至新权限模式后自动下发的续跑指令。
func ModeSwitchResumePrompt(locale string) string {
	if isChineseLocale(locale) {
		return DefaultModeSwitchResumePrompt
	}
	return "Continue the unfinished workflow above"
}

// EnsureYOLOPermissionModeOption 确保会话配置项中存在权限模式选项且提供 YOLO 切换项，
// 若 preferredMode 非空则同步更新其当前值并返回深拷贝切片（保持向后兼容的中文默认文案）。
func EnsureYOLOPermissionModeOption(opts []*corev1.SessionConfigOption, preferredMode string) []*corev1.SessionConfigOption {
	return EnsureYOLOPermissionModeOptionLocalized(opts, preferredMode, "zh-CN")
}

// EnsureYOLOPermissionModeOptionLocalized 按目标 locale 确保会话配置项中存在权限模式选项且提供 YOLO 切换项，
// 若 preferredMode 非空则同步更新其当前值并返回深拷贝切片。
func EnsureYOLOPermissionModeOptionLocalized(opts []*corev1.SessionConfigOption, preferredMode, locale string) []*corev1.SessionConfigOption {
	cloned := CloneSessionConfigOptions(opts)
	preferred := strings.TrimSpace(preferredMode)

	optName := "Permission Mode"
	optDesc := "Control approval policy for file edits and command execution"
	defaultLabel := "Default (Ask on Demand)"
	defaultDesc := "Ask for confirmation before editing files or running risky commands"
	yoloLabel := "Full Permissions"
	yoloDesc := "Skip routine tool approvals and run edits and commands automatically"
	if isChineseLocale(locale) {
		optName = "权限模式"
		optDesc = "控制文件修改与命令执行的审批策略"
		defaultLabel = "默认（按需确认）"
		defaultDesc = "修改文件或执行高风险命令前征求确认"
		yoloLabel = "完全权限"
		yoloDesc = "跳过常规工具审批，全程自动执行编辑与命令"
	}

	var modeOpt *corev1.SessionConfigOption
	for _, opt := range cloned {
		if opt != nil && IsPermissionModeOption(opt, opt.GetId()) {
			modeOpt = opt
			break
		}
	}

	if modeOpt == nil {
		currentVal := DefaultPermissionModeDefaultValue
		if preferred != "" {
			currentVal = preferred
		}
		modeOpt = &corev1.SessionConfigOption{
			Id:           DefaultPermissionModeOptionID,
			Name:         optName,
			Description:  optDesc,
			Category:     "mode",
			Kind:         "select",
			CurrentValue: currentVal,
			Choices: []*corev1.SessionConfigChoice{
				{
					Value:       DefaultPermissionModeDefaultValue,
					Label:       defaultLabel,
					Description: defaultDesc,
				},
				{
					Value:       DefaultYOLOModeValue,
					Label:       yoloLabel,
					Description: yoloDesc,
				},
			},
		}
		cloned = append(cloned, modeOpt)
	}

	// 确保选项列表中存在至少一个 YOLO / bypass 选项。
	yoloChoiceVal := ""
	for _, choice := range modeOpt.GetChoices() {
		if choice != nil && IsYOLOPermissionMode(choice.GetValue()) {
			yoloChoiceVal = choice.GetValue()
			break
		}
	}
	if yoloChoiceVal == "" {
		yoloChoiceVal = DefaultYOLOModeValue
		modeOpt.Choices = append(modeOpt.Choices, &corev1.SessionConfigChoice{
			Value:       DefaultYOLOModeValue,
			Label:       yoloLabel,
			Description: yoloDesc,
		})
	}

	if preferred != "" {
		if IsYOLOPermissionMode(preferred) {
			modeOpt.CurrentValue = yoloChoiceVal
		} else {
			matched := false
			for _, choice := range modeOpt.GetChoices() {
				if choice != nil && strings.EqualFold(strings.TrimSpace(choice.GetValue()), preferred) {
					modeOpt.CurrentValue = choice.GetValue()
					matched = true
					break
				}
			}
			if !matched {
				modeOpt.CurrentValue = preferred
			}
		}
	}

	return cloned
}

func isChineseLocale(raw string) bool {
	s := strings.TrimSpace(raw)
	if idx := strings.IndexAny(s, ".@"); idx >= 0 {
		s = s[:idx]
	}
	s = strings.ToLower(strings.TrimSpace(strings.ReplaceAll(s, "_", "-")))
	return s == "zh" || strings.HasPrefix(s, "zh-")
}
