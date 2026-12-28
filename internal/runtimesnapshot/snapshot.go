package runtimesnapshot

import (
	"strings"
	"unicode"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出运行态快照归一化与复制函数
// ==============================

// NormalizeSubagentModel 归一化子代理模型标识，过滤无具体指向的继承或合成占位词。
func NormalizeSubagentModel(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	switch strings.ToLower(trimmed) {
	case "inherit", "default", "auto", "<synthetic>", "synthetic", "none", "null":
		return ""
	default:
		return trimmed
	}
}

// SelectAuthoritativeSubagentModel 在旧值 prevModel 与新值 nextModel 间择优保留权威子代理模型：
//   - 空值或 inherit/default/auto/<synthetic> 不冲空已有模型；
//   - 已捕获规范运行时模型 ID（如 gemini-4-carbon-high、claude-haiku-4-5-20251001）时，
//     不被短别名或含空格展示名（如 pro、haiku、Gemini Carbon (High)）反向降级；
//   - 其余有效新模型正常升级覆写。
func SelectAuthoritativeSubagentModel(prevModel, nextModel string) string {
	prev := NormalizeSubagentModel(prevModel)
	next := NormalizeSubagentModel(nextModel)
	if next == "" {
		return prev
	}
	if prev == "" {
		return next
	}
	if isCanonicalRuntimeModelID(prev) && !isCanonicalRuntimeModelID(next) {
		return prev
	}
	return next
}

// FillSubagentMetadata 原地补齐 next 缺失的元信息并对子代理模型执行权威度保护。
// 空字符串表示未提供；状态、取消能力与时间戳以本次事件为准，包括零值。
func FillSubagentMetadata(next, prev *corev1.ExternalSubagentSnapshot) {
	if next == nil {
		return
	}
	next.ModelId = NormalizeSubagentModel(next.ModelId)
	next.ModelProvider = strings.TrimSpace(next.ModelProvider)
	if prev == nil {
		return
	}
	if next.ParentSubagentId == "" {
		next.ParentSubagentId = prev.ParentSubagentId
	}
	if next.ParentToolCallId == "" {
		next.ParentToolCallId = prev.ParentToolCallId
	}
	if next.RecognitionTier == "" {
		next.RecognitionTier = prev.RecognitionTier
	}
	if next.Title == "" {
		next.Title = prev.Title
	}
	if next.Description == "" {
		next.Description = prev.Description
	}
	if next.Cwd == "" {
		next.Cwd = prev.Cwd
	}
	next.ModelId = SelectAuthoritativeSubagentModel(prev.ModelId, next.ModelId)
	if next.ModelProvider == "" {
		next.ModelProvider = strings.TrimSpace(prev.ModelProvider)
	}
}

// CloneSlashCommands 深复制命令，保留协议未知字段并跳过 nil 元素。
func CloneSlashCommands(in []*corev1.SlashCommandInfo) []*corev1.SlashCommandInfo {
	if len(in) == 0 {
		return nil
	}
	out := make([]*corev1.SlashCommandInfo, 0, len(in))
	for _, cmd := range in {
		if cmd != nil {
			out = append(out, proto.CloneOf(cmd))
		}
	}
	return out
}

// ==============================
// 私有模型标识判定辅助
// ==============================

func isShortSubagentModelAliasOrLabel(model string) bool {
	if strings.ContainsFunc(model, unicode.IsSpace) {
		return true
	}
	switch strings.ToLower(model) {
	case "pro", "flash", "flash_lite", "flash-lite", "lite", "haiku", "sonnet", "opus", "mini", "fast", "smart", "reasoning":
		return true
	default:
		return false
	}
}

func isCanonicalRuntimeModelID(model string) bool {
	if model == "" || isShortSubagentModelAliasOrLabel(model) {
		return false
	}
	return strings.ContainsAny(model, "-/.:")
}
