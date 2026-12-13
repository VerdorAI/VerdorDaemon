package runtimesnapshot

import (
	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// FillSubagentMetadata 原地补齐 next 缺失的元信息。空字符串表示未提供；
// 状态、取消能力与时间戳以本次事件为准，包括零值。
func FillSubagentMetadata(next, prev *corev1.ExternalSubagentSnapshot) {
	if prev == nil || next == nil {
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
