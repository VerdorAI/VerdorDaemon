package harness

import (
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出输入编码选项与薄拼装辅助
// ==============================

// PromptFormatOptions 控制将结构化 [contracts.TurnInput] 降级编码为纯文本提示词时的附件边界策略。
type PromptFormatOptions struct {
	// AllowBinaryAttachmentPathFallback 为 true 时，允许将已落盘且带有非空 LocalPath 的
	// IMAGE 或 INLINE_FILE 附件降级为本地路径引用文本；
	// 为 false（默认）时，遇到任何二进制附件均直接返回包裹 [contracts.ErrUnsupported] 的错误，绝不静默丢弃。
	AllowBinaryAttachmentPathFallback bool
}

// FormatPromptWithContext 校验 [contracts.TurnInput] 中的附件兼容性，
// 并将工作区 Mentions 与文件链接按出现顺序去重后确定性地拼装至用户提示词文本前部。
//
// 当输入中不存在任何有效文件引用时，原样返回 input.Prompt；
// 当策略不支持二进制附件且未开启路径降级时，立即返回包裹 [contracts.ErrUnsupported] 的错误。
func FormatPromptWithContext(input contracts.TurnInput, opts PromptFormatOptions) (string, error) {
	refs := make([]string, 0, len(input.Mentions)+len(input.Attachments))
	seen := make(map[string]struct{}, len(input.Mentions)+len(input.Attachments))
	appendRef := func(raw string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		if _, dup := seen[trimmed]; dup {
			return
		}
		seen[trimmed] = struct{}{}
		refs = append(refs, trimmed)
	}

	for _, m := range input.Mentions {
		appendRef(m)
	}

	for _, att := range input.Attachments {
		isBinary := att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE ||
			att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_INLINE_FILE ||
			len(att.Data) > 0

		if isBinary {
			localPath := strings.TrimSpace(att.LocalPath)
			if !opts.AllowBinaryAttachmentPathFallback || localPath == "" {
				name := strings.TrimSpace(att.Name)
				if name == "" {
					name = "unnamed"
				}
				return "", fmt.Errorf(
					"%w: transport strategy does not support binary attachment %q (%s)",
					contracts.ErrUnsupported,
					name,
					att.Kind.String(),
				)
			}
			appendRef(localPath)
			continue
		}

		// FILE_LINK 或仅携带路径元信息的非二进制附件：优先保留 LocalPath，缺省回退原始文件名。
		if localPath := strings.TrimSpace(att.LocalPath); localPath != "" {
			appendRef(localPath)
		} else {
			appendRef(att.Name)
		}
	}

	if len(refs) == 0 {
		return input.Prompt, nil
	}

	var b strings.Builder
	b.WriteString("Referenced files:\n")
	for _, ref := range refs {
		b.WriteString("- ")
		b.WriteString(ref)
		b.WriteByte('\n')
	}
	if strings.TrimSpace(input.Prompt) != "" {
		b.WriteByte('\n')
		b.WriteString(input.Prompt)
	}
	return b.String(), nil
}
