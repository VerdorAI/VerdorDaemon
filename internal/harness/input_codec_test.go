package harness_test

import (
	"errors"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestFormatPromptWithContext_MentionsDedupAndBinaryAttachmentGate(t *testing.T) {
	// 1. 无引用时原样返回 Prompt。
	plain, err := harness.FormatPromptWithContext(contracts.TurnInput{Prompt: "hello world"}, harness.PromptFormatOptions{})
	if err != nil || plain != "hello world" {
		t.Fatalf("expected plain prompt passthrough, got %q, err=%v", plain, err)
	}

	// 2. Mentions 与 FILE_LINK 按出现顺序去重拼装。
	formatted, err := harness.FormatPromptWithContext(contracts.TurnInput{
		Prompt:   "请核对架构边界",
		Mentions: []string{"internal/harness/strategy.go", "  ", "internal/harness/emitter.go", "internal/harness/strategy.go"},
		Attachments: []contracts.TurnAttachment{
			{
				Name:      "emitter.go",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK,
				LocalPath: "internal/harness/emitter.go", // 重复路径应去重
			},
			{
				Name:      "notes.md",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK,
				LocalPath: "/tmp/notes.md",
			},
		},
	}, harness.PromptFormatOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := "Referenced files:\n- internal/harness/strategy.go\n- internal/harness/emitter.go\n- /tmp/notes.md\n\n请核对架构边界"
	if formatted != want {
		t.Fatalf("formatted prompt mismatch:\nwant:\n%s\ngot:\n%s", want, formatted)
	}

	// 3. 默认拒绝二进制 IMAGE 附件，返回 ErrUnsupported，绝不静默丢弃。
	_, err = harness.FormatPromptWithContext(contracts.TurnInput{
		Prompt: "看图",
		Attachments: []contracts.TurnAttachment{
			{
				Name:      "shot.png",
				MimeType:  "image/png",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:      []byte{0x89, 0x50, 0x4e, 0x47},
				LocalPath: "/tmp/staged/shot.png",
			},
		},
	}, harness.PromptFormatOptions{})
	if !errors.Is(err, contracts.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for binary attachment by default, got %v", err)
	}

	// 4. 显式开启路径降级时，有 LocalPath 放行、无 LocalPath 仍拒绝。
	withFallback, err := harness.FormatPromptWithContext(contracts.TurnInput{
		Prompt: "看图",
		Attachments: []contracts.TurnAttachment{
			{
				Name:      "shot.png",
				MimeType:  "image/png",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:      []byte{0x89, 0x50, 0x4e, 0x47},
				LocalPath: "/tmp/staged/shot.png",
			},
		},
	}, harness.PromptFormatOptions{AllowBinaryAttachmentPathFallback: true})
	if err != nil || !strings.Contains(withFallback, "- /tmp/staged/shot.png") {
		t.Fatalf("expected path fallback to include staged path, got %q, err=%v", withFallback, err)
	}

	_, err = harness.FormatPromptWithContext(contracts.TurnInput{
		Prompt: "看内联文件",
		Attachments: []contracts.TurnAttachment{
			{
				Name: "blob.bin",
				Kind: corev1.AttachmentKind_ATTACHMENT_KIND_INLINE_FILE,
				Data: []byte("abc"),
			},
		},
	}, harness.PromptFormatOptions{AllowBinaryAttachmentPathFallback: true})
	if !errors.Is(err, contracts.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported when binary attachment lacks LocalPath, got %v", err)
	}
}
