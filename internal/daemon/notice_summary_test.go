package daemon

import (
	"strings"
	"testing"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBuildTurnNotificationPreview_SanitizesAndTruncates(t *testing.T) {
	msg := &contracts.StoredMessage{
		Blocks: []*corev1.ContentBlock{
			{
				Block: &corev1.ContentBlock_Text{
					Text: &corev1.TextContentBlock{
						Text: "## 完成结果\n已更新认证配置，Bearer secret_abc123456789 与 https://user:pass@example.com/api 已处理完成，sk-1234567890abcdef 不得明文外泄。\n```go\nfmt.Println(\"hidden\")\n```\n" + strings.Repeat("补充详情", 40),
					},
				},
			},
		},
	}

	got := buildTurnNotificationPreview(msg, turnNotificationSummaryMaxRunes)
	if got == "" {
		t.Fatal("expected non-empty preview summary")
	}
	if utf8.RuneCountInString(got) > turnNotificationSummaryMaxRunes {
		t.Fatalf("expected preview length <= %d, got %d (%q)", turnNotificationSummaryMaxRunes, utf8.RuneCountInString(got), got)
	}
	for _, leaked := range []string{"secret_abc123456789", "user:pass", "sk-1234567890abcdef", "fmt.Println"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("expected %q to be stripped/redacted from %q", leaked, got)
		}
	}
	if !strings.HasSuffix(got, "…") {
		t.Fatalf("expected truncated preview to end with ellipsis, got %q", got)
	}
}

func TestSanitizeTurnNotificationError_StripsStackAndSecrets(t *testing.T) {
	raw := "request failed: token=ghp_1234567890abcdef at https://alice:secret@api.example.com/v1\ngoroutine 1 [running]:\nstack line"
	got := sanitizeTurnNotificationError(raw, turnNotificationSummaryMaxRunes)
	if strings.Contains(got, "goroutine") {
		t.Fatalf("expected stack trace line stripped, got %q", got)
	}
	for _, leaked := range []string{"ghp_1234567890abcdef", "alice:secret"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("expected secret %q redacted from %q", leaked, got)
		}
	}
	if !strings.Contains(got, "api.example.com/v1") {
		t.Fatalf("expected safe host path retained, got %q", got)
	}
}
