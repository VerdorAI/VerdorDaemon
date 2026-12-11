package external

import (
	"os"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestClaudeProtocol_EncodeUserFrameWithImageAndMentions(t *testing.T) {
	frame, err := encodeClaudeUserFrame(contracts.TurnInput{
		TurnID:   "turn-1",
		Prompt:   "请看这张图",
		Mentions: []string{"main.go"},
		Attachments: []contracts.TurnAttachment{
			{
				Name:     "shot.png",
				MimeType: "image/png",
				Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:     []byte{0x89, 0x50, 0x4e, 0x47},
			},
		},
	})
	if err != nil {
		t.Fatalf("encodeClaudeUserFrame failed: %v", err)
	}
	if frame.Type != "user" || frame.Message.Role != "user" || len(frame.Message.Content) != 2 {
		t.Fatalf("unexpected encoded user frame: %+v", frame)
	}
	txt, ok := frame.Message.Content[0].(claudeTextContentBlock)
	if !ok || txt.Type != "text" {
		t.Fatalf("expected first block text, got %#v", frame.Message.Content[0])
	}
	img, ok := frame.Message.Content[1].(claudeImageContentBlock)
	if !ok || img.Type != "image" || img.Source.Type != "base64" || img.Source.MediaType != "image/png" || img.Source.Data == "" {
		t.Fatalf("expected second block base64 image, got %#v", frame.Message.Content[1])
	}
}

func TestClaudeProtocol_EscapedCWDAndSymlinkCandidateResolution(t *testing.T) {
	if got := escapeClaudeProjectDirName("/Users/a/.p"); got != "-Users-a--p" {
		t.Fatalf("escapeClaudeProjectDirName mismatch: got %q", got)
	}

	tmpRoot := t.TempDir()
	homeDir := filepath.Join(tmpRoot, "home")
	realWork := filepath.Join(tmpRoot, "real-ws")
	linkWork := filepath.Join(tmpRoot, "link-ws")
	if err := os.MkdirAll(realWork, 0o755); err != nil {
		t.Fatalf("mkdir realWork: %v", err)
	}
	if err := os.Symlink(realWork, linkWork); err != nil {
		t.Fatalf("symlink linkWork: %v", err)
	}

	resolvedReal, err := filepath.EvalSymlinks(realWork)
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	escapedRealDir := filepath.Join(homeDir, ".claude", "projects", escapeClaudeProjectDirName(resolvedReal))
	if err := os.MkdirAll(escapedRealDir, 0o700); err != nil {
		t.Fatalf("mkdir escapedRealDir: %v", err)
	}
	targetJSONL := filepath.Join(escapedRealDir, "sess-123.jsonl")
	if err := os.WriteFile(targetJSONL, []byte("{}\n"), 0o600); err != nil {
		t.Fatalf("write targetJSONL: %v", err)
	}

	found, err := resolveClaudeSessionJSONLPath(homeDir, "sess-123", linkWork)
	if err != nil {
		t.Fatalf("resolveClaudeSessionJSONLPath failed: %v", err)
	}
	if found != targetJSONL {
		t.Fatalf("resolved path = %q, want %q", found, targetJSONL)
	}
}

func TestClaudeProtocol_ModeAndThoughtMapping(t *testing.T) {
	if got := mapVerdorModeToClaude("accept-edits"); got != "acceptEdits" {
		t.Fatalf("unexpected mode mapping: %q", got)
	}
	if got := mapVerdorModeToClaude("yolo"); got != "bypassPermissions" {
		t.Fatalf("unexpected yolo mode mapping: %q", got)
	}
	if lvl, tok, ok := mapThoughtLevelToClaudeBudget("high"); !ok || lvl != "high" || tok != 16000 {
		t.Fatalf("unexpected thought mapping: %q %d %v", lvl, tok, ok)
	}
}
