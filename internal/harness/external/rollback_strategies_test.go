package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiPurgeExternalSessionSecurityGuards(t *testing.T) {
	drv := NewPiDriver()
	dir := t.TempDir()
	ctx := context.Background()

	// 1. 合法 Pi 会话文件（含 {"type":"session"} 头）必须安全删除。
	validFile := filepath.Join(dir, "pi-branch-1.jsonl")
	if err := os.WriteFile(validFile, []byte("{\"type\":\"session\",\"id\":\"s1\"}\n{\"type\":\"message\"}\n"), 0o600); err != nil {
		t.Fatalf("write valid file: %v", err)
	}
	if err := drv.PurgeExternalSession(ctx, contracts.HarnessStoragePurgeTarget{
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_PI,
		ExternalSessionPath: validFile,
	}); err != nil {
		t.Fatalf("PurgeExternalSession(valid): %v", err)
	}
	if _, err := os.Stat(validFile); !os.IsNotExist(err) {
		t.Fatalf("expected valid pi jsonl to be removed, stat err = %v", err)
	}

	// 2. 再次删除同一路径必须幂等返回 nil。
	if err := drv.PurgeExternalSession(ctx, contracts.HarnessStoragePurgeTarget{
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_PI,
		ExternalSessionPath: validFile,
	}); err != nil {
		t.Fatalf("idempotent purge failed: %v", err)
	}

	// 3. 缺乏 Pi 会话头签名的普通 .jsonl 文件必须拒绝删除，防止误删用户数据。
	foreignFile := filepath.Join(dir, "user-data.jsonl")
	if err := os.WriteFile(foreignFile, []byte("{\"hello\":\"world\"}\n"), 0o600); err != nil {
		t.Fatalf("write foreign file: %v", err)
	}
	if err := drv.PurgeExternalSession(ctx, contracts.HarnessStoragePurgeTarget{
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_PI,
		ExternalSessionPath: foreignFile,
	}); err == nil {
		t.Fatalf("expected error refusing foreign jsonl without pi session header")
	}
	if _, err := os.Stat(foreignFile); err != nil {
		t.Fatalf("foreign file must remain untouched: %v", err)
	}

	// 4. 符号链接必须拒绝删除。
	if runtime.GOOS != "windows" {
		linkPath := filepath.Join(dir, "link.jsonl")
		if err := os.Symlink(foreignFile, linkPath); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if err := drv.PurgeExternalSession(ctx, contracts.HarnessStoragePurgeTarget{
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_PI,
			ExternalSessionPath: linkPath,
		}); err == nil {
			t.Fatalf("expected error refusing symlink purge")
		}
	}
}

func TestAntigravityPurgeExternalSessionAndStreamHonesty(t *testing.T) {
	// 1. stream-json 协议必须诚实声明不支持原位对话回退。
	streamSess := &antigravityStreamSession{
		caps: antigravityCapabilities(antigravityProtocolStreamJSON),
	}
	if streamSess.Capabilities().GetSupportsConversationRollback() {
		t.Fatalf("stream-json must honestly report SupportsConversationRollback=false")
	}
	if streamSess.RollbackStrategy().Capabilities().SupportsConversation {
		t.Fatalf("stream-json RollbackStrategy must report SupportsConversation=false")
	}

	if runtime.GOOS == "windows" {
		return
	}

	// 2. 验证 AntigravityDriver.PurgeExternalSession 精确传递隔离 GEMINI_DIR 与 conversations clean --yes <id>。
	dir := t.TempDir()
	logFile := filepath.Join(dir, "agy_clean.log")
	mockBin := filepath.Join(dir, "mock-agy.sh")
	script := "#!/bin/sh\nprintf '%s|%s\\n' \"$GEMINI_DIR\" \"$*\" >> \"" + logFile + "\"\n"
	if err := os.WriteFile(mockBin, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock agy: %v", err)
	}

	isoDir := filepath.Join(dir, "isolated-gemini")
	profRaw, _ := json.Marshal(antigravityPurgeProfile{
		BinaryPath: mockBin,
		GeminiDir:  isoDir,
	})
	drv := NewAntigravityDriver()
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "sess-1",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ExternalSessionID: "conv-snap-abc",
		LaunchProfileJSON: string(profRaw),
	}); err != nil {
		t.Fatalf("PurgeExternalSession: %v", err)
	}

	gotBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	gotLine := strings.TrimSpace(string(gotBytes))
	wantLine := isoDir + "|conversations clean --yes conv-snap-abc"
	if gotLine != wantLine {
		t.Fatalf("mock agy invoked with %q, want %q", gotLine, wantLine)
	}
}
