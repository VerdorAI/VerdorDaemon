package external

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func TestAntigravityAllowedLogRoots_AllowsBrainSubdirAndBlocksOAuthCredentialParent(t *testing.T) {
	wsDir := t.TempDir()
	profileDir := t.TempDir()
	// 使用非系统临时目录的隔离路径验证 SafeFileTailer 不会放行存放 OAuth 凭据的父级目录（SafeFileTailer 默认放行 os.TempDir）。
	nonTmpProfile := filepath.Join(string(filepath.Separator), "verdor-agy-security-check", "agy-clean")
	nonTmpIso := filepath.Join(string(filepath.Separator), "verdor-agy-security-check", "acct-iso")

	brainLog := filepath.Join(profileDir, "antigravity-cli", "brain", "conv-1", ".system_generated", "tasks", "task-1.log")
	if err := os.MkdirAll(filepath.Dir(brainLog), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", brainLog, err)
	}
	if err := os.WriteFile(brainLog, []byte("real task log\n"), 0o600); err != nil {
		t.Fatalf("write %s: %v", brainLog, err)
	}

	roots := buildAntigravityAllowedLogRoots(
		contracts.OpenSessionOptions{
			WorkspaceRoot: wsDir,
			AccountRuntime: &contracts.ResolvedHarnessAccount{
				IsolatedDir: nonTmpIso,
			},
		},
		[]string{"GEMINI_CLI_HOME=" + profileDir},
		&AntigravityIsolationProfile{ProfileDir: nonTmpProfile},
	)

	// 1. 白名单根必须精确停留在 brain / log / persistent_terminals 子目录，严禁包含父级凭据目录。
	for _, forbidden := range []string{
		nonTmpProfile,
		filepath.Join(nonTmpProfile, "antigravity-cli"),
		nonTmpIso,
		filepath.Join(nonTmpIso, ".gemini"),
		filepath.Join(nonTmpIso, ".gemini", "antigravity-cli"),
	} {
		for _, r := range roots {
			if r == forbidden {
				t.Fatalf("forbidden credential parent dir %q present in allowed roots %v", forbidden, roots)
			}
		}
	}

	tailer := bgtrack.NewSafeFileTailer(roots)
	if data, _, exists, err := tailer.ReadDelta(brainLog, 0, 1024); err != nil || !exists || string(data) != "real task log\n" {
		t.Fatalf("expected brain task log readable, got data=%q exists=%v err=%v", string(data), exists, err)
	}
	oauthFile := filepath.Join(nonTmpProfile, "antigravity-cli", "antigravity-oauth-token")
	if _, _, _, err := tailer.ReadDelta(oauthFile, 0, 1024); err == nil {
		t.Fatalf("expected antigravity-oauth-token outside allowed log subdirs to be rejected, roots=%v", roots)
	}
	isoCredFile := filepath.Join(nonTmpIso, ".gemini", "oauth_creds.json")
	if _, _, _, err := tailer.ReadDelta(isoCredFile, 0, 1024); err == nil {
		t.Fatalf("expected oauth_creds.json outside allowed log subdirs to be rejected, roots=%v", roots)
	}
}

func TestAntigravityStreamSession_ToolDeltaStructuredJSONAndCumulativeDiff(t *testing.T) {
	wsDir := t.TempDir()
	sess := &antigravityStreamSession{
		sessionID:       "sess-agy-delta",
		workspaceRoot:   wsDir,
		effectiveCWD:    wsDir,
		allowedLogRoots: []string{wsDir},
		events:          make(chan contracts.CanonicalEvent, 64),
		toolCallNames:   make(map[string]string),
		closedCh:        make(chan struct{}),
		eventsClosed:    make(chan struct{}),
	}
	sess.initBGTracker(3*time.Second, nil)
	defer sess.closeBGTracker()

	sess.handleNDJSONLine([]byte(`{"type":"tool_use","tool_call_id":"tc-live-1","tool_name":"run_command","input":{"CommandLine":"pnpm dev","IsDaemon":true}}`))
	// 空对象/空数组负载绝不可被转成 "{}" 或 "[]" 字面量注入日志流。
	sess.handleNDJSONLine([]byte(`{"type":"tool_call_update","tool_call_id":"tc-live-1","content":[]}`))
	sess.handleNDJSONLine([]byte(`{"type":"tool_progress","tool_call_id":"tc-live-1","delta":{}}`))
	// 增量 delta 与累积 output 求差应精准去重。
	sess.handleNDJSONLine([]byte(`{"type":"tool_delta","tool_call_id":"tc-live-1","delta":"step 1\n"}`))
	sess.handleNDJSONLine([]byte(`{"type":"tool_call_update","tool_call_id":"tc-live-1","output":"step 1\nstep 2\n"}`))
	sess.handleNDJSONLine([]byte(`{"type":"tool_call_update","tool_call_id":"tc-live-1","output":"step 1\nstep 2\nVITE ready on http://localhost:5173\n"}`))

	var bgLogs strings.Builder
	var deltaCount int
	for len(sess.events) > 0 {
		ev := <-sess.events
		if ev.Kind == contracts.CanonicalEventToolCallDelta {
			deltaCount++
		}
		if ev.Kind == contracts.CanonicalEventBackgroundTaskLogChunk {
			bgLogs.Write(ev.BackgroundTaskLogChunk)
		}
	}
	got := bgLogs.String()
	if strings.Contains(got, "[]") || strings.Contains(got, "{}") {
		t.Fatalf("empty JSON container leaked into live logs: %q", got)
	}
	if !strings.Contains(got, "VITE ready on http://localhost:5173") || strings.Count(got, "step 2\n") != 1 {
		t.Fatalf("expected deduplicated live delta logs, got %q (deltaCount=%d)", got, deltaCount)
	}
}

func TestACPClient_UserMessageChunkConvergesFinishedBackgroundCommand(t *testing.T) {
	wsDir := t.TempDir()
	logPath := filepath.Join(wsDir, "task-77.log")
	if err := os.WriteFile(logPath, []byte("done line\n"), 0o600); err != nil {
		t.Fatalf("write log: %v", err)
	}
	sess := &acpSession{
		kind:                  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID:            "antigravity",
		sessionID:             "sess-acp-wake",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		allowedLogRoots:       []string{wsDir},
		externalSessionID:     "acp-wake-1",
		events:                make(chan contracts.CanonicalEvent, 64),
		toolCalls:             make(map[string]*trackedToolCall),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	sess.initBGTracker(3*time.Second, nil)
	defer sess.closeBGTracker()

	sess.agyAdapter.OnToolStart("tc-acp-bg", "run_command", `{"CommandLine":"go test ./...","WaitMsBeforeAsync":500}`, "")
	sess.agyAdapter.OnToolEnd(
		"tc-acp-bg",
		"run_command",
		"Tool is running as a background task with task id: conv-7/task-77\nTask logs are available at: file://"+filepath.ToSlash(logPath),
		false,
	)

	handler := &acpClientHandler{sess: sess}
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-wake-1",
		Update: acp.UpdateUserMessageText(
			"Task id \"conv-7/task-77\" finished with result:\nCommand exited with code 0.\nLog: file://" + filepath.ToSlash(logPath),
		),
	}); err != nil {
		t.Fatalf("SessionUpdate(UserMessageChunk) failed: %v", err)
	}

	snap, ok := sess.bgTracker.GetTask("conv-7/task-77")
	if !ok || snap.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED || snap.GetExitCode() != 0 {
		t.Fatalf("expected ACP UserMessageChunk to converge background task to EXITED(0), got ok=%v snap=%+v", ok, snap)
	}
}
