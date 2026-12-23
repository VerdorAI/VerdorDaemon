package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

// ==============================
// 局部假 ManagedTerminalRunner 与 ACP 协议测试桩（严禁导入 internal/background）
// ==============================

type fakeManagedTerminalRecord struct {
	spec       contracts.ManagedCommandSpec
	output     string
	truncated  bool
	exitCode   *int32
	signal     string
	killed     bool
	released   bool
	promoted   bool
	linkedTool string
}

type fakeManagedTerminalRunner struct {
	mu           sync.Mutex
	nextSeq      int
	records      map[string]*fakeManagedTerminalRecord
	releasedList []string
	onStart      func(ctx context.Context, spec contracts.ManagedCommandSpec) (string, error)
	onRead       func(ctx context.Context, sessionID, terminalID string)
	onWait       func(ctx context.Context, sessionID, terminalID string) (*int32, string, error)
	onKill       func(ctx context.Context, sessionID, terminalID string)
	onRelease    func(ctx context.Context, sessionID, terminalID string)
}

func newFakeManagedTerminalRunner() *fakeManagedTerminalRunner {
	return &fakeManagedTerminalRunner{
		records: make(map[string]*fakeManagedTerminalRecord),
	}
}

func (f *fakeManagedTerminalRunner) StartManagedCommand(ctx context.Context, spec contracts.ManagedCommandSpec) (string, error) {
	if f.onStart != nil {
		id, err := f.onStart(ctx, spec)
		if err != nil {
			return "", err
		}
		f.mu.Lock()
		f.records[id] = &fakeManagedTerminalRecord{spec: spec}
		f.mu.Unlock()
		return id, nil
	}
	f.mu.Lock()
	f.nextSeq++
	id := fmt.Sprintf("term-%d", f.nextSeq)
	f.records[id] = &fakeManagedTerminalRecord{spec: spec}
	f.mu.Unlock()
	return id, nil
}

func (f *fakeManagedTerminalRunner) ReadManagedOutput(ctx context.Context, sessionID, terminalID string) (string, bool, *int32, string, error) {
	if f.onRead != nil {
		f.onRead(ctx, sessionID, terminalID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.records[terminalID]
	if rec == nil {
		return "", false, nil, "", contracts.ErrNotFound
	}
	if rec.spec.SessionID != sessionID {
		return "", false, nil, "", contracts.ErrPermissionDenied
	}
	return rec.output, rec.truncated, rec.exitCode, rec.signal, nil
}

func (f *fakeManagedTerminalRunner) WaitManagedExit(ctx context.Context, sessionID, terminalID string) (*int32, string, error) {
	if f.onWait != nil {
		return f.onWait(ctx, sessionID, terminalID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.records[terminalID]
	if rec == nil {
		return nil, "", contracts.ErrNotFound
	}
	if rec.spec.SessionID != sessionID {
		return nil, "", contracts.ErrPermissionDenied
	}
	return rec.exitCode, rec.signal, nil
}

func (f *fakeManagedTerminalRunner) KillManagedCommand(ctx context.Context, sessionID, terminalID string) error {
	if f.onKill != nil {
		f.onKill(ctx, sessionID, terminalID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.records[terminalID]
	if rec == nil {
		return contracts.ErrNotFound
	}
	if rec.spec.SessionID != sessionID {
		return contracts.ErrPermissionDenied
	}
	rec.killed = true
	return nil
}

func (f *fakeManagedTerminalRunner) ReleaseManagedCommand(ctx context.Context, sessionID, terminalID string) error {
	if f.onRelease != nil {
		f.onRelease(ctx, sessionID, terminalID)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releasedList = append(f.releasedList, sessionID+":"+terminalID)
	if rec := f.records[terminalID]; rec != nil {
		rec.released = true
	}
	return nil
}

func (f *fakeManagedTerminalRunner) LinkManagedTerminalToolCall(sessionID, terminalID, toolCallID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec := f.records[terminalID]; rec != nil && rec.spec.SessionID == sessionID {
		rec.linkedTool = toolCallID
	}
	return nil
}

func (f *fakeManagedTerminalRunner) PromoteManagedTerminal(sessionID, terminalID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec := f.records[terminalID]; rec != nil && rec.spec.SessionID == sessionID {
		rec.promoted = true
	}
	return nil
}

func (f *fakeManagedTerminalRunner) getRecord(terminalID string) *fakeManagedTerminalRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.records[terminalID]
	if rec == nil {
		return nil
	}
	cp := *rec
	return &cp
}

func (f *fakeManagedTerminalRunner) setOutputAndExit(terminalID, output string, truncated bool, exitCode *int32, signal string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec := f.records[terminalID]; rec != nil {
		rec.output = output
		rec.truncated = truncated
		rec.exitCode = exitCode
		rec.signal = signal
	}
}

type captureInitAgent struct {
	mu          sync.Mutex
	lastInitReq acp.InitializeRequest
}

func (a *captureInitAgent) Initialize(_ context.Context, req acp.InitializeRequest) (acp.InitializeResponse, error) {
	a.mu.Lock()
	a.lastInitReq = req
	a.mu.Unlock()
	return acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersionNumber,
	}, nil
}

func (a *captureInitAgent) Authenticate(_ context.Context, _ acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	return acp.AuthenticateResponse{}, nil
}

func (a *captureInitAgent) Logout(_ context.Context, _ acp.LogoutRequest) (acp.LogoutResponse, error) {
	return acp.LogoutResponse{}, nil
}

func (a *captureInitAgent) NewSession(_ context.Context, _ acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	return acp.NewSessionResponse{SessionId: "s-1"}, nil
}

func (a *captureInitAgent) ResumeSession(_ context.Context, _ acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	return acp.ResumeSessionResponse{}, nil
}

func (a *captureInitAgent) CloseSession(_ context.Context, _ acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}

func (a *captureInitAgent) DeleteSession(_ context.Context, _ acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	return acp.DeleteSessionResponse{}, nil
}

func (a *captureInitAgent) ListSessions(_ context.Context, _ acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}

func (a *captureInitAgent) Prompt(_ context.Context, _ acp.PromptRequest) (acp.PromptResponse, error) {
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

func (a *captureInitAgent) Cancel(_ context.Context, _ acp.CancelNotification) error {
	return nil
}

func (a *captureInitAgent) SetSessionMode(_ context.Context, _ acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	return acp.SetSessionModeResponse{}, nil
}

func (a *captureInitAgent) SetSessionConfigOption(_ context.Context, _ acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	return acp.SetSessionConfigOptionResponse{}, nil
}

// ==============================
// ACP 桶隔离、能力开关、多租户强隔离与无锁清理测试
// ==============================

func TestACPBucketKey_EnableTerminalHostHashIsolation(t *testing.T) {
	disabled := ACPBucketKey{
		HarnessKind:        corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderID:         "antigravity",
		BinaryPath:         "/usr/local/bin/agy",
		IsolationMode:      "verdor_managed",
		EnableTerminalHost: false,
	}
	enabled := disabled
	enabled.EnableTerminalHost = true

	if disabled == enabled {
		t.Fatal("ACPBucketKey values with different EnableTerminalHost must not be equal")
	}
	if disabled.Hash() == enabled.Hash() {
		t.Fatal("ACPBucketKey.Hash() must differ when EnableTerminalHost changes")
	}
}

func TestACPTerminal_ShouldEnableHostAndInitializeCapability(t *testing.T) {
	runner := newFakeManagedTerminalRunner()

	cases := []struct {
		name string
		opts contracts.OpenSessionOptions
		cfg  *contracts.HarnessConfigEntry
		deps harness.DriverDeps
		want bool
	}{
		{
			name: "nil runner always disabled",
			deps: harness.DriverDeps{},
			want: false,
		},
		{
			name: "runner injected defaults enabled",
			deps: harness.DriverDeps{ManagedTerminal: runner},
			want: true,
		},
		{
			name: "disabled by session harness option true",
			opts: contracts.OpenSessionOptions{HarnessOptions: map[string]string{"disable_acp_terminal_host": "true"}},
			deps: harness.DriverDeps{ManagedTerminal: runner},
			want: false,
		},
		{
			name: "disabled by session harness option 1",
			opts: contracts.OpenSessionOptions{HarnessOptions: map[string]string{"disable_acp_terminal_host": "1"}},
			deps: harness.DriverDeps{ManagedTerminal: runner},
			want: false,
		},
		{
			name: "disabled by cfg option true",
			cfg:  &contracts.HarnessConfigEntry{Enabled: true, Options: map[string]string{"disable_acp_terminal_host": "true"}},
			deps: harness.DriverDeps{ManagedTerminal: runner},
			want: false,
		},
		{
			name: "session option false re-enables over cfg true",
			opts: contracts.OpenSessionOptions{HarnessOptions: map[string]string{"disable_acp_terminal_host": "false"}},
			cfg:  &contracts.HarnessConfigEntry{Enabled: true, Options: map[string]string{"disable_acp_terminal_host": "true"}},
			deps: harness.DriverDeps{ManagedTerminal: runner},
			want: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldEnableACPTerminalHost(tc.opts, tc.cfg, tc.deps); got != tc.want {
				t.Fatalf("shouldEnableACPTerminalHost() = %v, want %v", got, tc.want)
			}
		})
	}

	// 验证 initACPConnection 真实向 ACP 代理端发送的 ClientCapabilities.Terminal 位。
	for _, wantCap := range []bool{true, false} {
		t.Run(fmt.Sprintf("wire_terminal_%t", wantCap), func(t *testing.T) {
			c2aR, c2aW := io.Pipe()
			a2cR, a2cW := io.Pipe()
			defer func() {
				_ = c2aW.Close()
				_ = c2aR.Close()
				_ = a2cW.Close()
				_ = a2cR.Close()
			}()

			agent := &captureInitAgent{}
			agentConn := acp.NewAgentSideConnection(agent, a2cW, c2aR)
			agentConn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

			clientConn := acp.NewClientSideConnection(&acpClientHandler{}, c2aW, a2cR)
			clientConn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

			if _, err := initACPConnection(context.Background(), clientConn, ACPLaunchConfig{
				EnableTerminalHost: wantCap,
			}); err != nil {
				t.Fatalf("initACPConnection failed: %v", err)
			}
			agent.mu.Lock()
			gotCap := agent.lastInitReq.ClientCapabilities.Terminal
			agent.mu.Unlock()
			if gotCap != wantCap {
				t.Fatalf("wire ClientCapabilities.Terminal = %v, want %v", gotCap, wantCap)
			}
		})
	}
}

func TestACPTerminal_MuxMultiTenantIsolationAndOwnership(t *testing.T) {
	wsA := t.TempDir()
	wsB := t.TempDir()
	runner := newFakeManagedTerminalRunner()

	mc := &acpMuxConnection{
		poolWorkDir:        t.TempDir(),
		enableTerminalHost: true,
		managedTerminal:    runner,
		sessions:           make(map[acp.SessionId]*acpSession),
		childSessions:      make(map[acp.SessionId]*acpSubagentBinding),
		terminalOwners:     make(map[string]string),
	}
	sessA := &acpSession{
		sessionID:             "verdor-sess-A",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ACP,
		providerID:            "gemini",
		workspaceRoot:         wsA,
		effectiveCWD:          wsA,
		allowedPaths:          []string{wsA},
		externalSessionID:     "acp-ext-A",
		enableTerminalHost:    true,
		managedTerminal:       runner,
		pooled:                true,
		sharedConn:            mc,
		events:                make(chan contracts.CanonicalEvent, 16),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	sessB := &acpSession{
		sessionID:             "verdor-sess-B",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ACP,
		providerID:            "gemini",
		workspaceRoot:         wsB,
		effectiveCWD:          wsB,
		allowedPaths:          []string{wsB},
		externalSessionID:     "acp-ext-B",
		enableTerminalHost:    true,
		managedTerminal:       runner,
		pooled:                true,
		sharedConn:            mc,
		events:                make(chan contracts.CanonicalEvent, 16),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	subA := &acpSubagentBinding{
		ChildSessionID: "acp-sub-A1",
		Parent:         sessA,
	}
	mc.sessions["acp-ext-A"] = sessA
	mc.sessions["acp-ext-B"] = sessB
	mc.childSessions["acp-sub-A1"] = subA
	handler := &acpMuxClientHandler{conn: mc}

	ctx := context.Background()
	createResp, err := handler.CreateTerminal(ctx, acp.CreateTerminalRequest{
		SessionId: "acp-ext-A",
		Command:   "echo",
		Args:      []string{"hello"},
	})
	if err != nil {
		t.Fatalf("CreateTerminal for sessA failed: %v", err)
	}
	termID := createResp.TerminalId
	codeZero := int32(0)
	runner.setOutputAndExit(string(termID), "hello\n", true, &codeZero, "SIGTERM")

	// 跨租户访问（sessB 或 subA 访问 sessA 的终端）必须全部强拒绝。
	for _, intruder := range []acp.SessionId{"acp-ext-B", "acp-sub-A1", "unknown-sess"} {
		if _, err := handler.TerminalOutput(ctx, acp.TerminalOutputRequest{SessionId: intruder, TerminalId: termID}); err == nil {
			t.Fatalf("expected TerminalOutput rejected for intruder %q", intruder)
		}
		if _, err := handler.WaitForTerminalExit(ctx, acp.WaitForTerminalExitRequest{SessionId: intruder, TerminalId: termID}); err == nil {
			t.Fatalf("expected WaitForTerminalExit rejected for intruder %q", intruder)
		}
		if _, err := handler.KillTerminal(ctx, acp.KillTerminalRequest{SessionId: intruder, TerminalId: termID}); err == nil {
			t.Fatalf("expected KillTerminal rejected for intruder %q", intruder)
		}
		if _, err := handler.ReleaseTerminal(ctx, acp.ReleaseTerminalRequest{SessionId: intruder, TerminalId: termID}); err == nil {
			t.Fatalf("expected ReleaseTerminal rejected for intruder %q", intruder)
		}
	}

	// 归属会话 sessA 的所有操作均成功并正确映射字段。
	outResp, err := handler.TerminalOutput(ctx, acp.TerminalOutputRequest{SessionId: "acp-ext-A", TerminalId: termID})
	if err != nil {
		t.Fatalf("TerminalOutput for owner failed: %v", err)
	}
	if outResp.Output != "hello\n" || !outResp.Truncated || outResp.ExitStatus == nil ||
		outResp.ExitStatus.ExitCode == nil || *outResp.ExitStatus.ExitCode != 0 ||
		outResp.ExitStatus.Signal == nil || *outResp.ExitStatus.Signal != "SIGTERM" {
		t.Fatalf("unexpected TerminalOutputResponse: %+v", outResp)
	}

	waitResp, err := handler.WaitForTerminalExit(ctx, acp.WaitForTerminalExitRequest{SessionId: "acp-ext-A", TerminalId: termID})
	if err != nil {
		t.Fatalf("WaitForTerminalExit for owner failed: %v", err)
	}
	if waitResp.ExitCode == nil || *waitResp.ExitCode != 0 || waitResp.Signal == nil || *waitResp.Signal != "SIGTERM" {
		t.Fatalf("unexpected WaitForTerminalExitResponse: %+v", waitResp)
	}

	if _, err := handler.KillTerminal(ctx, acp.KillTerminalRequest{SessionId: "acp-ext-A", TerminalId: termID}); err != nil {
		t.Fatalf("KillTerminal for owner failed: %v", err)
	}
	if rec := runner.getRecord(string(termID)); rec == nil || !rec.killed {
		t.Fatalf("expected runner.KillManagedCommand called, rec=%+v", rec)
	}

	if _, err := handler.ReleaseTerminal(ctx, acp.ReleaseTerminalRequest{SessionId: "acp-ext-A", TerminalId: termID}); err != nil {
		t.Fatalf("ReleaseTerminal for owner failed: %v", err)
	}
	// 释放后再次访问必须拒绝。
	if _, err := handler.TerminalOutput(ctx, acp.TerminalOutputRequest{SessionId: "acp-ext-A", TerminalId: termID}); err == nil {
		t.Fatal("expected TerminalOutput rejected after ReleaseTerminal")
	}
}

func TestACPTerminal_CWDResolutionSandboxEnvAndLimit(t *testing.T) {
	baseDir := t.TempDir()
	wsDir := filepath.Join(baseDir, "workspace")
	subDir := filepath.Join(wsDir, "subpkg")
	outsideDir := filepath.Join(baseDir, "outside")
	poolDir := filepath.Join(baseDir, "pool-workdir")
	for _, d := range []string{wsDir, subDir, outsideDir, poolDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	escapeLink := filepath.Join(wsDir, "escape-link")
	if err := os.Symlink(outsideDir, escapeLink); err != nil {
		t.Fatal(err)
	}

	runner := newFakeManagedTerminalRunner()
	mc := &acpMuxConnection{
		poolWorkDir:        poolDir,
		enableTerminalHost: true,
		managedTerminal:    runner,
		sessions:           make(map[acp.SessionId]*acpSession),
		childSessions:      make(map[acp.SessionId]*acpSubagentBinding),
		terminalOwners:     make(map[string]string),
	}
	sess := &acpSession{
		sessionID:             "verdor-sess-cwd",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ACP,
		providerID:            "antigravity",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		externalSessionID:     "acp-ext-cwd",
		enableTerminalHost:    true,
		managedTerminal:       runner,
		pooled:                true,
		sharedConn:            mc,
		events:                make(chan contracts.CanonicalEvent, 16),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	sub := &acpSubagentBinding{
		ChildSessionID: "acp-sub-cwd",
		Parent:         sess,
		HasCWD:         true,
		CWD:            subDir,
	}
	mc.sessions["acp-ext-cwd"] = sess
	mc.childSessions["acp-sub-cwd"] = sub
	handler := &acpMuxClientHandler{conn: mc}

	ctx := context.Background()
	wsReal, _ := filepath.EvalSymlinks(wsDir)
	subReal, _ := filepath.EvalSymlinks(subDir)

	// 1. Cwd == nil -> 取 sess.effectiveCWD，绝不落入 poolWorkDir，同时透传 ExtraEnv 与 OutputByteLimit。
	limit := int64(4096)
	resp1, err := handler.CreateTerminal(ctx, acp.CreateTerminalRequest{
		SessionId:       "acp-ext-cwd",
		Command:         "go",
		Args:            []string{"test", "./..."},
		Cwd:             nil,
		OutputByteLimit: &limit,
		Env: []acp.EnvVariable{
			{Name: "FOO", Value: "bar"},
			{Name: "DEBUG", Value: "1"},
		},
	})
	if err != nil {
		t.Fatalf("CreateTerminal(nil cwd) failed: %v", err)
	}
	rec1 := runner.getRecord(string(resp1.TerminalId))
	if rec1.spec.CWD != wsReal {
		t.Fatalf("expected CWD=%q (never poolWorkDir %q), got %q", wsReal, poolDir, rec1.spec.CWD)
	}
	if rec1.spec.OutputByteLimit != 4096 {
		t.Fatalf("expected OutputByteLimit=4096, got %d", rec1.spec.OutputByteLimit)
	}
	if !slices.Equal(rec1.spec.ExtraEnv, []string{"FOO=bar", "DEBUG=1"}) {
		t.Fatalf("unexpected ExtraEnv: %v", rec1.spec.ExtraEnv)
	}

	// 2. 子代理 Cwd == nil -> 取 sub.CWD。
	emptyStr := "   "
	resp2, err := handler.CreateTerminal(ctx, acp.CreateTerminalRequest{
		SessionId: "acp-sub-cwd",
		Command:   "ls",
		Cwd:       &emptyStr,
	})
	if err != nil {
		t.Fatalf("CreateTerminal(subagent empty cwd) failed: %v", err)
	}
	rec2 := runner.getRecord(string(resp2.TerminalId))
	if rec2.spec.CWD != subReal || rec2.spec.SubagentID != "acp-sub-cwd" {
		t.Fatalf("expected subagent CWD=%q and SubagentID=acp-sub-cwd, got cwd=%q sub=%q", subReal, rec2.spec.CWD, rec2.spec.SubagentID)
	}

	// 3. 沙箱越界绝对路径、相对穿越与符号链接逃逸全部必拒。
	for _, bad := range []string{outsideDir, filepath.Join(wsDir, "..", "outside"), escapeLink} {
		badCopy := bad
		if _, err := handler.CreateTerminal(ctx, acp.CreateTerminalRequest{
			SessionId: "acp-ext-cwd",
			Command:   "ls",
			Cwd:       &badCopy,
		}); err == nil {
			t.Fatalf("expected sandbox violation for Cwd=%q to be rejected", bad)
		}
	}
}

func TestACPTerminal_ReleaseAndSessionCloseLockFreeAndOrphanSafe(t *testing.T) {
	wsDir := t.TempDir()
	runner := newFakeManagedTerminalRunner()

	mc := &acpMuxConnection{
		enableTerminalHost: true,
		managedTerminal:    runner,
		sessions:           make(map[acp.SessionId]*acpSession),
		childSessions:      make(map[acp.SessionId]*acpSubagentBinding),
		terminalOwners:     make(map[string]string),
	}
	sess := &acpSession{
		sessionID:             "verdor-sess-lock",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ACP,
		providerID:            "gemini",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		externalSessionID:     "acp-ext-lock",
		enableTerminalHost:    true,
		managedTerminal:       runner,
		pooled:                true,
		sharedConn:            mc,
		events:                make(chan contracts.CanonicalEvent, 16),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	mc.sessions["acp-ext-lock"] = sess
	handler := &acpMuxClientHandler{conn: mc}

	// 在所有 runner 回调内按锁序重新加锁 conn.mu + sess.mu：若调用方持锁调用 runner 会立刻死锁。
	assertLocksFree := func(op string) {
		mc.mu.Lock()
		sess.mu.Lock()
		sess.mu.Unlock()
		mc.mu.Unlock()
	}
	runner.onStart = func(_ context.Context, _ contracts.ManagedCommandSpec) (string, error) {
		assertLocksFree("start")
		runner.mu.Lock()
		runner.nextSeq++
		id := fmt.Sprintf("lock-term-%d", runner.nextSeq)
		runner.mu.Unlock()
		return id, nil
	}
	runner.onRead = func(_ context.Context, _, _ string) { assertLocksFree("read") }
	runner.onWait = func(_ context.Context, _, _ string) (*int32, string, error) {
		assertLocksFree("wait")
		code := int32(0)
		return &code, "", nil
	}
	runner.onKill = func(_ context.Context, _, _ string) { assertLocksFree("kill") }
	runner.onRelease = func(_ context.Context, _, _ string) { assertLocksFree("release") }

	ctx := context.Background()
	r1, err := handler.CreateTerminal(ctx, acp.CreateTerminalRequest{SessionId: "acp-ext-lock", Command: "sleep", Args: []string{"10"}})
	if err != nil {
		t.Fatalf("CreateTerminal(1) failed: %v", err)
	}
	r2, err := handler.CreateTerminal(ctx, acp.CreateTerminalRequest{SessionId: "acp-ext-lock", Command: "sleep", Args: []string{"10"}})
	if err != nil {
		t.Fatalf("CreateTerminal(2) failed: %v", err)
	}
	if _, err := handler.TerminalOutput(ctx, acp.TerminalOutputRequest{SessionId: "acp-ext-lock", TerminalId: r1.TerminalId}); err != nil {
		t.Fatalf("TerminalOutput failed: %v", err)
	}
	if _, err := handler.WaitForTerminalExit(ctx, acp.WaitForTerminalExitRequest{SessionId: "acp-ext-lock", TerminalId: r1.TerminalId}); err != nil {
		t.Fatalf("WaitForTerminalExit failed: %v", err)
	}
	if _, err := handler.KillTerminal(ctx, acp.KillTerminalRequest{SessionId: "acp-ext-lock", TerminalId: r1.TerminalId}); err != nil {
		t.Fatalf("KillTerminal failed: %v", err)
	}
	// 显式释放 r1，留下 r2 交给 sess.Close() 回收。
	if _, err := handler.ReleaseTerminal(ctx, acp.ReleaseTerminalRequest{SessionId: "acp-ext-lock", TerminalId: r1.TerminalId}); err != nil {
		t.Fatalf("ReleaseTerminal(1) failed: %v", err)
	}

	// 验证并发竞态：在 StartManagedCommand 阻塞期间调用 sess.Close()，派生返回后必须立刻 Release 防孤儿。
	startEntered := make(chan struct{})
	allowStartReturn := make(chan struct{})
	runner.onStart = func(_ context.Context, _ contracts.ManagedCommandSpec) (string, error) {
		assertLocksFree("concurrent-start")
		close(startEntered)
		<-allowStartReturn
		return "orphan-candidate-term", nil
	}

	createErrCh := make(chan error, 1)
	go func() {
		_, cErr := handler.CreateTerminal(ctx, acp.CreateTerminalRequest{SessionId: "acp-ext-lock", Command: "echo"})
		createErrCh <- cErr
	}()

	<-startEntered
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close failed: %v", err)
	}
	close(allowStartReturn)

	if cErr := <-createErrCh; cErr == nil {
		t.Fatal("expected CreateTerminal to fail when session closed mid-spawn")
	}

	runner.mu.Lock()
	released := append([]string(nil), runner.releasedList...)
	runner.mu.Unlock()

	for _, want := range []string{
		"verdor-sess-lock:" + string(r1.TerminalId),
		"verdor-sess-lock:" + string(r2.TerminalId),
		"verdor-sess-lock:orphan-candidate-term",
	} {
		if !slices.Contains(released, want) {
			t.Fatalf("expected %q in released list, got %v", want, released)
		}
	}

	mc.mu.RLock()
	remainingOwners := len(mc.terminalOwners)
	mc.mu.RUnlock()
	if remainingOwners != 0 {
		t.Fatalf("expected 0 residual terminalOwners after Close, got %d", remainingOwners)
	}
}

func TestACPTerminal_ToolCallEmbeddedTerminalSuppressesDuplicateBypass(t *testing.T) {
	wsDir := t.TempDir()
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	runner := newFakeManagedTerminalRunner()

	sess := &acpSession{
		sessionID:             "verdor-sess-dedup",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ACP,
		providerID:            "gemini",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		externalSessionID:     "acp-ext-dedup",
		enableTerminalHost:    true,
		managedTerminal:       runner,
		events:                make(chan contracts.CanonicalEvent, 32),
		toolCalls:             make(map[string]*trackedToolCall),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	sess.initBGTracker(3*time.Second, clk)
	defer sess.closeBGTracker()
	handler := &acpClientHandler{sess: sess}

	// 1. 先通过 terminal/create 创建受管终端。
	termResp, err := handler.CreateTerminal(context.Background(), acp.CreateTerminalRequest{
		SessionId: "acp-ext-dedup",
		Command:   "npm",
		Args:      []string{"run", "dev"},
	})
	if err != nil {
		t.Fatalf("CreateTerminal failed: %v", err)
	}
	termID := string(termResp.TerminalId)

	// 2. 代理先上报普通 bash 工具调用（触发 SourceToolObserved 10s 待晋升定时器）。
	bashName := "bash"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-ext-dedup",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-term-1",
				Name:       &bashName,
				Title:      "Run dev server",
				Kind:       acp.ToolKindExecute,
				RawInput:   json.RawMessage(`{"command":"npm run dev"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCall) failed: %v", err)
	}
	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected 1 pending SourceToolObserved timer before terminal ref arrives, got %d", got)
	}

	// 3. 随后 ToolCallUpdate 携带 ToolCallContent.Terminal{TerminalId} -> 立即 MarkACPManaged 压制旁路定时器！
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-ext-dedup",
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "tc-term-1",
				Content:    acp.PatchSet([]acp.ToolCallContent{acp.ToolTerminalRef(termID)}),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCallUpdate terminal ref) failed: %v", err)
	}
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected SourceToolObserved timer stopped by MarkACPManaged, got %d", got)
	}
	if rec := runner.getRecord(termID); rec == nil || rec.linkedTool != "tc-term-1" {
		t.Fatalf("expected optional LinkManagedTerminalToolCall invoked, got %+v", rec)
	}

	// 推进时钟 10 秒，绝不能产生工具旁路双影 BackgroundTaskUpdated 事件。
	clk.Advance(10 * time.Second)
	for {
		select {
		case ev := <-sess.events:
			if ev.Kind == contracts.CanonicalEventBackgroundTaskUpdated {
				t.Fatalf("unexpected duplicate BackgroundTaskUpdated from suppressed tool bypass: %+v", ev.BackgroundTask)
			}
		default:
			goto doneDrain
		}
	}
doneDrain:

	// 4. 工具调用结束但受管进程仍存活（exitCode == nil）-> 自动调用可选 PromoteManagedTerminal 晋升。
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-ext-dedup",
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "tc-term-1",
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCallUpdate completed) failed: %v", err)
	}
	if rec := runner.getRecord(termID); rec == nil || !rec.promoted {
		t.Fatalf("expected PromoteManagedTerminal invoked for still-running terminal on tool completion, rec=%+v", rec)
	}

	// 5. 若短命令在工具结束前已退出（exitCode != nil），则不得触发 PromoteManagedTerminal。
	shortResp, err := handler.CreateTerminal(context.Background(), acp.CreateTerminalRequest{
		SessionId: "acp-ext-dedup",
		Command:   "echo",
		Args:      []string{"quick"},
	})
	if err != nil {
		t.Fatalf("CreateTerminal(short) failed: %v", err)
	}
	shortID := string(shortResp.TerminalId)
	codeZero := int32(0)
	runner.setOutputAndExit(shortID, "quick\n", false, &codeZero, "")

	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-ext-dedup",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-short-term",
				Name:       &bashName,
				Kind:       acp.ToolKindExecute,
				Status:     acp.ToolCallStatusCompleted,
				Content:    []acp.ToolCallContent{acp.ToolTerminalRef(shortID)},
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(short completed) failed: %v", err)
	}
	if rec := runner.getRecord(shortID); rec == nil || rec.promoted {
		t.Fatalf("expected already-exited short terminal NOT promoted, rec=%+v", rec)
	}
}

func TestACPTerminal_DisabledReturnsMethodNotFound(t *testing.T) {
	wsDir := t.TempDir()
	sess := &acpSession{
		sessionID:          "verdor-sess-disabled",
		workspaceRoot:      wsDir,
		effectiveCWD:       wsDir,
		allowedPaths:       []string{wsDir},
		externalSessionID:  "acp-ext-disabled",
		enableTerminalHost: false,
		managedTerminal:    nil,
	}
	h := &acpClientHandler{sess: sess}
	_, err := h.CreateTerminal(context.Background(), acp.CreateTerminalRequest{
		SessionId: "acp-ext-disabled",
		Command:   "echo",
	})
	var reqErr *acp.RequestError
	if !errors.As(err, &reqErr) || reqErr.Code != -32601 {
		t.Fatalf("expected JSON-RPC MethodNotFound (-32601) when terminal host disabled, got %v", err)
	}
}
