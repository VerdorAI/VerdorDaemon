package external

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 子进程桩与轻量测试夹具（design/0105）
// ==============================

const tempCloneTestHelperEnv = "VERDOR_TEST_TEMP_CLONE_HELPER_MODE"

// TestHelperTempClonePoolProcess 为本文件提供纯 Go 零外部依赖的模拟子进程入口，
// 分别承载池化 Agy ACP 与 Codex app-server（回显每轮 sandboxPolicy.writableRoots）。
func TestHelperTempClonePoolProcess(t *testing.T) {
	mode := os.Getenv(tempCloneTestHelperEnv)
	if mode == "" {
		return
	}
	var args []string
	for i, a := range os.Args {
		if a == "--" {
			args = os.Args[i+1:]
			break
		}
	}
	switch mode {
	case "agy":
		runTempCloneMockAgy(args)
	case "codex":
		runTempCloneMockCodex(args)
	default:
		os.Exit(2)
	}
	os.Exit(0)
}

type tempCloneMockACPAgent struct {
	conn *acp.AgentSideConnection
	mu   sync.Mutex
	seq  int
}

func runTempCloneMockAgy(args []string) {
	for _, a := range args {
		if a == "--version" {
			fmt.Println("1.6.0-mock")
			return
		}
		if a == "--help" || a == "-h" {
			fmt.Println("Usage: agy acp --stdio --gemini-dir --include-default-customizations")
			return
		}
	}
	agent := &tempCloneMockACPAgent{}
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	conn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	agent.conn = conn
	<-conn.Done()
}

func (a *tempCloneMockACPAgent) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	return acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersionNumber,
		AgentCapabilities: acp.AgentCapabilities{
			LoadSession:     true,
			McpCapabilities: acp.McpCapabilities{Http: true},
			SessionCapabilities: acp.SessionCapabilities{
				Close:  &acp.SessionCloseCapabilities{},
				Resume: &acp.SessionResumeCapabilities{},
			},
		},
	}, nil
}

func (a *tempCloneMockACPAgent) NewSession(context.Context, acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	a.mu.Lock()
	a.seq++
	id := acp.SessionId(fmt.Sprintf("tc-sess-%d-%d", os.Getpid(), a.seq))
	a.mu.Unlock()
	return acp.NewSessionResponse{SessionId: id}, nil
}

func (a *tempCloneMockACPAgent) Prompt(ctx context.Context, req acp.PromptRequest) (acp.PromptResponse, error) {
	if a.conn != nil {
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(fmt.Sprintf("pid=%d", os.Getpid())),
		})
	}
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

func (*tempCloneMockACPAgent) Authenticate(context.Context, acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	return acp.AuthenticateResponse{}, nil
}
func (*tempCloneMockACPAgent) Logout(context.Context, acp.LogoutRequest) (acp.LogoutResponse, error) {
	return acp.LogoutResponse{}, nil
}
func (*tempCloneMockACPAgent) LoadSession(context.Context, acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	return acp.LoadSessionResponse{}, nil
}
func (*tempCloneMockACPAgent) ResumeSession(context.Context, acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	return acp.ResumeSessionResponse{}, nil
}
func (*tempCloneMockACPAgent) CloseSession(context.Context, acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}
func (*tempCloneMockACPAgent) DeleteSession(context.Context, acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	return acp.DeleteSessionResponse{}, nil
}
func (*tempCloneMockACPAgent) ListSessions(context.Context, acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}
func (*tempCloneMockACPAgent) Cancel(context.Context, acp.CancelNotification) error { return nil }
func (*tempCloneMockACPAgent) SetSessionMode(context.Context, acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	return acp.SetSessionModeResponse{}, nil
}
func (*tempCloneMockACPAgent) SetSessionConfigOption(context.Context, acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	return acp.SetSessionConfigOptionResponse{}, nil
}

func runTempCloneMockCodex(args []string) {
	for _, a := range args {
		if a == "--version" {
			fmt.Println("codex-cli 0.174.0")
			return
		}
		if a == "--help" || a == "-h" {
			fmt.Println("Usage: codex app-server --listen stdio:// -c, --config <k=v>")
			return
		}
	}
	enc := json.NewEncoder(os.Stdout)
	send := func(v any) { _ = enc.Encode(v) }
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	turnSeq := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		var msg codexRPCMessage
		if line == "" || json.Unmarshal([]byte(line), &msg) != nil {
			continue
		}
		switch msg.Method {
		case "initialize":
			send(map[string]any{"id": msg.ID, "result": map[string]any{"userAgent": "codex/0.174.0", "codexHome": os.Getenv("CODEX_HOME")}})
		case "model/list":
			send(map[string]any{"id": msg.ID, "result": map[string]any{"data": []map[string]any{
				{"id": "gpt-5.4", "model": "gpt-5.4", "displayName": "GPT-5.4", "isDefault": true, "defaultReasoningEffort": "high"},
			}}})
		case "account/read":
			send(map[string]any{"id": msg.ID, "result": map[string]any{"account": map[string]any{"type": "chatgpt"}, "requiresOpenaiAuth": true}})
		case "thread/start":
			send(map[string]any{"id": msg.ID, "result": map[string]any{"thread": map[string]any{"id": "thr-tc-1", "model": "gpt-5.4"}}})
		case "turn/start":
			var p codexTurnStartParams
			_ = json.Unmarshal(msg.Params, &p)
			turnSeq++
			tid := fmt.Sprintf("codex-turn-%d", turnSeq)
			rootsJSON, _ := json.Marshal(p.SandboxPolicy.WritableRoots)
			send(map[string]any{"id": msg.ID, "result": map[string]any{"turn": map[string]any{"id": tid, "status": "inProgress"}}})
			send(map[string]any{"method": "turn/started", "params": map[string]any{"threadId": p.ThreadID, "turn": map[string]any{"id": tid}}})
			send(map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"threadId": p.ThreadID, "turnId": tid, "itemId": "am-roots", "delta": string(rootsJSON)}})
			send(map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": p.ThreadID, "turn": map[string]any{"id": tid, "status": "completed"}}})
		}
	}
}

type tempCloneTestConfigManager struct {
	contracts.ConfigManager
	paths contracts.Paths
}

func (m *tempCloneTestConfigManager) Paths() contracts.Paths { return m.paths }
func (*tempCloneTestConfigManager) Settings(context.Context) (*contracts.SettingsConfig, error) {
	return &contracts.SettingsConfig{}, nil
}

func newTempCloneTestDeps(t *testing.T) (harness.DriverDeps, contracts.Paths) {
	t.Helper()
	base := t.TempDir()
	paths := contracts.Paths{
		HomeDir:   filepath.Join(base, "home"),
		DaemonDir: filepath.Join(base, "daemon"),
		StateDir:  filepath.Join(base, "daemon", "state"),
	}
	sup, err := supervisor.NewProcessSupervisor(paths.StateDir, "test-epoch")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(150 * time.Millisecond)
	return harness.DriverDeps{Config: &tempCloneTestConfigManager{paths: paths}, Supervisor: sup}, paths
}

func writeTempCloneHelperWrapper(t *testing.T, mode string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("unix shell wrapper test skipped on windows")
	}
	scriptPath := filepath.Join(t.TempDir(), "mock-tc-"+mode+".sh")
	script := fmt.Sprintf("#!/bin/sh\nexport %s=%q\nexec %q -test.run=^TestHelperTempClonePoolProcess$ -- \"$@\"\n",
		tempCloneTestHelperEnv, mode, os.Args[0])
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write wrapper %s: %v", mode, err)
	}
	return scriptPath
}

func openTempCloneAgySession(t *testing.T, drv *AntigravityDriver, deps harness.DriverDeps, cfg *contracts.HarnessConfigEntry, ws, sid, projID string, hasTempClone bool) contracts.HarnessSession {
	t.Helper()
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID: sid, ProjectID: projID, WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity",
		HasTempCloneMount: hasTempClone,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open(%s): %v", sid, err)
	}
	return sess
}

func collectTempCloneTurnText(t *testing.T, sess contracts.HarnessSession, turnID, prompt string) string {
	t.Helper()
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{TurnID: turnID, Prompt: prompt}); err != nil {
		t.Fatalf("StartTurn(%s): %v", turnID, err)
	}
	var sb strings.Builder
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-sess.Events():
			if !ok {
				t.Fatalf("events closed before turn %s settled", turnID)
			}
			if ev.Kind == contracts.CanonicalEventTextDelta {
				sb.WriteString(ev.TextDelta)
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatalf("turn %s failed: status=%v err=%q", turnID, ev.TurnStatus, ev.ErrorMessage)
				}
				return sb.String()
			}
		case <-deadline:
			t.Fatalf("timed out waiting for turn %s", turnID)
		}
	}
}

type spyTempCloneCloserStrategy struct {
	name      string
	calledIDs []string
	returnErr error
}

func (s *spyTempCloneCloserStrategy) Name() string { return s.name }
func (*spyTempCloneCloserStrategy) Probe(context.Context, *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{Available: true}
}
func (*spyTempCloneCloserStrategy) Open(context.Context, contracts.OpenSessionOptions, *contracts.HarnessConfigEntry, harness.DriverDeps) (contracts.HarnessSession, error) {
	return nil, contracts.ErrUnsupported
}
func (s *spyTempCloneCloserStrategy) ForceCloseIsolatedTempCloneBucket(_ context.Context, projectID string) error {
	s.calledIDs = append(s.calledIDs, projectID)
	return s.returnErr
}

// ==============================
// 1. 双入口隔离桶路由与普通项目桶隔离验证
// ==============================

func TestTempCloneAntigravityDualEntryBucketScopeIsolation(t *testing.T) {
	ctx := context.Background()
	mockBin := writeTempCloneHelperWrapper(t, "agy")
	ws := t.TempDir()
	deps, _ := newTempCloneTestDeps(t)
	cfg := &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockBin}

	wsScope := resolveAntigravityWorkspaceScope("", ws, ws, true)
	if !strings.HasPrefix(wsScope, isolatedTempCloneScopePrefix+"ws:") {
		t.Fatalf("expected isolated ws fallback scope, got %q", wsScope)
	}
	if normalWS := resolveAntigravityWorkspaceScope("", ws, ws, false); normalWS == wsScope || !strings.HasPrefix(normalWS, "ws:") {
		t.Fatalf("expected distinct ws scopes: normal=%q isolated=%q", normalWS, wsScope)
	}

	optsIso := contracts.OpenSessionOptions{
		SessionID: "s-iso", ProjectID: "proj-a", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, HasTempCloneMount: true,
	}
	optsNorm := optsIso
	optsNorm.HasTempCloneMount = false

	// 入口 1（系统 agy）与入口 2（托管 manifest）双入口均必须产出隔离作用域与独立哈希。
	sysIso, err := prepareAntigravityACPLaunchPlanWithProxy(ctx, mockBin, optsIso, cfg, deps, nil)
	if err != nil {
		t.Fatalf("sys isolated plan: %v", err)
	}
	sysNorm, err := prepareAntigravityACPLaunchPlanWithProxy(ctx, mockBin, optsNorm, cfg, deps, nil)
	if err != nil {
		t.Fatalf("sys normal plan: %v", err)
	}
	manifest := &ManagedAgentManifest{EntryCmd: mockBin, Version: "1.6.0-mock"}
	mgdIso, err := prepareManagedAntigravityACPLaunchPlanWithProxy(ctx, manifest, optsIso, cfg, deps, nil)
	if err != nil {
		t.Fatalf("managed isolated plan: %v", err)
	}
	mgdNorm, err := prepareManagedAntigravityACPLaunchPlanWithProxy(ctx, manifest, optsNorm, cfg, deps, nil)
	if err != nil {
		t.Fatalf("managed normal plan: %v", err)
	}

	for name, pair := range map[string][2]ACPBucketKey{
		"system":  {sysIso.acquireReq.Key, sysNorm.acquireReq.Key},
		"managed": {mgdIso.acquireReq.Key, mgdNorm.acquireReq.Key},
	} {
		if pair[0].WorkspaceScope != "isolated_temp_clone:proj-a" || pair[1].WorkspaceScope != "project:proj-a" {
			t.Fatalf("%s scopes unexpected: iso=%q norm=%q", name, pair[0].WorkspaceScope, pair[1].WorkspaceScope)
		}
		if pair[0].Hash() == pair[1].Hash() {
			t.Fatalf("%s isolated and normal bucket hashes must differ", name)
		}
	}
	if lbl := formatACPBucketScopeLabel(sysIso.acquireReq.Key); !strings.Contains(lbl, "isolated_temp_clone:proj-a") {
		t.Fatalf("expected isolated scope label, got %q", lbl)
	}
}

// ==============================
// 2. 精准关闭独立桶（活跃/排空）与 Registry / StrategyDriver 转发
// ==============================

func TestTempCloneForceCloseIsolatedBucketPrecisionAndForwarding(t *testing.T) {
	ctx := context.Background()
	mockBin := writeTempCloneHelperWrapper(t, "agy")
	ws := t.TempDir()
	deps, paths := newTempCloneTestDeps(t)
	drv := NewAntigravityDriverWithDir(paths.DaemonDir)
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })
	cfg := &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockBin}

	sIsoA := openTempCloneAgySession(t, drv, deps, cfg, ws, "s-iso-a", "proj-a", true)
	defer func() { _ = sIsoA.Close(context.Background()) }()
	sNormB := openTempCloneAgySession(t, drv, deps, cfg, ws, "s-norm-b", "proj-b", false)
	defer func() { _ = sNormB.Close(context.Background()) }()
	sIsoB := openTempCloneAgySession(t, drv, deps, cfg, ws, "s-iso-b", "proj-b", true)
	defer func() { _ = sIsoB.Close(context.Background()) }()

	if drv.LivePooledProcessCount() != 3 {
		t.Fatalf("expected 3 live processes, got %d", drv.LivePooledProcessCount())
	}
	metaNormB := sNormB.(contracts.PoolMetadataSession).PoolMetadata()
	metaIsoB := sIsoB.(contracts.PoolMetadataSession).PoolMetadata()

	var connIsoA *acpMuxConnection
	drv.muxPool().mu.RLock()
	for k, b := range drv.muxPool().buckets {
		if k.WorkspaceScope == "isolated_temp_clone:proj-a" && len(b.conns) == 1 {
			connIsoA = b.conns[0]
		}
	}
	drv.muxPool().mu.RUnlock()
	if connIsoA == nil {
		t.Fatal("missing isolated_temp_clone:proj-a connection in pool")
	}

	if err := drv.ForceCloseIsolatedTempCloneBucket(ctx, "  "); err != nil || drv.LivePooledProcessCount() != 3 {
		t.Fatalf("blank projectID should be no-op, err=%v live=%d", err, drv.LivePooledProcessCount())
	}
	if err := drv.ForceCloseIsolatedTempCloneBucket(ctx, "proj-a"); err != nil {
		t.Fatalf("ForceCloseIsolatedTempCloneBucket(proj-a): %v", err)
	}
	select {
	case <-connIsoA.watchDone:
	default:
		t.Fatal("isolated_temp_clone:proj-a OS process must exit before ForceClose returns")
	}
	if drv.LivePooledProcessCount() != 2 {
		t.Fatalf("expected 2 surviving processes, got %d", drv.LivePooledProcessCount())
	}
	if got := collectTempCloneTurnText(t, sNormB, "t-nb", "ping"); got != fmt.Sprintf("pid=%d", metaNormB.OSPID) {
		t.Fatalf("project:proj-b affected: got %q want pid=%d", got, metaNormB.OSPID)
	}
	if got := collectTempCloneTurnText(t, sIsoB, "t-ib", "ping"); got != fmt.Sprintf("pid=%d", metaIsoB.OSPID) {
		t.Fatalf("isolated_temp_clone:proj-b affected: got %q want pid=%d", got, metaIsoB.OSPID)
	}

	// 将剩余两桶转入 draining 后经 Registry 与 StrategyDriver 精准关闭 proj-b 隔离桶，验证 draining 路径同样精确隔离。
	drv.InvalidatePool()
	spyStrat := &spyTempCloneCloserStrategy{name: "spy-acp"}
	stratDrv := harness.NewStrategyDriver(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, "spy-acp", nil, spyStrat)
	reg := harness.NewRegistry(deps, drv, stratDrv)
	if err := reg.ForceCloseIsolatedTempCloneBucket(ctx, "proj-b"); err != nil {
		t.Fatalf("Registry.ForceCloseIsolatedTempCloneBucket(proj-b): %v", err)
	}
	if drv.LivePooledProcessCount() != 1 || !slices.Equal(spyStrat.calledIDs, []string{"proj-b"}) {
		t.Fatalf("unexpected state after Registry forward: live=%d spy=%v", drv.LivePooledProcessCount(), spyStrat.calledIDs)
	}
	if got := collectTempCloneTurnText(t, sNormB, "t-nb-2", "ping"); got != fmt.Sprintf("pid=%d", metaNormB.OSPID) {
		t.Fatalf("project:proj-b must survive isolated proj-b close: got %q", got)
	}

	boomErr := errors.New("boom-close")
	errSD := harness.NewStrategyDriver(corev1.HarnessKind_HARNESS_KIND_CODEX, "err-acp", nil, &spyTempCloneCloserStrategy{name: "err-acp", returnErr: boomErr})
	if err := errSD.ForceCloseIsolatedTempCloneBucket(ctx, "proj-err"); !errors.Is(err, boomErr) {
		t.Fatalf("expected StrategyDriver error propagation, got %v", err)
	}
}

// ==============================
// 3. EvictIdle 15s 隔离桶快收与 Codex writableRoots 零重启刷新
// ==============================

func TestTempCloneIsolatedBucketFastEvictIdle(t *testing.T) {
	ctx := context.Background()
	mockBin := writeTempCloneHelperWrapper(t, "agy")
	ws := t.TempDir()
	deps, paths := newTempCloneTestDeps(t)
	drv := NewAntigravityDriverWithDir(paths.DaemonDir)
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })
	cfg := &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockBin}

	sFast := openTempCloneAgySession(t, drv, deps, cfg, ws, "s-fast", "proj-fast", true)
	sNorm := openTempCloneAgySession(t, drv, deps, cfg, ws, "s-norm", "proj-normal", false)
	_ = sFast.Close(ctx)
	_ = sNorm.Close(ctx)

	setAllIdleAge := func(age time.Duration) {
		ts := time.Now().Add(-age)
		drv.muxPool().mu.RLock()
		for _, b := range drv.muxPool().buckets {
			for _, c := range b.conns {
				c.mu.Lock()
				c.emptySince = ts
				c.mu.Unlock()
			}
		}
		drv.muxPool().mu.RUnlock()
	}

	setAllIdleAge(5 * time.Second)
	if evicted := drv.EvictIdlePooledProcesses(ctx, 5*time.Minute, 0); evicted != 0 || drv.LivePooledProcessCount() != 2 {
		t.Fatalf("expected 0 evicted at 5s idle, got evicted=%d live=%d", evicted, drv.LivePooledProcessCount())
	}
	setAllIdleAge(20 * time.Second)
	if evicted := drv.EvictIdlePooledProcesses(ctx, 5*time.Minute, 0); evicted != 1 || drv.LivePooledProcessCount() != 1 {
		t.Fatalf("expected 1 isolated bucket evicted at 20s idle, got evicted=%d live=%d", evicted, drv.LivePooledProcessCount())
	}
	snaps := drv.SnapshotLiveHarnessPools()
	if len(snaps) != 1 || !strings.Contains(snaps[0].BucketScopeLabel, "project:proj-normal") {
		t.Fatalf("expected only project:proj-normal surviving, got %+v", snaps)
	}
}

func TestCodexWritableRootsDynamicRefreshForTempCloneAndWorktree(t *testing.T) {
	ctx := context.Background()
	mockBin := writeTempCloneHelperWrapper(t, "codex")
	deps, paths := newTempCloneTestDeps(t)
	projCWD, mainRepo, worktreeDir, promotedDir := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	tempCloneDir, gitCommonDir := filepath.Join(projCWD, "upstream-ref"), filepath.Join(mainRepo, ".git")
	if err := os.MkdirAll(filepath.Join(paths.HomeDir, ".codex"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(paths.HomeDir, ".codex", "auth.json"), []byte(`{"auth_mode":"chatgpt"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	drv := NewCodexDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "cx-tc-1", EffectiveCWD: projCWD, SandboxAllowedPaths: []string{mainRepo},
		MCPBridge: &contracts.MCPBridgeSpec{ServerName: "verdor", EndpointURL: "http://127.0.0.1:18080/mcp", Token: "cx-tc-tok"},
	}, &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockBin, IsolationMode: contracts.HarnessIsolationModeVerdorManaged}, deps)
	if err != nil {
		t.Fatalf("Codex Open: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	syncable := sess.(contracts.WorkspaceSyncableSession)
	meta1, thread1 := sess.(contracts.PoolMetadataSession).PoolMetadata(), sess.ExternalSessionID()
	parseRoots := func(raw string) []string {
		var roots []string
		if err := json.Unmarshal([]byte(raw), &roots); err != nil {
			t.Fatalf("unmarshal writableRoots %q: %v", raw, err)
		}
		return roots
	}

	roots1 := parseRoots(collectTempCloneTurnText(t, sess, "cx-t1", "roots-1"))
	if !slices.Contains(roots1, projCWD) || !slices.Contains(roots1, mainRepo) {
		t.Fatalf("turn 1 writableRoots missing initial roots: %v", roots1)
	}
	expanded := []string{mainRepo, tempCloneDir, worktreeDir, gitCommonDir}
	if syncable.NeedsWorkspaceReopen(expanded) {
		t.Fatal("Codex must not require workspace reopen when writableRoots expand")
	}
	syncable.UpdateSandboxAllowedPaths(expanded)
	roots2 := parseRoots(collectTempCloneTurnText(t, sess, "cx-t2", "roots-2"))
	meta2 := sess.(contracts.PoolMetadataSession).PoolMetadata()
	if meta2.OSPID != meta1.OSPID || sess.ExternalSessionID() != thread1 || drv.LivePooledProcessCount() != 1 {
		t.Fatalf("expected zero-restart same Codex process/thread: before=(%d,%s) after=(%d,%s) live=%d",
			meta1.OSPID, thread1, meta2.OSPID, sess.ExternalSessionID(), drv.LivePooledProcessCount())
	}
	for _, want := range []string{projCWD, mainRepo, tempCloneDir, worktreeDir, gitCommonDir} {
		if !slices.Contains(roots2, want) {
			t.Fatalf("turn 2 writableRoots missing %q: %v", want, roots2)
		}
	}

	syncable.UpdateSandboxAllowedPaths([]string{mainRepo, promotedDir, worktreeDir, gitCommonDir})
	roots3 := parseRoots(collectTempCloneTurnText(t, sess, "cx-t3", "roots-3"))
	if !slices.Contains(roots3, promotedDir) || slices.Contains(roots3, tempCloneDir) {
		t.Fatalf("turn 3 writableRoots expected promotedDir and no stale tempCloneDir: %v", roots3)
	}

	// 验证共享 codexMuxConn 使用独立中性临时目录作为进程 CWD，绝不锁死会话虚拟项目目录 projCWD（Daemon NEW-02b）。
	drv.muxPool().mu.Lock()
	var checkedConn int
	for _, conn := range drv.muxPool().buckets {
		if conn != nil {
			checkedConn++
			if strings.TrimSpace(conn.poolWorkDir) == "" || conn.poolWorkDir == projCWD {
				drv.muxPool().mu.Unlock()
				t.Fatalf("expected neutral codex poolWorkDir != projCWD (%q), got %q", projCWD, conn.poolWorkDir)
			}
		}
	}
	drv.muxPool().mu.Unlock()
	if checkedConn == 0 {
		t.Fatal("expected at least 1 active pooled codex connection")
	}
}

// ==============================
// 4. ACPProfileDriver / ACPDriver 隔离桶路由与精准关闭验证（Daemon NEW-02b）
// ==============================

func TestTempCloneACPProfileAndACPDriverIsolatedBucketAndForceClose(t *testing.T) {
	ctx := context.Background()
	mockBin := writeTempCloneHelperWrapper(t, "agy")
	ws := t.TempDir()
	deps, paths := newTempCloneTestDeps(t)
	cfg := &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockBin}

	// 1. ACPProfileDriver：HasTempCloneMount=true 路由 isolated_temp_clone:<projectID> 并响应精准关闭。
	profDrv := NewACPProfileDriver(ACPProviderProfile{
		ProviderID:         "mock-featured-acp",
		DisplayName:        "Mock Featured ACP",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
	}, paths.DaemonDir)
	t.Cleanup(func() { _ = profDrv.ClosePool(context.Background()) })
	var _ contracts.TempCloneBucketCloser = profDrv

	profIsoPlan, err := profDrv.prepareLaunchPlan(ctx, contracts.OpenSessionOptions{
		SessionID: "prof-iso", ProjectID: "proj-prof-a", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: true,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("ACPProfileDriver prepareLaunchPlan(iso): %v", err)
	}
	profNormPlan, err := profDrv.prepareLaunchPlan(ctx, contracts.OpenSessionOptions{
		SessionID: "prof-norm", ProjectID: "proj-prof-b", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: false,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("ACPProfileDriver prepareLaunchPlan(norm): %v", err)
	}
	if profIsoPlan.acquireReq.Key.WorkspaceScope != "isolated_temp_clone:proj-prof-a" || profNormPlan.acquireReq.Key.WorkspaceScope != "" {
		t.Fatalf("unexpected ACPProfileDriver scopes: iso=%q norm=%q", profIsoPlan.acquireReq.Key.WorkspaceScope, profNormPlan.acquireReq.Key.WorkspaceScope)
	}

	psIso, err := profDrv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "prof-iso", ProjectID: "proj-prof-a", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: true,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("ACPProfileDriver Open(iso): %v", err)
	}
	defer func() { _ = psIso.Close(context.Background()) }()
	psNorm, err := profDrv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "prof-norm", ProjectID: "proj-prof-b", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: false,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("ACPProfileDriver Open(norm): %v", err)
	}
	defer func() { _ = psNorm.Close(context.Background()) }()
	if profDrv.LivePooledProcessCount() != 2 {
		t.Fatalf("ACPProfileDriver LivePooledProcessCount = %d, want 2", profDrv.LivePooledProcessCount())
	}
	metaProfNorm := psNorm.(contracts.PoolMetadataSession).PoolMetadata()
	if err := profDrv.ForceCloseIsolatedTempCloneBucket(ctx, "proj-prof-a"); err != nil {
		t.Fatalf("ACPProfileDriver ForceCloseIsolatedTempCloneBucket: %v", err)
	}
	if profDrv.LivePooledProcessCount() != 1 {
		t.Fatalf("ACPProfileDriver surviving processes = %d, want 1", profDrv.LivePooledProcessCount())
	}
	if got := collectTempCloneTurnText(t, psNorm, "t-prof-norm", "ping"); got != fmt.Sprintf("pid=%d", metaProfNorm.OSPID) {
		t.Fatalf("ACPProfileDriver normal bucket impacted: got %q want pid=%d", got, metaProfNorm.OSPID)
	}

	// 2. 通用 ACPDriver：HasTempCloneMount=true 路由 isolated_temp_clone:<projectID> 并响应精准关闭。
	acpDrv := NewACPDriver()
	t.Cleanup(func() { _ = acpDrv.ClosePool(context.Background()) })
	var _ contracts.TempCloneBucketCloser = acpDrv

	acpIsoPlan, err := prepareACPLaunchPlanWithProxy(ctx, contracts.OpenSessionOptions{
		SessionID: "acp-iso", ProjectID: "proj-acp-a", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: true,
	}, cfg, deps, nil)
	if err != nil {
		t.Fatalf("ACPDriver prepareACPLaunchPlan(iso): %v", err)
	}
	acpNormPlan, err := prepareACPLaunchPlanWithProxy(ctx, contracts.OpenSessionOptions{
		SessionID: "acp-norm", ProjectID: "proj-acp-b", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: false,
	}, cfg, deps, nil)
	if err != nil {
		t.Fatalf("ACPDriver prepareACPLaunchPlan(norm): %v", err)
	}
	if acpIsoPlan.acquireReq.Key.WorkspaceScope != "isolated_temp_clone:proj-acp-a" || acpNormPlan.acquireReq.Key.WorkspaceScope != "" {
		t.Fatalf("unexpected ACPDriver scopes: iso=%q norm=%q", acpIsoPlan.acquireReq.Key.WorkspaceScope, acpNormPlan.acquireReq.Key.WorkspaceScope)
	}

	asIso, err := acpDrv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "acp-iso", ProjectID: "proj-acp-a", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: true,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("ACPDriver Open(iso): %v", err)
	}
	defer func() { _ = asIso.Close(context.Background()) }()
	asNorm, err := acpDrv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "acp-norm", ProjectID: "proj-acp-b", WorkspaceRoot: ws, EffectiveCWD: ws,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, HasTempCloneMount: false,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("ACPDriver Open(norm): %v", err)
	}
	defer func() { _ = asNorm.Close(context.Background()) }()
	if acpDrv.LivePooledProcessCount() != 2 {
		t.Fatalf("ACPDriver LivePooledProcessCount = %d, want 2", acpDrv.LivePooledProcessCount())
	}
	metaACPNorm := asNorm.(contracts.PoolMetadataSession).PoolMetadata()
	if err := acpDrv.ForceCloseIsolatedTempCloneBucket(ctx, "proj-acp-a"); err != nil {
		t.Fatalf("ACPDriver ForceCloseIsolatedTempCloneBucket: %v", err)
	}
	if acpDrv.LivePooledProcessCount() != 1 {
		t.Fatalf("ACPDriver surviving processes = %d, want 1", acpDrv.LivePooledProcessCount())
	}
	if got := collectTempCloneTurnText(t, asNorm, "t-acp-norm", "ping"); got != fmt.Sprintf("pid=%d", metaACPNorm.OSPID) {
		t.Fatalf("ACPDriver normal bucket impacted: got %q want pid=%d", got, metaACPNorm.OSPID)
	}
}
