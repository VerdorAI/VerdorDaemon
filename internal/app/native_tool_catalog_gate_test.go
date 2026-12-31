package app

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/automation"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/browser"
	"github.com/VerdorAI/VerdorDaemon/internal/computer"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestDefaultMCPBridgeStaticBuiltinCatalog63Gate(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	cfgMgr, err := config.NewManager(
		config.WithHomeDir(tmpDir),
		config.WithVerdorHome(filepath.Join(tmpDir, ".verdor")),
		config.WithMachineID("gate-test-machine"),
		config.WithHostname("gate-test-host"),
	)
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	store, err := storage.Open(filepath.Join(tmpDir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:  store,
		Config: cfgMgr,
	})
	defer func() { _ = pool.Close(ctx) }()

	casStore, err := artifact.NewCASStore(filepath.Join(tmpDir, "artifacts"))
	if err != nil {
		t.Fatalf("artifact.NewCASStore: %v", err)
	}
	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:        "daemon_gate",
		ArtifactRepo:    store,
		CommentRepo:     store,
		BlobStore:       casStore,
		SessionResolver: pool,
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	artTools, err := mcpbridge.NewArtifactToolProvider(mcpbridge.ArtifactToolProviderOptions{
		Service:  artSvc,
		Resolver: pool,
	})
	if err != nil {
		t.Fatalf("NewArtifactToolProvider: %v", err)
	}
	autoSvc, err := automation.NewService(automation.ServiceOptions{
		Repo:        store,
		SecretStore: automation.NewSecretStore(tmpDir),
	})
	if err != nil {
		t.Fatalf("automation.NewService: %v", err)
	}

	bgMgr := background.NewBackgroundManager(background.ManagerConfig{DaemonEpoch: "gate_epoch"})
	rt := &Runtime{
		deps: RuntimeDeps{
			Config:        cfgMgr,
			Store:         store,
			DaemonVersion: "test",
		},
		skills:         skills.NewRegistry(skills.Options{}),
		corePool:       pool,
		background:     bgMgr,
		mcpToolAdapter: daemon.NewDaemonMCPToolAdapter(pool),
		browserHub:     browser.NewClientBridgeHub(browser.BridgeHubOptions{ConfigManager: cfgMgr}),
		computerHub:    computer.NewBridgeHub(computer.BridgeHubOptions{ConfigManager: cfgMgr}),
		artifactTools:  artTools,
		automationSvc:  autoSvc,
	}

	bridge, extPool, err := rt.buildDefaultMCPBridge()
	if err != nil {
		t.Fatalf("buildDefaultMCPBridge: %v", err)
	}
	defer func() {
		if extPool != nil {
			_ = extPool.Close(ctx)
		}
		if bridge != nil {
			_ = bridge.Close(ctx)
		}
	}()
	if rt.mcpRouter == nil {
		t.Fatal("expected buildDefaultMCPBridge to bind rt.mcpRouter")
	}

	// 1. 静态全集校验：全部 BuiltinToolEnumerator 汇总必须精确等于 64 项，且与 nativetool.AllSpecs() 双向完全一致。
	builtinDefs := rt.mcpRouter.AllBuiltinToolDefinitions()
	specs := nativetool.AllSpecs()
	if len(specs) != 64 {
		t.Fatalf("expected 64 canonical specs in nativetool catalog, got %d", len(specs))
	}
	if len(builtinDefs) != 64 {
		t.Fatalf("expected 64 static builtin tools from buildDefaultMCPBridge, got %d", len(builtinDefs))
	}

	seen := make(map[string]struct{}, len(builtinDefs))
	for _, def := range builtinDefs {
		if err := nativetool.ValidateBuiltinRegistration(def.Name); err != nil {
			t.Fatalf("ValidateBuiltinRegistration(%q) failed: %v", def.Name, err)
		}
		if _, dup := seen[def.Name]; dup {
			t.Fatalf("duplicate builtin tool definition %q", def.Name)
		}
		seen[def.Name] = struct{}{}
	}
	for _, spec := range specs {
		if _, ok := seen[spec.CanonicalName]; !ok {
			t.Fatalf("canonical builtin tool %q missing from buildDefaultMCPBridge enumerators", spec.CanonicalName)
		}
	}

	// 2. 验证 NativeToolEvent.LogValue() 在 slog JSON 输出中绝不泄露 RawArgsJSON 敏感明文。
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	logger.Info("native_tool_event", "event", contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventCompleted,
		SessionID:     "sess_log_check",
		ExecutionID:   "nt_log_1",
		CanonicalName: "verdor_browser_fill",
		RawArgsJSON:   `{"ref":"e1","value":"TOP_SECRET_PASSWORD_XYZ"}`,
	})
	if strings.Contains(logBuf.String(), "TOP_SECRET_PASSWORD_XYZ") {
		t.Fatalf("slog leaked RawArgsJSON secret plaintext: %s", logBuf.String())
	}
}

func TestNativeTool32WayConcurrentRaceNoDeadlockOrGhostCards(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tmpDir := t.TempDir()
	store, err := storage.Open(filepath.Join(tmpDir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	hProv := &gateHarnessProvider{}
	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:     store,
		Harnesses: hProv,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:         "Race Stress Session",
		WorkspaceRoot: tmpDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessID := createResp.GetSession().GetSessionId()
	hSess := hProv.lastSession()
	if hSess == nil {
		t.Fatal("expected test harness session opened")
	}

	// 发起一轮运行中的回合，让主线 ToolCall 与 32 路并发旁路事件真正竞争交错。
	const turnID = "turn_race_1"
	const matchedToolCount = 12
	var wg sync.WaitGroup
	var errCount atomic.Int32

	// A. 12 路并行发送已匹配的第一方工具（Harness + Native 双平面交错），不应生成任何 synthetic 幽灵卡。
	for i := range matchedToolCount {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			tcID := fmt.Sprintf("tc_race_%d", idx)
			execID := fmt.Sprintf("nt_race_%d", idx)
			rawArgs := fmt.Sprintf(`{"title":"Doc %d","type_name":"document","content":"# body %d"}`, idx, idx)
			hSess.emit(contracts.CanonicalEvent{
				Kind:       contracts.CanonicalEventToolCallStarted,
				TurnID:     turnID,
				ToolCallID: tcID,
				ToolName:   "mcp__verdor-core__verdor_artifact_create",
				InputJSON:  rawArgs,
			})
			meta := &corev1.ToolInvocationMeta{
				Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
				CanonicalName:     "verdor_artifact_create",
				ServerId:          "verdor",
				NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
				NativeAction:      "create",
				NativeExecutionId: execID,
				Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING,
			}
			pool.DispatchNativeToolEvent(contracts.NativeToolEvent{
				Kind:          contracts.NativeToolEventStarted,
				SessionID:     sessID,
				TurnID:        turnID,
				ToolCallID:    tcID,
				ExecutionID:   execID,
				CanonicalName: "verdor_artifact_create",
				RawArgsJSON:   rawArgs,
				Meta:          meta,
			})
			doneMeta := &corev1.ToolInvocationMeta{
				Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
				CanonicalName:     "verdor_artifact_create",
				ServerId:          "verdor",
				NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
				NativeAction:      "create",
				NativeExecutionId: execID,
				Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
				Detail: &corev1.ToolInvocationMeta_Artifact{
					Artifact: &corev1.ArtifactToolDetail{
						Action:     corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_CREATE,
						ArtifactId: fmt.Sprintf("art_race_%d", idx),
						Title:      fmt.Sprintf("Doc %d", idx),
						Version:    1,
					},
				},
			}
			pool.DispatchNativeToolEvent(contracts.NativeToolEvent{
				Kind:          contracts.NativeToolEventCompleted,
				SessionID:     sessID,
				TurnID:        turnID,
				ToolCallID:    tcID,
				ExecutionID:   execID,
				CanonicalName: "verdor_artifact_create",
				RawArgsJSON:   rawArgs,
				Meta:          doneMeta,
			})
			hSess.emit(contracts.CanonicalEvent{
				Kind:       contracts.CanonicalEventToolCallCompleted,
				TurnID:     turnID,
				ToolCallID: tcID,
				ToolName:   "mcp__verdor-core__verdor_artifact_create",
				Output:     `{"ok":true}`,
			})
		}()
	}

	// B. 8 路并行向不存在/休眠会话投递 NativeToolEvent（验证 RLock 快路径安全丢弃，零死锁）。
	for i := range 8 {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 10 {
				pool.DispatchNativeToolEvent(contracts.NativeToolEvent{
					Kind:          contracts.NativeToolEventUpdated,
					SessionID:     fmt.Sprintf("ghost_sess_%d", idx),
					ExecutionID:   fmt.Sprintf("nt_ghost_%d_%d", idx, j),
					CanonicalName: "verdor_browser_click",
				})
			}
		}()
	}

	// C. 6 路并行高频查询 GetSessionSnapshot（验证并发水合与 Actor 读取零竞争）。
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				if _, sErr := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessID}); sErr != nil {
					errCount.Add(1)
				}
			}
		}()
	}

	// D. 6 路并行触发外部审批挂起与极速取消（验证 AuthorizeBrowserTool + registerAndPublishExternalApproval 零死锁）。
	for i := range 6 {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			apCtx, apCancel := context.WithTimeout(ctx, 40*time.Millisecond)
			defer apCancel()
			_, _, _ = pool.AuthorizeBrowserTool(
				apCtx,
				sessID,
				"verdor_browser_evaluate",
				fmt.Sprintf("eval %d", idx),
				`{"expression":"1+1"}`,
			)
		}()
	}

	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("unexpected GetSessionSnapshot errors during 32-way race: %d", errCount.Load())
	}

	// 发射 TurnSettled 并验证未产生虚假 synthetic 幽灵卡。
	hSess.emit(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     turnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	})
	time.Sleep(100 * time.Millisecond)

	events, err := store.ListEventsAfter(ctx, sessID, 0, 500)
	if err != nil {
		t.Fatalf("ListEventsAfter: %v", err)
	}
	for _, ev := range events {
		if upd := ev.Frame.GetNativeToolUpdated(); upd != nil && upd.GetToolMeta().GetSynthetic() {
			t.Fatalf("unexpected synthetic ghost card persisted for matched tool calls: %+v", upd)
		}
	}
}

type gateHarnessProvider struct {
	mu   sync.Mutex
	last *gateHarnessSession
}

func (p *gateHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:      corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		Id:        "claude-code",
		Available: true,
	}}, nil
}

func (p *gateHarnessProvider) OpenSession(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	s := &gateHarnessSession{events: make(chan contracts.CanonicalEvent, 256)}
	p.mu.Lock()
	p.last = s
	p.mu.Unlock()
	return s, nil
}

func (p *gateHarnessProvider) lastSession() *gateHarnessSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.last
}

type gateHarnessSession struct {
	mu     sync.Mutex
	events chan contracts.CanonicalEvent
	closed bool
}

func (s *gateHarnessSession) emit(ev contracts.CanonicalEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.events <- ev
	}
}

func (s *gateHarnessSession) Kind() corev1.HarnessKind                  { return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE }
func (s *gateHarnessSession) Capabilities() *corev1.HarnessCapabilities { return &corev1.HarnessCapabilities{} }
func (s *gateHarnessSession) ExternalSessionID() string                 { return "ext_gate" }
func (s *gateHarnessSession) Events() <-chan contracts.CanonicalEvent   { return s.events }
func (s *gateHarnessSession) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: "ext_gate"}, nil
}
func (s *gateHarnessSession) Steer(_ context.Context, _ string) error       { return contracts.ErrUnsupported }
func (s *gateHarnessSession) FollowUp(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (s *gateHarnessSession) Interrupt(_ context.Context, _, _ string) error { return nil }
func (s *gateHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (s *gateHarnessSession) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.events)
	}
	return nil
}
