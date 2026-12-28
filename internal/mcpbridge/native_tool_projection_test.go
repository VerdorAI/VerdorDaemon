package mcpbridge

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type recordingNativeObserver struct {
	mu     sync.Mutex
	events []contracts.NativeToolEvent
}

func (o *recordingNativeObserver) OnNativeToolEvent(ev contracts.NativeToolEvent) {
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
}

func (o *recordingNativeObserver) snapshot() []contracts.NativeToolEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]contracts.NativeToolEvent(nil), o.events...)
}

type fakeBrowserBackendForProjection struct {
	onExec func(ctx context.Context, req contracts.BrowserCommandRequest) (contracts.BrowserCommandResponse, error)
	tabs   []contracts.BrowserTabBinding
}

func (b *fakeBrowserBackendForProjection) ExecuteCommand(ctx context.Context, req contracts.BrowserCommandRequest) (contracts.BrowserCommandResponse, error) {
	if b.onExec != nil {
		return b.onExec(ctx, req)
	}
	return contracts.BrowserCommandResponse{OK: true, ResultJSON: `{}`}, nil
}

func (b *fakeBrowserBackendForProjection) Status(context.Context, string) contracts.BrowserControlStatusSummary {
	return contracts.BrowserControlStatusSummary{
		DesktopClientAvailable: true,
		BrowserUseEnabled:      true,
		SessionTabs:            b.tabs,
	}
}

func (b *fakeBrowserBackendForProjection) UpdateTabControl(context.Context, string, string, string) (contracts.BrowserTabBinding, error) {
	return contracts.BrowserTabBinding{}, nil
}
func (b *fakeBrowserBackendForProjection) StandbySession(context.Context, string, string) {}
func (b *fakeBrowserBackendForProjection) ReleaseSession(context.Context, string)         {}
func (b *fakeBrowserBackendForProjection) RevokeAll(context.Context, string)              {}

type fakeComputerBackendForProjection struct {
	resultJSON string
	delivery   contracts.ComputerDeliveryOutcome
}

func (f *fakeComputerBackendForProjection) Status(context.Context, contracts.MCPCallAuthContext) contracts.ComputerStatusSummary {
	return contracts.ComputerStatusSummary{}
}
func (f *fakeComputerBackendForProjection) VerifyTurnCaller(context.Context, contracts.MCPCallAuthContext) error {
	return nil
}
func (f *fakeComputerBackendForProjection) ExecuteOperation(context.Context, contracts.ComputerToolCallParams) (contracts.ComputerToolCallOutcome, error) {
	return contracts.ComputerToolCallOutcome{
		Delivery:   f.delivery,
		ResultJSON: f.resultJSON,
	}, nil
}
func (f *fakeComputerBackendForProjection) InvalidatePreparedForSession(string, string)         {}
func (f *fakeComputerBackendForProjection) RevokeTurn(context.Context, string, string, string) {}
func (f *fakeComputerBackendForProjection) RevokeSession(context.Context, string, string)      {}
func (f *fakeComputerBackendForProjection) RevokeAll(context.Context, string)                  {}

type computerEnabledCfg struct {
	contracts.ConfigManager
}

func (*computerEnabledCfg) Settings(context.Context) (*contracts.SettingsConfig, error) {
	tr := true
	return &contracts.SettingsConfig{ComputerUse: &contracts.ComputerUseConfig{Enabled: &tr}}, nil
}

func TestRouterObservationScopedRouterAndBrowserTempRelease(t *testing.T) {
	ctx := context.Background()
	obs := &recordingNativeObserver{}

	backend := &fakeBrowserBackendForProjection{
		onExec: func(_ context.Context, req contracts.BrowserCommandRequest) (contracts.BrowserCommandResponse, error) {
			switch req.Action {
			case "temporary_release":
				return contracts.BrowserCommandResponse{
					OK:         true,
					ResultJSON: `{"tab_id":"tab_1","url":"https://app.example.com/login","title":"Sign In","control_epoch":4,"control_state":"agent_controlled"}`,
				}, nil
			case "fill":
				return contracts.BrowserCommandResponse{
					OK:         true,
					ResultJSON: `{"tab_id":"tab_1","display_host":"app.example.com","control_epoch":4}`,
				}, nil
			case "open":
				return contracts.BrowserCommandResponse{
					OK:         true,
					ResultJSON: `{"tab_id":"tab_2","url":"https://docs.example.com/guide#frag","title":"Guide","control_epoch":1,"preview_only":true}`,
				}, nil
			default:
				return contracts.BrowserCommandResponse{OK: true, ResultJSON: `{}`}, nil
			}
		},
	}

	browserProv, err := NewBrowserToolProvider(BrowserToolProviderOptions{
		Backend: backend,
		IsYOLOSession: func(context.Context, string) bool {
			return true
		},
		ResolveBinding: func(_, _ string) (contracts.BrowserTabBinding, error) {
			return contracts.BrowserTabBinding{
				TabID:        "tab_1",
				DisplayHost:  "app.example.com",
				Title:        "Sign In",
				ControlEpoch: 4,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBrowserToolProvider: %v", err)
	}
	if got := len(browserProv.AllBuiltinToolDefinitions()); got != 21 {
		t.Fatalf("expected 21 browser builtin tool definitions, got %d", got)
	}

	router := NewRouter()
	router.SetNativeToolObserver(obs)
	if err := router.RegisterProvider(ToolProviderEntry{
		Name:     "browser",
		Prefix:   BrowserToolPrefix,
		Provider: browserProv,
		Executor: browserProv,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}

	scoped, err := NewScopedNativeRouter(ScopedNativeRouterOptions{
		Router:          router,
		AllowedPrefixes: []string{BrowserToolPrefix},
	})
	if err != nil {
		t.Fatalf("NewScopedNativeRouter: %v", err)
	}

	// 1. ScopedNativeRouter 屏蔽白名单之外的工具。
	if _, err := scoped.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_b1",
		ToolName:      "verdor_artifact_list",
		ArgumentsJSON: "{}",
	}); err == nil {
		t.Fatal("expected out-of-scope tool call rejected")
	}

	// 2. temporary_release 触发 Started -> WAITING_HUMAN -> RUNNING -> SUCCEEDED 完整阶段跃迁。
	res, err := scoped.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_b1",
		ToolName:      "verdor_browser_temporary_release",
		ArgumentsJSON: `{"tab_id":"tab_1","reason":"请完成登录验证"}`,
		ToolCallID:    "tc_l0_release",
	})
	if err != nil || res.IsError {
		t.Fatalf("temporary_release failed: res=%+v err=%v", res, err)
	}
	events := obs.snapshot()
	if len(events) != 4 {
		t.Fatalf("expected 4 native events (Started, WAITING_HUMAN, RUNNING, Completed), got %d: %+v", len(events), events)
	}
	if events[0].Kind != contracts.NativeToolEventStarted || events[0].ToolCallID != "tc_l0_release" {
		t.Fatalf("unexpected started event: %+v", events[0])
	}
	if events[1].Kind != contracts.NativeToolEventUpdated || events[1].Meta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_HUMAN {
		t.Fatalf("expected WAITING_HUMAN transition, got %+v", events[1])
	}
	if events[1].Meta.GetBrowser().GetReleaseReason() != "请完成登录验证" {
		t.Fatalf("expected release_reason preserved, got %+v", events[1].Meta.GetBrowser())
	}
	if events[2].Kind != contracts.NativeToolEventUpdated || events[2].Meta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING {
		t.Fatalf("expected RUNNING resume transition, got %+v", events[2])
	}
	if events[3].Kind != contracts.NativeToolEventCompleted || events[3].Meta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED {
		t.Fatalf("expected SUCCEEDED completed event, got %+v", events[3])
	}

	// 3. fill 严禁将输入值写入 target_label。
	fillRes, err := scoped.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_b1",
		ToolName:      "verdor_browser_fill",
		ArgumentsJSON: `{"tab_id":"tab_1","ref":"e5@4","value":"SUPER_SECRET_PASSWORD"}`,
	})
	if err != nil || fillRes.IsError {
		t.Fatalf("fill failed: %v", err)
	}
	rawFillMeta, _ := json.Marshal(fillRes.NativeProjection)
	if strings.Contains(string(rawFillMeta), "SUPER_SECRET_PASSWORD") {
		t.Fatalf("browser fill secret leaked into NativeProjection: %s", string(rawFillMeta))
	}
	if fillRes.NativeProjection.GetBrowser().GetTargetLabel() != "e5@4" {
		t.Fatalf("expected ref as target_label, got %q", fillRes.NativeProjection.GetBrowser().GetTargetLabel())
	}

	// 4. open(control=false) 设置 preview_only=true 且脱敏 fragment。
	openRes, err := scoped.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_b1",
		ToolName:      "verdor_browser_open",
		ArgumentsJSON: `{"url":"https://docs.example.com/guide#frag","control":false}`,
	})
	if err != nil || openRes.IsError {
		t.Fatalf("open failed: %v", err)
	}
	bd := openRes.NativeProjection.GetBrowser()
	if !bd.GetPreviewOnly() || bd.GetDisplayHost() != "docs.example.com" || strings.Contains(bd.GetUrlSummary(), "#frag") {
		t.Fatalf("unexpected open preview projection: %+v", bd)
	}
}

func TestArtifactDeletePreservesTitleAndComputerEnforcesC5(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:     "dmn-proj",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	artProv, err := NewArtifactToolProvider(ArtifactToolProviderOptions{Service: artSvc})
	if err != nil {
		t.Fatalf("NewArtifactToolProvider: %v", err)
	}
	if got := len(artProv.AllBuiltinToolDefinitions()); got != 13 {
		t.Fatalf("expected 13 artifact/comment definitions, got %d", got)
	}

	createRes, err := artProv.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: `{"title":"设计蓝图","type_name":"document","content":"# Hello"}`,
	})
	if err != nil || createRes.IsError {
		t.Fatalf("create failed: res=%+v err=%v", createRes, err)
	}
	cd := createRes.NativeProjection.GetArtifact()
	if cd == nil || cd.GetArtifactId() == "" || cd.GetTitle() != "设计蓝图" || !cd.GetIsNewArtifact() {
		t.Fatalf("unexpected create projection: %+v", cd)
	}

	delRes, err := artProv.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art",
		ToolName:      ToolNameArtifactDelete,
		ArgumentsJSON: `{"artifact_id":"` + cd.GetArtifactId() + `"}`,
	})
	if err != nil || delRes.IsError {
		t.Fatalf("delete failed: res=%+v err=%v", delRes, err)
	}
	dd := delRes.NativeProjection.GetArtifact()
	if dd == nil || !dd.GetDeleted() || dd.GetTitle() != "设计蓝图" || dd.GetTypeName() != "document" {
		t.Fatalf("expected delete projection preserving title/type_name and deleted=true, got %+v", dd)
	}

	// Computer C5: app_display_name 仅取 OS 确认 app_name（截断 <= 64 字符），绝不回退 window_title。
	longApp := strings.Repeat("AppX", 25)
	compProv, err := NewComputerToolProvider(ComputerToolProviderOptions{
		Backend: &fakeComputerBackendForProjection{
			delivery:   contracts.ComputerDeliveryDispatched,
			resultJSON: `{"app_name":"` + longApp + `","window_title":"PRIVATE_BANK_STATEMENT_2026","text":"SCREEN_SECRET"}`,
		},
		ConfigManager: &computerEnabledCfg{},
	})
	if err != nil {
		t.Fatalf("NewComputerToolProvider: %v", err)
	}
	if got := len(compProv.AllBuiltinToolDefinitions()); got != 7 {
		t.Fatalf("expected 7 computer definitions, got %d", got)
	}
	auth := contracts.MCPCallAuthContext{SessionID: "sess_cu", Scope: contracts.MCPTokenScopeComputerTurn, TurnID: "t1"}
	cuRes, err := compProv.CallTool(contracts.WithMCPCallAuth(ctx, auth), contracts.MCPToolCallRequest{
		SessionID:     "sess_cu",
		ToolName:      "verdor_computer_act",
		ArgumentsJSON: `{"snapshot":"s1","action":"set_value","ref":"e1","value":"TOP_SECRET_KEYSTROKE"}`,
		Auth:          &auth,
	})
	if err != nil || cuRes.IsError {
		t.Fatalf("computer act failed: res=%+v err=%v", cuRes, err)
	}
	cuDetail := cuRes.NativeProjection.GetComputer()
	if cuDetail == nil || !cuDetail.GetRedacted() || cuDetail.GetActCategory() != "set_value" {
		t.Fatalf("unexpected computer detail: %+v", cuDetail)
	}
	if len([]rune(cuDetail.GetAppDisplayName())) != 64 {
		t.Fatalf("expected app_display_name truncated to 64 runes, got %d", len([]rune(cuDetail.GetAppDisplayName())))
	}
	rawCU, _ := json.Marshal(cuRes.NativeProjection)
	for _, secret := range []string{"PRIVATE_BANK_STATEMENT_2026", "SCREEN_SECRET", "TOP_SECRET_KEYSTROKE"} {
		if strings.Contains(string(rawCU), secret) {
			t.Fatalf("C5 violation: secret %q leaked into ComputerToolDetail: %s", secret, string(rawCU))
		}
	}

	// window_title 单独存在而无 app_name 时，app_display_name 必须为空。
	compTitleOnly, _ := NewComputerToolProvider(ComputerToolProviderOptions{
		Backend: &fakeComputerBackendForProjection{
			delivery:   contracts.ComputerDeliveryDispatched,
			resultJSON: `{"window_title":"DO_NOT_USE_WINDOW_TITLE"}`,
		},
		ConfigManager: &computerEnabledCfg{},
	})
	cuRes2, err := compTitleOnly.CallTool(contracts.WithMCPCallAuth(ctx, auth), contracts.MCPToolCallRequest{
		SessionID:     "sess_cu",
		ToolName:      "verdor_computer_status",
		ArgumentsJSON: `{}`,
		Auth:          &auth,
	})
	if err != nil || cuRes2.NativeProjection.GetComputer().GetAppDisplayName() != "" {
		t.Fatalf("expected empty app_display_name when only window_title exists, got %+v", cuRes2.NativeProjection.GetComputer())
	}
}

func TestRouterApprovalDeniedSetsDeniedPhaseAndTagRenameProjections(t *testing.T) {
	ctx := context.Background()
	obs := &recordingNativeObserver{}
	router := NewRouter()
	router.SetNativeToolObserver(obs)
	router.SetApprovalHook(func(context.Context, contracts.MCPToolCallRequest, contracts.MCPToolDefinition) (bool, string, error) {
		return false, "user rejected plugin write", nil
	})
	if err := router.RegisterTool(contracts.MCPToolDefinition{
		Name:             "plugin__demo__write_doc",
		Source:           "plugin",
		RequiresApproval: true,
	}, func(context.Context, contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{Content: "should not run"}, nil
	}); err != nil {
		t.Fatalf("RegisterTool: %v", err)
	}

	res, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_p1",
		ToolName:      "plugin__demo__write_doc",
		ArgumentsJSON: `{"x":1}`,
	})
	if err != nil || !res.IsError {
		t.Fatalf("expected denied result, got res=%+v err=%v", res, err)
	}
	if res.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED {
		t.Fatalf("expected DENIED terminal phase, got %v", res.NativeProjection.GetPhase())
	}
	events := obs.snapshot()
	if len(events) < 3 || events[1].Meta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL ||
		events[len(events)-1].Meta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED {
		t.Fatalf("unexpected approval denial lifecycle: %+v", events)
	}

	// RepoRename 投影与枚举验证。
	rrProv, err := NewRepoRenameToolProvider(
		func(context.Context, string) bool { return true },
		func(context.Context, string, string, string) error { return nil },
	)
	if err != nil {
		t.Fatalf("NewRepoRenameToolProvider: %v", err)
	}
	if len(rrProv.AllBuiltinToolDefinitions()) != 1 {
		t.Fatalf("expected 1 repo rename definition")
	}
	rrRes, err := rrProv.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_p1",
		ToolName:      ToolNameProposeProjectRename,
		ArgumentsJSON: `{"repo_id":"repo_1","suggested_name":"幽篁核心"}`,
	})
	if err != nil || rrRes.IsError {
		t.Fatalf("repo rename call failed: %+v %v", rrRes, err)
	}
	if rrRes.NativeProjection.GetSessionMeta().GetProposedName() != "幽篁核心" {
		t.Fatalf("expected proposed_name=幽篁核心, got %+v", rrRes.NativeProjection.GetSessionMeta())
	}
}
