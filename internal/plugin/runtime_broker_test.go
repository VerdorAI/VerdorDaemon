package plugin

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
)

func TestGrpcPluginSubprocessHandshakeCallbackAndCircuitBreaker(t *testing.T) {
	// 在临时目录编译真实的外部 go-grpc-plugins 测试二进制。
	srcDir := t.TempDir()
	binDir := filepath.Join(t.TempDir(), "global-plugins", "test-grpc")
	if err := os.MkdirAll(filepath.Join(binDir, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	binPath := filepath.Join(binDir, "bin", "plugin-server")

	pluginMainSrc := `package main

import (
	"context"
	"encoding/json"
	"os"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
)

type demoImpl struct{}

func (d *demoImpl) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{{Name: "ping", Description: "Ping test tool"}}
}

func (d *demoImpl) CallTool(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if req.GetToolName() == "crash" {
		os.Exit(2)
	}
	sec, found, _ := host.GetSecret(ctx, "demo_token")
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:      "main",
		RefreshView: true,
		Patches:     []*pluginv1.ViewPatch{{DataRev: 2, TargetNodeId: "status", Op: "replace", PayloadJson: "{\"status\":\"ok\"}"}},
	})
	out, _ := json.Marshal(map[string]any{"pong": true, "secret_found": found, "secret": sec})
	return &pluginv1.CallToolResponse{Ok: true, OutputJson: string(out)}, nil
}

func (d *demoImpl) GetView(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	return &pluginv1.GetViewResponse{
		Document: &pluginv1.ViewDocument{
			ViewId:    req.GetViewId(),
			DataRev:   1,
			Title:     "Test gRPC View",
			StateJson: "{\"tab\":\"all\"}",
			Root: &pluginv1.ViewNode{
				Id:   "root",
				Kind: "stack",
				Children: []*pluginv1.ViewNode{
					{Id: "status", Kind: "badge", Text: "Ready", Tone: "primary"},
				},
			},
		},
	}, nil
}

func (d *demoImpl) InvokeAction(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	return &pluginv1.InvokeActionResponse{Ok: true, ResultJson: "{\"action\":\"" + req.GetActionId() + "\"}", OpenSheet: true}, nil
}

func (d *demoImpl) ResolveLinkCard(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card: &pluginv1.LinkCard{
			Template: "summary",
			Label:    "Demo Tracker",
			Title:    "Issue #42",
			Body:     "Resolved by external gRPC plugin for " + req.GetUrl(),
		},
	}, nil
}

func (d *demoImpl) RenderTui(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	return &pluginv1.RenderTuiResponse{
		FrameRev:  req.GetLastFrameRev() + 1,
		AnsiFrame: "\x1b[?1049h\x1b[2JSAFE_TUI_LINE",
		DirtyRows: []*pluginv1.TuiDirtyRow{{Row: 0, AnsiLine: "\x1b[2JROW0"}},
	}, nil
}

func (d *demoImpl) GetBoardStatus(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	return &pluginv1.GetBoardStatusResponse{
		Items: []*pluginv1.BoardStatusItem{{Id: "ci", Label: "CI", Value: "Passing", Tone: "primary"}},
	}, nil
}

func main() {
	impl := &demoImpl{}
	if err := pluginsdk.Serve(pluginsdk.ServeConfig{
		PluginID:    "test-grpc",
		Version:     "0.1.0",
		Tools:       impl,
		Views:       impl,
		LinkCards:   impl,
		TuiCanvas:   impl,
		BoardStatus: impl,
	}); err != nil {
		os.Exit(1)
	}
}
`
	if err := os.WriteFile(filepath.Join(srcDir, "main.go"), []byte(pluginMainSrc), 0o600); err != nil {
		t.Fatal(err)
	}

	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	buildCmd := exec.Command("go", "build", "-o", binPath, filepath.Join(srcDir, "main.go"))
	buildCmd.Dir = repoRoot
	buildCmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build test grpc plugin failed: %v\n%s", err, string(out))
	}

	manifestJSON := `{
		"schemaVersion": 1,
		"id": "test-grpc",
		"displayName": "Test gRPC",
		"version": "0.1.0",
		"runtime": { "kind": "grpc", "entrypoint": "./bin/plugin-server" },
		"abilities": {
			"provides": ["ai.tools@v1", "ui.right_side@v1", "ui.sdui@v1", "ui.tui_canvas@v1", "link.card@v1", "board.status@v1"],
			"uses": ["host.secret@v1", "host.ui_effect@v1"]
		},
		"permissions": ["secret:demo_token"],
		"links": [{ "id": "demo-issue", "patterns": ["https://demo.verdor.dev/issues/{id}"] }],
		"rightSide": {
			"register": true,
			"title": "Demo",
			"uiMode": "declarative",
			"sheet": { "enabled": true, "policy": "sheet-on-select", "defaultWidthRatio": 0.65 }
		},
		"tools": [
			{ "name": "ping", "description": "Ping test tool", "requiresApproval": false },
			{ "name": "crash", "description": "Trigger crash for circuit breaker test", "requiresApproval": false }
		]
	}`
	if err := os.WriteFile(filepath.Join(binDir, "manifest.json"), []byte(manifestJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	dataRoot := t.TempDir()
	pluginData := filepath.Join(dataRoot, "test-grpc")
	if err := os.MkdirAll(pluginData, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginData, "secrets.json"), []byte(`{"demo_token":"tok-xyz"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	notices := &spyNoticePublisher{}
	sockDir := filepath.Join("/tmp", "vp-test-"+filepath.Base(t.TempDir()))
	defer os.RemoveAll(sockDir)

	broker := NewBroker(BrokerConfig{
		Notices:          notices,
		GlobalPluginDirs: []string{filepath.Dir(binDir)},
		PluginDataDir:    dataRoot,
		SocketDir:        sockDir,
		GrpcConfig: GrpcSupervisorConfig{
			CrashWindow:        60 * time.Second,
			CrashTripThreshold: 3,
		},
	})
	defer broker.Close()

	ctx := context.Background()

	// 1. AI 工具发现与双向执行（HostCallback GetSecret 与 EmitUiEffect）。
	tools, err := broker.ListAITools(ctx, "")
	if err != nil || len(tools) != 2 || tools[0].QualifiedName != "plugin__test-grpc__ping" {
		t.Fatalf("unexpected AI tools: %+v err=%v", tools, err)
	}
	outJSON, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__test-grpc__ping", `{}`)
	if err != nil {
		t.Fatalf("ExecuteAITool failed: %v", err)
	}
	if !strings.Contains(outJSON, "tok-xyz") {
		t.Fatalf("expected secret callback value in tool output, got %s", outJSON)
	}
	if len(notices.effects) == 0 || len(notices.patches) == 0 {
		t.Fatalf("expected EmitUiEffect & ViewPatch broadcast from plugin callback, got effects=%d patches=%d", len(notices.effects), len(notices.patches))
	}

	// 2. GetPluginView 与 NOT_MODIFIED 协商。
	v1, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "test-grpc", ViewId: "main"})
	if err != nil || v1.NotModified || v1.Document == nil || v1.Document.LayoutHash == "" {
		t.Fatalf("first GetPluginView failed: %+v err=%v", v1, err)
	}
	v2, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{
		PluginId:        "test-grpc",
		ViewId:          "main",
		KnownLayoutHash: v1.Document.LayoutHash,
		KnownDataRev:    v1.Document.DataRev,
	})
	if err != nil || !v2.NotModified {
		t.Fatalf("expected NOT_MODIFIED on second GetPluginView, got %+v err=%v", v2, err)
	}

	// 3. preview.Service 触发 link.card@v1 解析。
	previewSvc := preview.NewService(preview.WithPluginResolver(broker))
	linkResp, err := previewSvc.PreviewLink(ctx, &corev1.PreviewLinkRequest{Url: "https://demo.verdor.dev/issues/42"})
	if err != nil || !linkResp.Ok || linkResp.Source != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN || linkResp.Card.Title != "Issue #42" {
		t.Fatalf("expected plugin LinkCard resolution, got %+v err=%v", linkResp, err)
	}

	// 4. RenderPluginTui 剥离危险备用屏幕与清屏转义序列。
	tuiResp, err := broker.RenderPluginTui(ctx, &corev1.RenderPluginTuiRequest{PluginId: "test-grpc", Cols: 80, Rows: 24})
	if err != nil {
		t.Fatalf("RenderPluginTui failed: %v", err)
	}
	if strings.Contains(tuiResp.AnsiFrame, "\x1b[?1049h") || strings.Contains(tuiResp.AnsiFrame, "\x1b[2J") || !strings.Contains(tuiResp.AnsiFrame, "SAFE_TUI_LINE") {
		t.Fatalf("expected dangerous ANSI stripped, got %q", tuiResp.AnsiFrame)
	}
	if len(tuiResp.DirtyRows) != 1 || tuiResp.DirtyRows[0].AnsiLine != "ROW0" {
		t.Fatalf("expected sanitized dirty_rows, got %+v", tuiResp.DirtyRows)
	}

	// 5. 状态面板指标聚合。
	boardResp, err := broker.ListPluginBoardStatus(ctx, &corev1.ListPluginBoardStatusRequest{})
	if err != nil || len(boardResp.Items) != 1 || boardResp.Items[0].Value != "Passing" {
		t.Fatalf("unexpected board status: %+v err=%v", boardResp, err)
	}

	// 6. 崩溃熔断器：60 秒内连续崩溃 3 次后触发自动禁用。
	for i := 0; i < 3; i++ {
		_, _ = broker.ExecuteAITool(ctx, "", "sess-1", "plugin__test-grpc__crash", `{}`)
		time.Sleep(80 * time.Millisecond)
	}
	tripped, _ := broker.GrpcSupervisor().IsTripped("", "test-grpc")
	if !tripped {
		t.Fatal("expected circuit breaker to trip after 3 crashes within 60s")
	}
	if _, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__test-grpc__ping", `{}`); err == nil {
		t.Fatal("expected calls to fail while circuit breaker is tripped")
	}
}

func TestWasmRuntimeInfiniteLoopHardInterrupt(t *testing.T) {
	// 手工构造最小合法 WASM 二进制模块，导出：
	//   - memory（1 页）
	//   - verdor_alloc(i32) -> i32（返回 0）
	//   - verdor_call_tool(i32, i32) -> i64 { loop br 0 end; i64.const 0 }
	wasmInfiniteLoop := []byte{
		0x00, 0x61, 0x73, 0x6d, // 魔数 \0asm
		0x01, 0x00, 0x00, 0x00, // 版本 1
		// 类型段 (id=1): type 0: (i32) -> (i32), type 1: (i32, i32) -> (i64)
		0x01, 0x0c, 0x02,
		0x60, 0x01, 0x7f, 0x01, 0x7f,
		0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e,
		// 函数段 (id=3): func 0 -> type 0, func 1 -> type 1
		0x03, 0x03, 0x02, 0x00, 0x01,
		// 内存段 (id=5): 1 个线性内存，最小 1 页
		0x05, 0x03, 0x01, 0x00, 0x01,
		// 导出段 (id=7): memory, verdor_alloc, verdor_call_tool
		0x07, 0x2f, 0x03,
		0x06, 'm', 'e', 'm', 'o', 'r', 'y', 0x02, 0x00,
		0x0c, 'v', 'e', 'r', 'd', 'o', 'r', '_', 'a', 'l', 'l', 'o', 'c', 0x00, 0x00,
		0x10, 'v', 'e', 'r', 'd', 'o', 'r', '_', 'c', 'a', 'l', 'l', '_', 't', 'o', 'o', 'l', 0x00, 0x01,
		// 代码段 (id=10): body 0 返回 0；body 1 无限循环
		0x0a, 0x10, 0x02,
		0x04, 0x00, 0x41, 0x00, 0x0b,
		0x09, 0x00, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x42, 0x00, 0x0b,
	}

	rt := NewWasmRuntime(nil)
	defer rt.Close()

	auth := &PluginSessionAuth{
		PluginID: "loop-wasm",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "loop-wasm",
			Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	start := time.Now()
	var resp pluginv1.CallToolResponse
	err := rt.InvokeBytes(ctx, auth, wasmInfiniteLoop, wasmFnCallTool, &pluginv1.CallToolRequest{ToolName: "spin"}, &resp)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected context deadline cancellation to interrupt WASM infinite loop")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("WASM interruption took too long: %v", elapsed)
	}
}

func TestBuiltinReservedPluginChannel(t *testing.T) {
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
	})
	defer broker.Close()

	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID: "verdor-internal-check",
		Version:  "1.0.0",
	})
	err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "verdor-internal-check",
			DisplayName:   "Verdor Internal",
			Version:       "1.0.0",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./builtin"},
			Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityBoardStatus}},
		},
		Server: srv,
	})
	if err != nil {
		t.Fatalf("RegisterBuiltin failed: %v", err)
	}

	listResp, err := broker.ListPlugins(context.Background(), &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(listResp.Plugins) != 1 || listResp.Plugins[0].Source != corev1.PluginSourceKind_PLUGIN_SOURCE_KIND_BUILTIN {
		t.Fatalf("expected registered builtin plugin, got %+v err=%v", listResp, err)
	}
}
