package plugin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// TestReferenceDualModePluginsEndToEnd 编译两款参考示例插件（demo-grpc-plugin 与 demo-wasm-plugin），
// 部署至隔离插件目录后验证零内核改动的插件发现与全量开放能力端到端执行。
func TestReferenceDualModePluginsEndToEnd(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	examplesRoot := filepath.Join(repoRoot, "examples", "plugins")

	pluginsDir := t.TempDir()

	// 1. 部署并编译 demo-grpc-plugin（go-grpc-plugins 模式）。
	grpcDest := filepath.Join(pluginsDir, "demo-grpc-plugin")
	if err := os.MkdirAll(filepath.Join(grpcDest, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(grpcDest, "ui"), 0o700); err != nil {
		t.Fatal(err)
	}
	copyTestFile(t, filepath.Join(examplesRoot, "demo-grpc-plugin", "manifest.json"), filepath.Join(grpcDest, "manifest.json"))
	copyTestFile(t, filepath.Join(examplesRoot, "demo-grpc-plugin", "ui", "index.html"), filepath.Join(grpcDest, "ui", "index.html"))

	buildGrpc := exec.Command("go", "build", "-o", filepath.Join(grpcDest, "bin", "plugin-server"), "./examples/plugins/demo-grpc-plugin")
	buildGrpc.Dir = repoRoot
	buildGrpc.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildGrpc.CombinedOutput(); err != nil {
		t.Fatalf("build demo-grpc-plugin failed: %v\n%s", err, string(out))
	}

	// 2. 部署并编译 demo-wasm-plugin（单文件 wasip1/wasm 模式）。
	wasmDest := filepath.Join(pluginsDir, "demo-wasm-plugin")
	if err := os.MkdirAll(filepath.Join(wasmDest, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	copyTestFile(t, filepath.Join(examplesRoot, "demo-wasm-plugin", "manifest.json"), filepath.Join(wasmDest, "manifest.json"))

	buildWasm := exec.Command("go", "build", "-buildmode=c-shared", "-ldflags=-s -w", "-o", filepath.Join(wasmDest, "wasm", "plugin.wasm"), "./examples/plugins/demo-wasm-plugin")
	buildWasm.Dir = repoRoot
	buildWasm.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if out, err := buildWasm.CombinedOutput(); err != nil {
		t.Fatalf("build demo-wasm-plugin failed: %v\n%s", err, string(out))
	}

	// 启动用于 WASM host.http@v1 代理校验的本地测试 HTTP 服务。
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello-from-proxied-host"))
	}))
	defer httpSrv.Close()

	notices := &spyNoticePublisher{}
	sockDir := filepath.Join("/tmp", "vp-ref-"+filepath.Base(t.TempDir()))
	defer os.RemoveAll(sockDir)

	broker := NewBroker(BrokerConfig{
		Notices:          notices,
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    t.TempDir(),
		SocketDir:        sockDir,
	})
	defer broker.Close()

	ctx := context.Background()

	// 零内核代码改动自动发现两款参考插件。
	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins failed: %v", err)
	}
	if len(listResp.Plugins) != 2 {
		t.Fatalf("expected 2 reference plugins, got %d", len(listResp.Plugins))
	}

	// --- 验证 demo-grpc-plugin ---
	tools, err := broker.ListAITools(ctx, "")
	if err != nil {
		t.Fatalf("ListAITools failed: %v", err)
	}
	if len(tools) != 3 {
		t.Fatalf("expected 3 total AI tools (2 grpc + 1 wasm), got %d", len(tools))
	}

	createdJSON, err := broker.ExecuteAITool(ctx, "", "sess-e2e", "plugin__demo-grpc-plugin__create_task", `{"title":"AI 端到端验证"}`)
	if err != nil {
		t.Fatalf("demo-grpc-plugin create_task failed: %v", err)
	}
	if !strings.Contains(createdJSON, "TASK-4") {
		t.Fatalf("expected TASK-4 in output, got %s", createdJSON)
	}
	if len(notices.effects) == 0 || len(notices.patches) == 0 {
		t.Fatalf("expected open_tab UI effect & ViewPatch from demo-grpc-plugin, got effects=%d patches=%d", len(notices.effects), len(notices.patches))
	}

	// SDUI 与 NOT_MODIFIED 协商。
	gv1, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "demo-grpc-plugin", ViewId: "main", Slot: "compact"})
	if err != nil || gv1.NotModified || gv1.Document == nil {
		t.Fatalf("demo-grpc-plugin GetPluginView failed: %+v err=%v", gv1, err)
	}
	gv2, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{
		PluginId:        "demo-grpc-plugin",
		ViewId:          "main",
		Slot:            "compact",
		KnownLayoutHash: gv1.Document.LayoutHash,
		KnownDataRev:    gv1.Document.DataRev,
	})
	if err != nil || !gv2.NotModified {
		t.Fatalf("expected NOT_MODIFIED on second GetPluginView, got %+v err=%v", gv2, err)
	}

	// ui.iframe@v1 ReadPluginAsset 与 ETag 协商。
	asset1, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{PluginId: "demo-grpc-plugin", AssetPath: "index.html"})
	if err != nil || asset1.NotModified || !strings.Contains(string(asset1.Content), "verdor-plugin-v1") {
		t.Fatalf("demo-grpc-plugin ReadPluginAsset failed: %+v err=%v", asset1, err)
	}
	asset2, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{PluginId: "demo-grpc-plugin", AssetPath: "index.html", IfNoneMatch: asset1.Etag})
	if err != nil || !asset2.NotModified {
		t.Fatalf("expected ETag hit not_modified=true, got %+v err=%v", asset2, err)
	}

	// ui.tui_canvas@v1 完整首帧与增量 dirty_rows。
	tui1, err := broker.RenderPluginTui(ctx, &corev1.RenderPluginTuiRequest{PluginId: "demo-grpc-plugin", Cols: 80, Rows: 20})
	if err != nil || tui1.AnsiFrame == "" || tui1.FrameRev == 0 {
		t.Fatalf("demo-grpc-plugin initial RenderPluginTui failed: %+v err=%v", tui1, err)
	}
	tui2, err := broker.RenderPluginTui(ctx, &corev1.RenderPluginTuiRequest{
		PluginId:     "demo-grpc-plugin",
		Cols:         80,
		Rows:         20,
		KeyEvent:     "Down",
		LastFrameRev: tui1.FrameRev,
	})
	if err != nil || len(tui2.DirtyRows) == 0 || tui2.AnsiFrame != "" {
		t.Fatalf("expected differential dirty_rows on second RenderPluginTui, got %+v err=%v", tui2, err)
	}

	// 通过 preview.Service 触发 link.card@v1。
	previewSvc := preview.NewService(preview.WithPluginResolver(broker))
	cardGrpc, err := previewSvc.PreviewLink(ctx, &corev1.PreviewLinkRequest{Url: "https://demo.verdor.dev/tasks/TASK-1"})
	if err != nil || !cardGrpc.Ok || cardGrpc.PluginId != "demo-grpc-plugin" {
		t.Fatalf("demo-grpc-plugin LinkCard failed: %+v err=%v", cardGrpc, err)
	}

	// board.status@v1 摘要收集。
	board, err := broker.ListPluginBoardStatus(ctx, &corev1.ListPluginBoardStatusRequest{})
	if err != nil || len(board.Items) != 1 {
		t.Fatalf("demo-grpc-plugin BoardStatus failed: %+v err=%v", board, err)
	}

	// --- 验证 demo-wasm-plugin（进程内 wazero 零 gRPC 沙盒） ---
	wasmOut, err := broker.ExecuteAITool(ctx, "", "sess-e2e", "plugin__demo-wasm-plugin__summarize_text", `{"text":"Verdor plugin wasm sandbox works","fetchUrl":"http://127.0.0.1:9999/blocked"}`)
	if err != nil {
		t.Fatalf("demo-wasm-plugin summarize_text failed: %v", err)
	}
	if !strings.Contains(wasmOut, `"runtime":"wazero-wasm"`) || !strings.Contains(wasmOut, `"words":5`) {
		t.Fatalf("unexpected demo-wasm-plugin output: %s", wasmOut)
	}
	// SSRF 守卫必须在 host.http@v1 回调中拦截 127.0.0.1 访问。
	if !strings.Contains(wasmOut, "ssrf") && !strings.Contains(wasmOut, "PermissionDenied") {
		t.Fatalf("expected SSRF block message from WASM host_http_fetch, got: %s", wasmOut)
	}

	wasmView, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "demo-wasm-plugin", ViewId: "main"})
	if err != nil || wasmView.Document == nil || !strings.Contains(wasmView.Document.Title, "WASM") {
		t.Fatalf("demo-wasm-plugin GetPluginView failed: %+v err=%v", wasmView, err)
	}

	wasmAct, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{PluginId: "demo-wasm-plugin", ActionId: "ping_wasm"})
	if err != nil || !wasmAct.Ok || !strings.Contains(wasmAct.ResultJson, "ping_wasm") {
		t.Fatalf("demo-wasm-plugin InvokePluginAction failed: %+v err=%v", wasmAct, err)
	}

	cardWasm, err := previewSvc.PreviewLink(ctx, &corev1.PreviewLinkRequest{Url: "https://wasm.verdor.dev/notes/99"})
	if err != nil || !cardWasm.Ok || cardWasm.PluginId != "demo-wasm-plugin" || !strings.Contains(cardWasm.Card.Title, "99") {
		t.Fatalf("demo-wasm-plugin LinkCard failed: %+v err=%v", cardWasm, err)
	}

	// --- 验证三运行时（builtin / grpc / wasm）经 ExecuteAIToolRich 一致执行（design/0097） ---
	progressSpy := &spyToolProgressPublisher{subscribers: true}
	broker.CallbackHub().SetToolProgressPublisher(progressSpy)
	builtinEnabled := true
	builtinManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-ref-builtin",
		DisplayName:   "RefBuiltin",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       &BuiltinManifestConfig{Stage: BuiltinStageStable, DefaultEnabled: &builtinEnabled},
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityAITools}},
		Tools:         []ToolConfig{{Name: "ping", Description: "ping", TimelineDefaultTitle: "内置探针", TimelineIcon: "sparkles"}},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: builtinManifest,
		Server:   &refBuiltinProgressServer{},
	}); err != nil {
		t.Fatalf("RegisterBuiltin failed: %v", err)
	}

	bRes, err := broker.ExecuteAIToolRich(ctx, contracts.PluginToolExecRequest{
		SessionID: "sess-e2e", TurnID: "turn-e2e", ExecutionID: "nt_ref_builtin",
		QualifiedName: "plugin__verdor-ref-builtin__ping", InputJSON: `{}`,
	})
	if err != nil || !bRes.HasLiveProgress || bRes.TimelineCard == nil || bRes.TimelineCard.GetTitle() != "内置卡片" || len(progressSpy.frames) != 1 {
		t.Fatalf("builtin ExecuteAIToolRich failed: res=%+v err=%v frames=%d", bRes, err, len(progressSpy.frames))
	}
	gRes, err := broker.ExecuteAIToolRich(ctx, contracts.PluginToolExecRequest{
		SessionID: "sess-e2e", ExecutionID: "nt_ref_grpc",
		QualifiedName: "plugin__demo-grpc-plugin__list_tasks", InputJSON: `{}`,
	})
	if err != nil || !strings.Contains(gRes.Output, "TASK-") {
		t.Fatalf("grpc ExecuteAIToolRich failed: res=%+v err=%v", gRes, err)
	}
	wRes, err := broker.ExecuteAIToolRich(ctx, contracts.PluginToolExecRequest{
		SessionID: "sess-e2e", ExecutionID: "nt_ref_wasm",
		QualifiedName: "plugin__demo-wasm-plugin__summarize_text", InputJSON: `{"text":"one two"}`,
	})
	if err != nil || !strings.Contains(wRes.Output, `"words":2`) {
		t.Fatalf("wasm ExecuteAIToolRich failed: res=%+v err=%v", wRes, err)
	}
}

type refBuiltinProgressServer struct {
	pluginv1.UnimplementedVerdorPluginServiceServer
}

func (*refBuiltinProgressServer) CallTool(ctx context.Context, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if host := pluginsdk.HostClientFromContext(ctx); host != nil {
		_, _ = host.ReportToolProgress(ctx, &pluginv1.ReportToolProgressRequest{
			ExecutionId: req.GetExecutionId(),
			Headline:    "内置进度",
			Icon:        "sparkles",
		})
	}
	return &pluginv1.CallToolResponse{
		Ok:         true,
		OutputJson: `{"pong":true}`,
		TimelineCard: &pluginv1.PluginTimelineCard{
			Title: "内置卡片",
			Icon:  "sparkles",
			Tone:  "done",
		},
	}, nil
}
