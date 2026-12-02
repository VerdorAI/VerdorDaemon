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

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
)

// TestReferenceDualModePluginsEndToEnd compiles both Wave 3 reference plugins
// (`demo-grpc-plugin` and `demo-wasm-plugin`), drops them into an isolated plugin
// directory, and verifies zero-core-code-change discovery and full Ability execution.
func TestReferenceDualModePluginsEndToEnd(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	examplesRoot := filepath.Join(repoRoot, "examples", "plugins")

	pluginsDir := t.TempDir()

	// 1. Stage and build demo-grpc-plugin (go-grpc-plugins).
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

	// 2. Stage and build demo-wasm-plugin (single-file wasip1/wasm).
	wasmDest := filepath.Join(pluginsDir, "demo-wasm-plugin")
	if err := os.MkdirAll(filepath.Join(wasmDest, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	copyTestFile(t, filepath.Join(examplesRoot, "demo-wasm-plugin", "manifest.json"), filepath.Join(wasmDest, "manifest.json"))

	buildWasm := exec.Command("go", "build", "-buildmode=c-shared", "-ldflags=-s -w", "-o", filepath.Join(wasmDest, "wasm", "plugin.wasm"), "./examples/plugins/demo-wasm-plugin")
	buildWasm.Dir = repoRoot
	buildWasm.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm")
	if out, err := buildWasm.CombinedOutput(); err != nil {
		t.Fatalf("build demo-wasm-plugin failed: %v\n%s", err, string(out))
	}

	// Spin up local HTTP test server for WASM host.http@v1 verification.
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

	// Discover both plugins with zero core changes.
	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins failed: %v", err)
	}
	if len(listResp.Plugins) != 2 {
		t.Fatalf("expected 2 reference plugins, got %d", len(listResp.Plugins))
	}

	// --- Verify demo-grpc-plugin ---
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

	// SDUI + NOT_MODIFIED negotiation.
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

	// ui.iframe@v1 ReadPluginAsset + ETag.
	asset1, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{PluginId: "demo-grpc-plugin", AssetPath: "index.html"})
	if err != nil || asset1.NotModified || !strings.Contains(string(asset1.Content), "verdor-plugin-v1") {
		t.Fatalf("demo-grpc-plugin ReadPluginAsset failed: %+v err=%v", asset1, err)
	}
	asset2, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{PluginId: "demo-grpc-plugin", AssetPath: "index.html", IfNoneMatch: asset1.Etag})
	if err != nil || !asset2.NotModified {
		t.Fatalf("expected ETag hit not_modified=true, got %+v err=%v", asset2, err)
	}

	// ui.tui_canvas@v1 full frame + dirty_rows.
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

	// link.card@v1 via preview.Service.
	previewSvc := preview.NewService(preview.WithPluginResolver(broker))
	cardGrpc, err := previewSvc.PreviewLink(ctx, &corev1.PreviewLinkRequest{Url: "https://demo.verdor.dev/tasks/TASK-1"})
	if err != nil || !cardGrpc.Ok || cardGrpc.PluginId != "demo-grpc-plugin" {
		t.Fatalf("demo-grpc-plugin LinkCard failed: %+v err=%v", cardGrpc, err)
	}

	// board.status@v1.
	board, err := broker.ListPluginBoardStatus(ctx, &corev1.ListPluginBoardStatusRequest{})
	if err != nil || len(board.Items) != 1 {
		t.Fatalf("demo-grpc-plugin BoardStatus failed: %+v err=%v", board, err)
	}

	// --- Verify demo-wasm-plugin (in-process wazero zero-gRPC) ---
	wasmOut, err := broker.ExecuteAITool(ctx, "", "sess-e2e", "plugin__demo-wasm-plugin__summarize_text", `{"text":"Verdor plugin wasm sandbox works","fetchUrl":"http://127.0.0.1:9999/blocked"}`)
	if err != nil {
		t.Fatalf("demo-wasm-plugin summarize_text failed: %v", err)
	}
	if !strings.Contains(wasmOut, `"runtime":"wazero-wasm"`) || !strings.Contains(wasmOut, `"words":5`) {
		t.Fatalf("unexpected demo-wasm-plugin output: %s", wasmOut)
	}
	// SSRF guard must have blocked 127.0.0.1 inside host.http@v1 callback!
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
}

func copyTestFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}
