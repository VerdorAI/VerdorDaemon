package plugin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/storage"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type spyNoticePublisher struct {
	mu      sync.Mutex
	states  []*corev1.PluginStateChangedNotice
	effects []*corev1.PluginUiEffectNotice
	patches []*corev1.PluginViewPatchedNotice
}

func (s *spyNoticePublisher) PublishPluginStateChanged(n *corev1.PluginStateChangedNotice) {
	s.mu.Lock()
	s.states = append(s.states, n)
	s.mu.Unlock()
}

func (s *spyNoticePublisher) PublishPluginUiEffect(n *corev1.PluginUiEffectNotice) {
	s.mu.Lock()
	s.effects = append(s.effects, n)
	s.mu.Unlock()
}

func (s *spyNoticePublisher) PublishPluginViewPatched(n *corev1.PluginViewPatchedNotice) {
	s.mu.Lock()
	s.patches = append(s.patches, n)
	s.mu.Unlock()
}

func TestManifestValidationAndReservedPrefixes(t *testing.T) {
	valid := &Manifest{
		SchemaVersion: 1,
		ID:            "linear-workbench",
		DisplayName:   "Linear",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/plugin"},
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityUIRightSide, pluginsdk.AbilityUISDUI}},
		RightSide: &RightSideConfig{
			Register: true,
			Sheet:    &RightSideSheetConfig{Enabled: true, Policy: "sheet-on-select", DefaultWidthRatio: 1.0},
		},
	}
	if err := ValidateManifest(valid, false); err != nil {
		t.Fatalf("expected valid manifest, got error: %v", err)
	}
	if got := valid.RightSide.Sheet.DefaultWidthRatio; got != MaxSheetWidthRatio {
		t.Fatalf("expected ratio clamped to %v, got %v", MaxSheetWidthRatio, got)
	}

	// Reserved prefix rejected for third-party plugins.
	reserved := *valid
	reserved.ID = "verdor-browser"
	if err := ValidateManifest(&reserved, false); err == nil {
		t.Fatal("expected reserved prefix verdor-* to be rejected for external plugin")
	}
	if err := ValidateManifest(&reserved, true); err != nil {
		t.Fatalf("expected reserved prefix allowed for builtin, got: %v", err)
	}

	// URL pattern matcher.
	if !MatchURLPattern("https://linear.app/{workspace}/issue/{issueId}", "https://linear.app/verdor/issue/VER-42") {
		t.Fatal("expected Linear URL pattern to match")
	}
	if MatchURLPattern("https://linear.app/{workspace}/issue/{issueId}", "https://github.com/verdor/issue/VER-42") {
		t.Fatal("expected mismatched host not to match")
	}
}

func TestReadSandboxedAssetTraversalSymlinkSizeAndETag(t *testing.T) {
	dir := t.TempDir()
	uiDir := filepath.Join(dir, "ui")
	if err := os.MkdirAll(filepath.Join(uiDir, "assets"), 0o700); err != nil {
		t.Fatal(err)
	}
	indexHTML := []byte("<html><body>hello plugin</body></html>")
	if err := os.WriteFile(filepath.Join(uiDir, "index.html"), indexHTML, 0o600); err != nil {
		t.Fatal(err)
	}

	// Outside secret file that symlink/traversal must never read.
	secretFile := filepath.Join(dir, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("TOP_SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secretFile, filepath.Join(uiDir, "escape.txt")); err != nil {
		t.Fatal(err)
	}

	// 1. Valid read + ETag.
	resp, err := ReadSandboxedAsset(dir, "abc123hash", "index.html", "")
	if err != nil {
		t.Fatalf("ReadSandboxedAsset index.html failed: %v", err)
	}
	if resp.NotModified || string(resp.Content) != string(indexHTML) || resp.Etag != `"abc123hash"` {
		t.Fatalf("unexpected asset response: %+v", resp)
	}

	// 2. ETag hit -> not_modified with zero content.
	cached, err := ReadSandboxedAsset(dir, "abc123hash", "index.html", `"abc123hash"`)
	if err != nil {
		t.Fatalf("ETag hit read failed: %v", err)
	}
	if !cached.NotModified || len(cached.Content) != 0 {
		t.Fatalf("expected not_modified=true and empty content, got %+v", cached)
	}

	// 3. Traversal blocked.
	if _, err := ReadSandboxedAsset(dir, "abc123hash", "../secret.txt", ""); err == nil {
		t.Fatal("expected ../ traversal to be blocked")
	}

	// 4. Symlink escape blocked.
	if _, err := ReadSandboxedAsset(dir, "abc123hash", "escape.txt", ""); err == nil {
		t.Fatal("expected symlink escape to be blocked")
	}

	// 5. > 5 MiB file blocked.
	big := make([]byte, MaxPluginAssetBytes+1)
	if err := os.WriteFile(filepath.Join(uiDir, "big.bin"), big, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSandboxedAsset(dir, "abc123hash", "big.bin", ""); err == nil {
		t.Fatal("expected >5 MiB file to be blocked")
	}
}

func TestHostCallbackPermissionsSSRFAndSecretIsolation(t *testing.T) {
	notices := &spyNoticePublisher{}
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "secrets.json"), []byte(`{"api_key":"sk-plugin-123","other_key":"nope"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "demo-sec",
		DisplayName:   "Demo Security",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIRightSide},
			Uses:     []string{pluginsdk.AbilityHostHTTP, pluginsdk.AbilityHostSecret, pluginsdk.AbilityHostUiEffect},
		},
		Permissions: []string{"network:example.com", "secret:api_key"},
		RightSide: &RightSideConfig{
			Register: true,
			Sheet:    &RightSideSheetConfig{Enabled: false, Policy: "locked-compact"},
		},
	}
	auth := &PluginSessionAuth{
		PluginID:           manifest.ID,
		DataDir:            dataDir,
		Manifest:           manifest,
		GrantedPermissions: []string{"network:example.com", "secret:api_key"},
	}

	hub := NewHostCallbackHub(notices, nil)
	ctx := context.Background()

	// 1. Secret allowed vs denied.
	secResp, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "api_key"})
	if err != nil || !secResp.Found || secResp.Value != "sk-plugin-123" {
		t.Fatalf("expected allowed secret api_key, got resp=%+v err=%v", secResp, err)
	}
	if _, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "other_key"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for undeclared secret:other_key, got %v", err)
	}

	// 2. SSRF blocks loopback/IP literal.
	if _, err := hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{Url: "http://127.0.0.1:8080/admin"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected SSRF block on 127.0.0.1, got %v", err)
	}

	// 3. Undeclared domain blocked.
	if _, err := hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{Url: "https://evil.org/steal"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for undeclared domain evil.org, got %v", err)
	}

	// 4. EmitUiEffect blocks open_tab (missing ui:open_tab) and open_sheet (locked-compact).
	if _, err := hub.EmitUiEffectForAuth(ctx, auth, &pluginv1.EmitUiEffectRequest{OpenTab: true}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for open_tab without ui:open_tab, got %v", err)
	}
	if _, err := hub.EmitUiEffectForAuth(ctx, auth, &pluginv1.EmitUiEffectRequest{OpenSheet: true}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for open_sheet on locked-compact plugin, got %v", err)
	}
	if _, err := hub.EmitUiEffectForAuth(ctx, auth, &pluginv1.EmitUiEffectRequest{RefreshView: true}); err != nil {
		t.Fatalf("expected refresh_view allowed, got %v", err)
	}
	if len(notices.effects) != 1 {
		t.Fatalf("expected 1 emitted ui effect, got %d", len(notices.effects))
	}

	// 5. Allowed local httptest fetch when allowPrivateForTest enabled.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied-ok"))
	}))
	defer srv.Close()

	testHub := NewHostCallbackHub(notices, nil, WithCallbackAllowPrivateForTest())
	testAuth := *auth
	testAuth.Manifest = &Manifest{
		SchemaVersion: 1,
		ID:            "demo-sec",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostHTTP}},
		Permissions:   []string{"network:127.0.0.1"},
	}
	testAuth.GrantedPermissions = []string{"network:127.0.0.1"}
	httpResp, err := testHub.HttpFetchForAuth(ctx, &testAuth, &pluginv1.HttpFetchRequest{Url: srv.URL})
	if err != nil || httpResp.StatusCode != 200 || string(httpResp.Body) != "proxied-ok" {
		t.Fatalf("expected proxied fetch ok, got resp=%+v err=%v", httpResp, err)
	}
}

func TestWorkspacePluginUntrustedAndHashAutoRevoke(t *testing.T) {
	store, err := storage.Open(":memory:")
	if err != nil {
		t.Fatalf("open memory sqlite: %v", err)
	}
	defer store.Close()

	wsRoot := t.TempDir()
	pluginDir := filepath.Join(wsRoot, ".verdor", "plugins", "repo-helper")
	if err := os.MkdirAll(filepath.Join(pluginDir, "ui"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pluginDir, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginDir, "ui", "index.html"), []byte("<h1>repo</h1>"), 0o600); err != nil {
		t.Fatal(err)
	}
	wasmPath := filepath.Join(pluginDir, "wasm", "plugin.wasm")
	if err := os.WriteFile(wasmPath, []byte("dummy-wasm-v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	manifestBytes := []byte(`{
		"schemaVersion": 1,
		"id": "repo-helper",
		"displayName": "Repo Helper",
		"version": "0.1.0",
		"runtime": { "kind": "wasm", "entrypoint": "./wasm/plugin.wasm" },
		"abilities": { "provides": ["ui.iframe@v1"] },
		"permissions": ["workspace:read"]
	}`)
	if err := os.WriteFile(filepath.Join(pluginDir, "manifest.json"), manifestBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	notices := &spyNoticePublisher{}
	broker := NewBroker(BrokerConfig{
		Store:         store,
		Notices:       notices,
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
	})
	defer broker.Close()

	ctx := context.Background()

	// 1. Default untrusted -> blocked from reading ui/ asset.
	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{WorkspaceRoot: wsRoot, IncludeDisabled: true})
	if err != nil || len(listResp.Plugins) != 1 {
		t.Fatalf("expected 1 workspace plugin, got resp=%+v err=%v", listResp, err)
	}
	pInfo := listResp.Plugins[0]
	if pInfo.Trusted || pInfo.State != corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED {
		t.Fatalf("expected untrusted workspace plugin, got %+v", pInfo)
	}
	if _, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{
		PluginId:      "repo-helper",
		WorkspaceRoot: wsRoot,
		AssetPath:     "index.html",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected untrusted workspace asset read blocked, got %v", err)
	}

	// 2. Approve hash -> now readable.
	trustResp, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "repo-helper",
		WorkspaceRoot:      wsRoot,
		ManifestHash:       pInfo.ManifestHash,
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: []string{"workspace:read"},
	})
	if err != nil || !trustResp.Plugin.Trusted || !trustResp.Plugin.Enabled {
		t.Fatalf("SetPluginTrust failed: resp=%+v err=%v", trustResp, err)
	}
	assetResp, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{
		PluginId:      "repo-helper",
		WorkspaceRoot: wsRoot,
		AssetPath:     "index.html",
	})
	if err != nil || string(assetResp.Content) != "<h1>repo</h1>" {
		t.Fatalf("expected trusted asset read ok, got resp=%+v err=%v", assetResp, err)
	}

	// 3. Mutate 1 byte of entrypoint -> trust automatically revoked!
	if err := os.WriteFile(wasmPath, []byte("dummy-wasm-v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{
		PluginId:      "repo-helper",
		WorkspaceRoot: wsRoot,
		AssetPath:     "index.html",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected hash mutation to auto-revoke trust, got %v", err)
	}
}

func TestGrpcPluginSubprocessHandshakeCallbackAndCircuitBreaker(t *testing.T) {
	// Build a real external go-grpc-plugin test binary in a temp dir.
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

	// 1. AI tools discovery & bidirectional execution (HostCallback GetSecret + EmitUiEffect).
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

	// 2. GetPluginView + NOT_MODIFIED negotiation.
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

	// 3. preview.Service link.card@v1 resolution.
	previewSvc := preview.NewService(preview.WithPluginResolver(broker))
	linkResp, err := previewSvc.PreviewLink(ctx, &corev1.PreviewLinkRequest{Url: "https://demo.verdor.dev/issues/42"})
	if err != nil || !linkResp.Ok || linkResp.Source != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN || linkResp.Card.Title != "Issue #42" {
		t.Fatalf("expected plugin LinkCard resolution, got %+v err=%v", linkResp, err)
	}

	// 4. RenderPluginTui strips dangerous alt-screen / clear-screen sequences.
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

	// 5. Board status aggregation.
	boardResp, err := broker.ListPluginBoardStatus(ctx, &corev1.ListPluginBoardStatusRequest{})
	if err != nil || len(boardResp.Items) != 1 || boardResp.Items[0].Value != "Passing" {
		t.Fatalf("unexpected board status: %+v err=%v", boardResp, err)
	}

	// 6. Crash circuit breaker: 3 crashes within 60s -> disabled!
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
	// Minimal hand-assembled valid WASM binary exporting:
	//   - memory (1 page)
	//   - verdor_alloc(i32) -> i32 (returns 0)
	//   - verdor_call_tool(i32, i32) -> i64 { loop br 0 end; i64.const 0 }
	wasmInfiniteLoop := []byte{
		0x00, 0x61, 0x73, 0x6d, // magic \0asm
		0x01, 0x00, 0x00, 0x00, // version 1
		// Type section (id=1):
		// type 0: (i32) -> (i32)
		// type 1: (i32, i32) -> (i64)
		0x01, 0x0c, 0x02,
		0x60, 0x01, 0x7f, 0x01, 0x7f,
		0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e,
		// Function section (id=3): func 0 -> type 0, func 1 -> type 1
		0x03, 0x03, 0x02, 0x00, 0x01,
		// Memory section (id=5): 1 memory, min 1 page
		0x05, 0x03, 0x01, 0x00, 0x01,
		// Export section (id=7): memory, verdor_alloc, verdor_call_tool
		0x07, 0x2f, 0x03,
		0x06, 'm', 'e', 'm', 'o', 'r', 'y', 0x02, 0x00,
		0x0c, 'v', 'e', 'r', 'd', 'o', 'r', '_', 'a', 'l', 'l', 'o', 'c', 0x00, 0x00,
		0x10, 'v', 'e', 'r', 'd', 'o', 'r', '_', 'c', 'a', 'l', 'l', '_', 't', 'o', 'o', 'l', 0x00, 0x01,
		// Code section (id=10):
		// body 0: i32.const 0; end
		// body 1: loop (void) br 0 end; i64.const 0; end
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
