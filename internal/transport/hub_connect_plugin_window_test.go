package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// Connect HTTP/1.1 PluginService ReadPluginAssetChunk 与 ReportPluginWindowState 路由测试（design/0091）
// ==============================

func TestConnectHTTP1PluginWindowAndAssetChunkRoutes(t *testing.T) {
	noticeBus := daemon.NewNoticeBus("epoch-win", 0)
	defer noticeBus.Close()
	var capturedNotice *corev1.PluginWindowCommandNotice
	noticeBus.SetPublishHook(func(frame *corev1.NoticeFrame) {
		if cmd := frame.GetPluginWindowCommand(); cmd != nil {
			capturedNotice = cmd
		}
	})

	broker := plugin.NewBroker(plugin.BrokerConfig{
		PluginDataDir: t.TempDir(),
		Notices:       noticeBus,
	})
	defer func() { _ = broker.Close() }()

	defaultOn := true
	m := &plugin.Manifest{
		SchemaVersion: 1,
		ID:            "verdor-win-bridge",
		DisplayName:   "Window Bridge",
		Version:       "1.0.0",
		Runtime:       plugin.RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin:       &plugin.BuiltinManifestConfig{Stage: plugin.BuiltinStageStable, DefaultEnabled: &defaultOn},
		Abilities: plugin.AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI},
			Uses:     []string{pluginsdk.AbilityHostWindow},
		},
		Windows: []plugin.PluginWindowBlueprint{
			{WindowKey: "panel-1", Preset: pluginsdk.WindowPresetPanel, Title: "Panel 1"},
		},
	}

	rawAsset := []byte("HELLO-VERDOR-CONNECT-CHUNK-DATA-0123456789")
	sum := sha256.Sum256(rawAsset)
	wantSHA := hex.EncodeToString(sum[:])

	if err := broker.RegisterBuiltin(plugin.BuiltinPluginEntry{
		Manifest: m,
		Server:   pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, Version: m.Version}),
		AssetsFS: fstest.MapFS{
			"ui/sprite.bin": &fstest.MapFile{Data: rawAsset},
		},
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	handler := NewConnectHTTP1Handler(Services{
		Plugin: daemon.NewPluginServerWithRuntime(nil, broker),
	})

	// 1. 核验两个新增 Unary RPC 自动经 PluginService_ServiceDesc 暴露。
	procs := handler.UnaryProcedures()
	for _, want := range []string{
		corev1.PluginService_ReadPluginAssetChunk_FullMethodName,
		corev1.PluginService_ReportPluginWindowState_FullMethodName,
	} {
		if !slices.Contains(procs, want) {
			t.Fatalf("expected Connect HTTP/1.1 unary route %q registered, got %v", want, procs)
		}
	}

	postJSON := func(procedure, body string) map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, procedure, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s status=%d body=%s", procedure, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode %s json: %v (%s)", procedure, err, rec.Body.String())
		}
		return out
	}

	// 2. 分两片拉取并验证 base64 JSON 编解码与全文件 SHA-256。
	p1 := postJSON(corev1.PluginService_ReadPluginAssetChunk_FullMethodName,
		`{"pluginId":"verdor-win-bridge","assetPath":"sprite.bin","offset":0,"maxBytes":20}`)
	p2 := postJSON(corev1.PluginService_ReadPluginAssetChunk_FullMethodName,
		`{"pluginId":"verdor-win-bridge","assetPath":"sprite.bin","offset":20,"maxBytes":64}`)

	b1, err := base64.StdEncoding.DecodeString(p1["chunk"].(string))
	if err != nil {
		t.Fatalf("decode chunk 1 base64: %v", err)
	}
	b2, err := base64.StdEncoding.DecodeString(p2["chunk"].(string))
	if err != nil {
		t.Fatalf("decode chunk 2 base64: %v", err)
	}
	if !bytes.Equal(append(b1, b2...), rawAsset) || p2["fileSha256"] != wantSHA || p2["eof"] != true {
		t.Fatalf("unexpected chunk roundtrip: p1=%v p2=%v", p1, p2)
	}

	// 3. ReportPluginWindowState Connect JSON 上报并核验写入回调中心快照表。
	repOut := postJSON(corev1.PluginService_ReportPluginWindowState_FullMethodName, `{
  "clientId": "web-client-1",
  "pluginId": "verdor-win-bridge",
  "windows": [{
    "windowKey": "panel-1",
    "preset": "panel",
    "title": "Panel 1",
    "visible": true,
    "focused": true,
    "logicalWidth": 520,
    "logicalHeight": 640
  }]
}`)
	if repOut["ok"] != true {
		t.Fatalf("unexpected ReportPluginWindowState response: %v", repOut)
	}

	listResp, err := broker.CallbackHub().ListPluginWindowsForAuth(context.Background(), &plugin.PluginSessionAuth{
		PluginID: m.ID,
		Manifest: m,
		Scope:    plugin.InvocationScope{GrantRevision: 1},
	}, &pluginv1.ListPluginWindowsRequest{})
	if err != nil || len(listResp.GetWindows()) != 1 || listResp.GetWindows()[0].GetWindowKey() != "panel-1" {
		t.Fatalf("expected reported snapshot visible via ListPluginWindowsForAuth, got %+v err=%v", listResp, err)
	}

	// 4. 核验 NoticeBus 真实扇出 NoticeFrame #37 PluginWindowCommandNotice。
	if _, err := broker.CallbackHub().OpenPluginWindowForAuth(context.Background(), &plugin.PluginSessionAuth{
		PluginID: m.ID,
		Manifest: m,
		Scope:    plugin.InvocationScope{GrantRevision: 1},
	}, &pluginv1.OpenPluginWindowRequest{WindowKey: "panel-1", UserInitiated: true}); err != nil {
		t.Fatalf("OpenPluginWindowForAuth: %v", err)
	}
	if capturedNotice == nil || capturedNotice.GetPluginId() != m.ID || capturedNotice.GetWindowKey() != "panel-1" || !capturedNotice.GetUserInitiated() {
		t.Fatalf("expected NoticeBus to publish NoticeFrame #37 PluginWindowCommandNotice, got %+v", capturedNotice)
	}
}
