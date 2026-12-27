package plugin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// Stage 4.2 二期独立 Live2D 沙箱插件接入样板验证（零闭源入仓、零核心改造）
// ==============================

// TestStage4Live2DExternalSandboxSampleContract 验证独立社区 Live2D 扩展包仅依托
// ui.window@v1(overlay+panel, html) + host.window@v1 + ReadPluginAssetChunk(64 MiB)
// 即可在纯零特权沙箱下完成 .model3.json / 多片 .moc3 读取与独立调试面板拉起。
func TestStage4Live2DExternalSandboxSampleContract(t *testing.T) {
	ctx := context.Background()
	pluginsDir := t.TempDir()
	plugDir := filepath.Join(pluginsDir, "community-live2d-sample")
	modelsDir := filepath.Join(plugDir, "ui", "models")
	if err := os.MkdirAll(modelsDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. 构造纯声明式外部扩展清单（无核心私有协议，且绝不入 MIT 核心源码仓）。
	writeTestFile(t, filepath.Join(plugDir, "manifest.json"), `{
  "schemaVersion": 1,
  "id": "community-live2d-sample",
  "displayName": "Community Live2D Sample",
  "version": "0.1.0",
  "runtime": { "kind": "wasm", "entrypoint": "./plugin.wasm" },
  "abilities": {
    "provides": ["ui.window@v1", "ui.iframe@v1", "ui.sdui@v1"],
    "uses": ["host.window@v1"]
  },
  "permissions": ["window:manage", "window:pointer_vector", "window:wasm_eval"],
  "windows": [
    {
      "windowKey": "stage",
      "preset": "overlay",
      "title": "Live2D 舞台",
      "uiMode": "html",
      "entry": "overlay.html",
      "defaultWidth": 260,
      "defaultHeight": 320,
      "clickThrough": "dynamic_hit_test",
      "mobile": { "mode": "declarative", "viewId": "mobile-card", "liveCapsuleSync": true }
    },
    {
      "windowKey": "motion-lab",
      "preset": "panel",
      "title": "动作映射调试窗",
      "uiMode": "html",
      "entry": "panel.html",
      "defaultWidth": 560,
      "defaultHeight": 640,
      "minWidth": 320,
      "minHeight": 280,
      "resizable": true
    }
  ]
}`)
	writeTestFile(t, filepath.Join(plugDir, "plugin.wasm"), "mock-wasm-entry-bytes")
	writeTestFile(t, filepath.Join(plugDir, "ui", "overlay.html"), "<!doctype html><canvas id=\"l2d\"></canvas>")
	writeTestFile(t, filepath.Join(plugDir, "ui", "panel.html"), "<!doctype html><h1>Motion Mapping</h1>")
	modelJSON := `{"Version":3,"FileReferences":{"Moc":"sample.moc3","Textures":["tex0.png"],"Motions":{"Idle":[{"File":"idle.motion3.json"}]}}}`
	writeTestFile(t, filepath.Join(modelsDir, "sample.model3.json"), modelJSON)

	// 2. 合成 2.2 MiB 模拟 .moc3 二进制以验证多片（>2 片）分片读取与 SHA-256 完整性。
	mocPayload := bytes.Repeat([]byte("MOC3-SANDBOX-SAMPLE-FRAME-012345"), 72*1024) // 2,359,296 B
	mocSum := sha256.Sum256(mocPayload)
	wantSHA := hex.EncodeToString(mocSum[:])
	if err := os.WriteFile(filepath.Join(modelsDir, "sample.moc3"), mocPayload, 0o600); err != nil {
		t.Fatal(err)
	}

	notices := &spyNoticePublisher{}
	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    t.TempDir(),
		Notices:          notices,
	})
	defer func() { _ = broker.Close() }()

	// 验证清单解析、双形态蓝图、非敏感 window:wasm_eval 默认放行及敏感权限 Default-Deny。
	discovered, _, err := LoadManifest(plugDir, false)
	if err != nil {
		t.Fatalf("LoadManifest failed: %v", err)
	}
	if len(discovered.Windows) != 2 ||
		discovered.Windows[0].Preset != pluginsdk.WindowPresetOverlay ||
		discovered.Windows[1].Preset != pluginsdk.WindowPresetPanel {
		t.Fatalf("unexpected Live2D sample window blueprints: %+v", discovered.Windows)
	}
	trust := broker.grants.Evaluate(ctx, "global", "", discovered, "live2d-hash", nil)
	if !slices.Contains(trust.GrantedPermissions, "window:wasm_eval") {
		t.Fatalf("expected window:wasm_eval granted without blocking install, got %v", trust.GrantedPermissions)
	}
	if slices.Contains(trust.GrantedPermissions, "window:pointer_vector") || slices.Contains(trust.GrantedPermissions, "window:manage") {
		t.Fatalf("expected sensitive window permissions Default-Deny, got %v", trust.GrantedPermissions)
	}

	// 验证 .model3.json 经沙箱读取并保持合法 JSON，且路径逃逸被拒。
	metaResp, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "community-live2d-sample",
		AssetPath: "models/sample.model3.json",
	})
	if err != nil {
		t.Fatalf("ReadPluginAssetChunk(model3.json): %v", err)
	}
	var parsedModel map[string]any
	if err := json.Unmarshal(metaResp.GetChunk(), &parsedModel); err != nil || parsedModel["Version"] != float64(3) {
		t.Fatalf("unexpected model3.json payload: %s err=%v", string(metaResp.GetChunk()), err)
	}
	if _, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "community-live2d-sample",
		AssetPath: "../manifest.json",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected parent traversal rejected, got %v", err)
	}

	// 验证 2.2 MiB .moc3 跨 3 片完整重组 + SHA-256 校验 + ETag 304 命中。
	var assembled []byte
	var offset uint64
	var etag string
	chunks := 0
	for {
		resp, rErr := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
			PluginId:  "community-live2d-sample",
			AssetPath: "models/sample.moc3",
			Offset:    offset,
			MaxBytes:  MaxPluginAssetChunkBytes,
		})
		if rErr != nil {
			t.Fatalf("ReadPluginAssetChunk(moc3 offset=%d): %v", offset, rErr)
		}
		if resp.GetFileSha256() != wantSHA {
			t.Fatalf("moc3 sha256 mismatch: got %q want %q", resp.GetFileSha256(), wantSHA)
		}
		etag = resp.GetEtag()
		assembled = append(assembled, resp.GetChunk()...)
		offset += uint64(len(resp.GetChunk()))
		chunks++
		if resp.GetEof() {
			break
		}
	}
	if chunks != 3 || !bytes.Equal(assembled, mocPayload) {
		t.Fatalf("expected 3 exact chunks for mock .moc3, got chunks=%d bytes=%d", chunks, len(assembled))
	}
	hit304, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:    "community-live2d-sample",
		AssetPath:   "models/sample.moc3",
		IfNoneMatch: etag,
	})
	if err != nil || !hit304.GetNotModified() {
		t.Fatalf("expected ETag 304 NotModified, got %+v err=%v", hit304, err)
	}

	// 验证通过 host.window@v1 打开与关闭独立 panel 动作映射调试窗。
	hub := broker.CallbackHub()
	auth := &PluginSessionAuth{
		PluginID:           "community-live2d-sample",
		Manifest:           discovered,
		GrantedPermissions: []string{"window:manage", "window:pointer_vector", "window:wasm_eval"},
		Scope:              InvocationScope{GrantRevision: 1},
	}
	openResp, err := hub.OpenPluginWindowForAuth(ctx, auth, &pluginv1.OpenPluginWindowRequest{
		WindowKey:     "motion-lab",
		BlueprintKey:  "motion-lab",
		Preset:        pluginsdk.WindowPresetPanel,
		Title:         "动作映射调试窗",
		UserInitiated: true,
	})
	if err != nil || !openResp.GetOk() {
		t.Fatalf("OpenPluginWindowForAuth(motion-lab) failed: resp=%+v err=%v", openResp, err)
	}
	notices.mu.Lock()
	cmdCount := len(notices.windowCmds)
	var firstCmd *corev1.PluginWindowCommandNotice
	if cmdCount > 0 {
		firstCmd = notices.windowCmds[0]
	}
	notices.mu.Unlock()
	if cmdCount != 1 || firstCmd.GetWindowKey() != "motion-lab" || firstCmd.GetOp() != "open" {
		t.Fatalf("unexpected open window notice: count=%d first=%+v", cmdCount, firstCmd)
	}
	closeResp, err := hub.ClosePluginWindowForAuth(ctx, auth, &pluginv1.ClosePluginWindowRequest{WindowKey: "motion-lab"})
	if err != nil || !closeResp.GetOk() {
		t.Fatalf("ClosePluginWindowForAuth(motion-lab) failed: resp=%+v err=%v", closeResp, err)
	}
}
