package plugin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// Stage 1.1 清单能力注册、蓝图校验与视图转换测试
// ==============================

func TestWindowManifestBlueprintValidationAndConversion(t *testing.T) {
	if len(KnownOpenAbilities) != 28 || len(HostSupportedAbilities) != 28 {
		t.Fatalf("expected 28 open abilities, got known=%d supported=%d", len(KnownOpenAbilities), len(HostSupportedAbilities))
	}
	if KnownOpenAbilities[pluginsdk.AbilityUIWindow] != "provides" {
		t.Fatalf("expected %s provides, got %q", pluginsdk.AbilityUIWindow, KnownOpenAbilities[pluginsdk.AbilityUIWindow])
	}
	if KnownOpenAbilities[pluginsdk.AbilityHostWindow] != "uses" {
		t.Fatalf("expected %s uses, got %q", pluginsdk.AbilityHostWindow, KnownOpenAbilities[pluginsdk.AbilityHostWindow])
	}
	if !slices.Contains(HostSupportedAbilities, pluginsdk.AbilityUIWindow) || !slices.Contains(HostSupportedAbilities, pluginsdk.AbilityHostWindow) {
		t.Fatalf("HostSupportedAbilities missing window abilities")
	}

	// Default-Deny 敏感权限分类：window:manage 与 window:pointer_vector 为敏感，window:wasm_eval 非敏感。
	for _, perm := range []string{"window:manage", "window:pointer_vector"} {
		if !IsSensitivePermission(perm) {
			t.Fatalf("expected %q sensitive (Default-Deny)", perm)
		}
	}
	if IsSensitivePermission("window:wasm_eval") {
		t.Fatal("window:wasm_eval must remain non-sensitive sandbox flag")
	}

	valid := &Manifest{
		SchemaVersion: 1,
		ID:            "window-demo",
		DisplayName:   "Window Demo",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./plugin.wasm"},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI, pluginsdk.AbilityUIIframe},
			Uses:     []string{pluginsdk.AbilityHostWindow},
		},
		Permissions: []string{"window:manage", "window:pointer_vector", "window:wasm_eval"},
		Windows: []PluginWindowBlueprint{
			{
				WindowKey:          "inspector",
				Preset:             pluginsdk.WindowPresetPanel,
				Title:              "Inspector Panel",
				AllowPopOutFromTab: true,
				UIMode:             "html",
				Entry:              "panel.html",
			},
			{
				WindowKey:        "companion",
				Preset:           pluginsdk.WindowPresetOverlay,
				AutoOpenOnEnable: true,
				UIMode:           "declarative",
				ViewID:           "companion",
				ClickThrough:     pluginsdk.WindowClickThroughDynamic,
				Popover:          &WindowPopoverConfig{Enabled: true, ViewID: "pop", MaxWidth: 999, MaxHeight: 10},
				Mobile:           &WindowPlatformFallbackConfig{Mode: "declarative", ViewID: "companion", LiveCapsuleSync: true},
			},
		},
	}
	if err := ValidateManifest(valid, false); err != nil {
		t.Fatalf("valid window manifest failed: %v", err)
	}

	panel := valid.Windows[0]
	if panel.MinWidth != 280 || panel.MinHeight != 240 || panel.DefaultWidth != 520 || panel.DefaultHeight != 640 ||
		!panel.EffectiveResizable() || panel.EffectiveAlwaysOnTop() || panel.EffectiveTransparent() || panel.ChromeMode != "standard" {
		t.Fatalf("unexpected normalized panel blueprint: %+v", panel)
	}
	overlay := valid.Windows[1]
	if overlay.MinWidth != 48 || overlay.MaxWidth != 420 || overlay.DefaultWidth != 120 || overlay.DefaultHeight != 130 ||
		overlay.EffectiveResizable() || !overlay.EffectiveAlwaysOnTop() || !overlay.EffectiveTransparent() || overlay.ChromeMode != "frameless" {
		t.Fatalf("unexpected normalized overlay blueprint: %+v", overlay)
	}
	if overlay.Popover.MaxWidth != 320 || overlay.Popover.MaxHeight != 80 {
		t.Fatalf("expected popover clamped to [160..320]x[80..240], got %+v", overlay.Popover)
	}

	// 表驱动非法蓝图与能力约束矩阵。
	badCases := []struct {
		name   string
		mutate func(m *Manifest)
	}{
		{"unknown window perm", func(m *Manifest) { m.Permissions = []string{"window:*"} }},
		{"ui.window without blueprints", func(m *Manifest) { m.Windows = nil }},
		{"too many blueprints (>8)", func(m *Manifest) {
			m.Windows = make([]PluginWindowBlueprint, MaxPluginWindowBlueprints+1)
			for i := range m.Windows {
				m.Windows[i] = PluginWindowBlueprint{WindowKey: "win-" + string(rune('a'+i)), Preset: "panel"}
			}
		}},
		{"two autoOpenOnEnable", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{
				{WindowKey: "w1", Preset: "panel", AutoOpenOnEnable: true},
				{WindowKey: "w2", Preset: "overlay", AutoOpenOnEnable: true},
			}
		}},
		{"duplicate windowKey", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{
				{WindowKey: "dup", Preset: "panel"},
				{WindowKey: "dup", Preset: "overlay"},
			}
		}},
		{"invalid windowKey", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{{WindowKey: "BadKey", Preset: "panel"}}
		}},
		{"panel minWidth < 280", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{{WindowKey: "p1", Preset: "panel", MinWidth: 200}}
		}},
		{"panel minHeight < 240", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{{WindowKey: "p1", Preset: "panel", MinHeight: 180}}
		}},
		{"overlay width > 420", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{{WindowKey: "o1", Preset: "overlay", DefaultWidth: 500}}
		}},
		{"overlay height < 48", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{{WindowKey: "o1", Preset: "overlay", DefaultHeight: 32}}
		}},
		{"mcp forbids ui.window", func(m *Manifest) {
			m.Runtime = RuntimeConfig{Kind: "mcp", McpServer: "srv"}
			m.Abilities.Uses = nil
		}},
		{"assets forbids host.window", func(m *Manifest) {
			m.Runtime = RuntimeConfig{Kind: "assets"}
			m.Abilities.Uses = []string{pluginsdk.AbilityHostWindow}
		}},
		{"html requires ui.iframe", func(m *Manifest) {
			m.Abilities.Provides = []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI}
			m.Windows = []PluginWindowBlueprint{{WindowKey: "p1", Preset: "panel", UIMode: "html", Entry: "p.html"}}
		}},
		{"declarative non-assets requires ui.sdui", func(m *Manifest) {
			m.Abilities.Provides = []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUIIframe}
			m.Windows = []PluginWindowBlueprint{{WindowKey: "p1", Preset: "panel", UIMode: "declarative"}}
		}},
		{"mobile forbids html mode", func(m *Manifest) {
			m.Windows = []PluginWindowBlueprint{{WindowKey: "p1", Preset: "panel", Mobile: &WindowPlatformFallbackConfig{Mode: "html"}}}
		}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := *valid
			cp.Abilities.Provides = append([]string(nil), valid.Abilities.Provides...)
			cp.Abilities.Uses = append([]string(nil), valid.Abilities.Uses...)
			cp.Permissions = append([]string(nil), valid.Permissions...)
			cp.Windows = append([]PluginWindowBlueprint(nil), valid.Windows...)
			tc.mutate(&cp)
			if err := ValidateManifest(&cp, false); err == nil {
				t.Fatalf("case %q: expected ValidateManifest error, got nil", tc.name)
			}
		})
	}

	// 验证 PluginInfo.Windows (#42) 与 ViewDocument.WindowSummary (#12, 保留 "done" 色调) 双向转换。
	broker := NewBroker(BrokerConfig{PluginDataDir: t.TempDir()})
	defer func() { _ = broker.Close() }()
	dp := &discoveredPlugin{
		manifest:     valid,
		manifestHash: "hash-win",
		source:       "global",
		trust:        broker.grants.Evaluate(context.Background(), "global", "", valid, "hash-win", nil),
	}
	if slices.Contains(dp.trust.GrantedPermissions, "window:manage") || slices.Contains(dp.trust.GrantedPermissions, "window:pointer_vector") {
		t.Fatalf("sensitive window permissions must be Default-Deny, got %v", dp.trust.GrantedPermissions)
	}
	if !slices.Contains(dp.trust.GrantedPermissions, "window:wasm_eval") {
		t.Fatalf("window:wasm_eval should be granted as non-sensitive, got %v", dp.trust.GrantedPermissions)
	}
	info := broker.toPluginInfo(context.Background(), dp, true)
	if len(info.GetWindows()) != 2 || info.GetWindows()[0].GetWindowKey() != "inspector" || !info.GetWindows()[1].GetMobile().GetLiveCapsuleSync() {
		t.Fatalf("unexpected PluginInfo.Windows projection: %+v", info.GetWindows())
	}

	pDoc := &pluginv1.ViewDocument{
		ViewId: "companion",
		WindowSummary: &pluginv1.PluginWindowSummary{
			Tone:            "done",
			Title:           "Build Ready",
			Subtitle:        "All checks passed",
			BadgeCount:      2,
			TargetSessionId: "sess-9",
		},
	}
	cDoc := pluginViewDocToCore(pDoc)
	if cDoc.GetWindowSummary().GetTone() != "done" {
		t.Fatalf("expected window_summary tone 'done' preserved, got %q", cDoc.GetWindowSummary().GetTone())
	}
	back := coreViewDocToPlugin(cDoc)
	if back.GetWindowSummary().GetTone() != "done" || back.GetWindowSummary().GetBadgeCount() != 2 || back.GetWindowSummary().GetTargetSessionId() != "sess-9" {
		t.Fatalf("WindowSummary roundtrip mismatch: %+v", back.GetWindowSummary())
	}
}

// ==============================
// Stage 1.2 ReadPluginAssetChunk 分片、SHA-256、ETag、软链与 64 MiB 限流测试
// ==============================

func TestReadPluginAssetChunkSecurityAndStreaming(t *testing.T) {
	ctx := context.Background()
	pluginsDir := t.TempDir()
	plugDir := filepath.Join(pluginsDir, "chunk-demo")
	uiDir := filepath.Join(plugDir, "ui")
	if err := os.MkdirAll(filepath.Join(uiDir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(plugDir, "manifest.json"), `{
  "schemaVersion": 1,
  "id": "chunk-demo",
  "displayName": "Chunk Demo",
  "version": "1.0.0",
  "runtime": { "kind": "assets" },
  "abilities": { "provides": ["ui.window@v1", "ui.sdui@v1"] },
  "windows": [{ "windowKey": "main", "preset": "overlay", "uiMode": "declarative", "viewId": "main" }]
}`)

	// 1. 构造 2.3 MiB 二进制文件验证跨片拼接、1 MiB 单片钳制、全文件 SHA-256 与 ETag 304。
	payload := bytes.Repeat([]byte("VERDOR-CHUNK-0123456789ABCDEF!"), 80*1024) // ~2.4 MiB
	wantSum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(wantSum[:])
	assetFile := filepath.Join(uiDir, "atlas.bin")
	if err := os.WriteFile(assetFile, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. 构造软链与 >64 MiB 稀疏文件用于安全拦截验证。
	outside := filepath.Join(t.TempDir(), "secret.txt")
	writeTestFile(t, outside, "HOST_SECRET")
	if err := os.Symlink(outside, filepath.Join(uiDir, "escape.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	oversizePath := filepath.Join(uiDir, "huge.bin")
	fHuge, err := os.OpenFile(oversizePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := fHuge.Truncate(MaxPluginAssetChunkFileBytes + 1); err != nil {
		_ = fHuge.Close()
		t.Fatal(err)
	}
	_ = fHuge.Close()

	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    t.TempDir(),
	})
	defer func() { _ = broker.Close() }()

	// 分片拉取并验证 max_bytes 超 1 MiB 自动钳制至 1 MiB。
	var assembled []byte
	var offset uint64
	var etag string
	chunks := 0
	for {
		resp, rErr := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
			PluginId:  "chunk-demo",
			AssetPath: "atlas.bin",
			Offset:    offset,
			MaxBytes:  4 * 1024 * 1024, // 请求 4 MiB，应被钳制为 1 MiB
		})
		if rErr != nil {
			t.Fatalf("ReadPluginAssetChunk(offset=%d): %v", offset, rErr)
		}
		if len(resp.GetChunk()) > MaxPluginAssetChunkBytes {
			t.Fatalf("chunk size %d exceeded 1 MiB clamp", len(resp.GetChunk()))
		}
		if resp.GetFileSha256() != wantSHA || resp.GetTotalBytes() != uint64(len(payload)) {
			t.Fatalf("metadata mismatch: sha=%s total=%d", resp.GetFileSha256(), resp.GetTotalBytes())
		}
		etag = resp.GetEtag()
		assembled = append(assembled, resp.GetChunk()...)
		offset += uint64(len(resp.GetChunk()))
		chunks++
		if resp.GetEof() {
			break
		}
	}
	if chunks != 3 || !bytes.Equal(assembled, payload) {
		t.Fatalf("expected 3 chunks matching payload, got chunks=%d len=%d", chunks, len(assembled))
	}

	// ETag 命中返 NotModified=true 且零载荷。
	resp304, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:    "chunk-demo",
		AssetPath:   "atlas.bin",
		IfNoneMatch: etag,
	})
	if err != nil || !resp304.GetNotModified() || len(resp304.GetChunk()) != 0 {
		t.Fatalf("expected ETag 304 NotModified, got resp=%+v err=%v", resp304, err)
	}

	// 路径穿越与软链逃逸必须拒绝。
	if _, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "chunk-demo",
		AssetPath: "../manifest.json",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected path traversal rejected, got %v", err)
	}
	if _, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "chunk-demo",
		AssetPath: "escape.txt",
	}); err == nil {
		t.Fatal("expected symlink inside ui/ rejected")
	}

	// >64 MiB 返回结构化错误码 ReasonPluginAssetTooLarge。
	_, hugeErr := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "chunk-demo",
		AssetPath: "huge.bin",
	})
	reason, _ := rpcerr.ExtractErrorReason(hugeErr)
	if reason != contracts.ReasonPluginAssetTooLarge {
		t.Fatalf("expected %s for >64MiB asset, got reason=%q err=%v", contracts.ReasonPluginAssetTooLarge, reason, hugeErr)
	}

	// 嵌入式 assetsFS 兼容验证。
	embeddedFS := fstest.MapFS{
		"ui/hello.txt": &fstest.MapFile{Data: []byte("embedded-chunk-ok")},
	}
	fsResp, err := ReadSandboxedAssetChunkFS(embeddedFS, "hash-emb", "hello.txt", 9, 5, "")
	if err != nil || string(fsResp.GetChunk()) != "chunk" || fsResp.GetEof() || fsResp.GetTotalBytes() != 17 {
		t.Fatalf("unexpected embedded chunk response: %+v err=%v", fsResp, err)
	}
}
