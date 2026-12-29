package plugin

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/protobuf/proto"
)

// ==============================
// Stage 1.3 host.window@v1 权限、冷却、配额、跨插件隔离与 61 RPC 测试
// ==============================

func TestHostWindowPermissionsQuotaCooldownAndCrossPluginIsolation(t *testing.T) {
	ctx := context.Background()
	if got := len(pluginv1.HostCallbackService_ServiceDesc.Methods); got != 61 {
		t.Fatalf("expected 61 open Unary HostCallbackService RPCs, got %d", got)
	}

	notices := &spyNoticePublisher{}
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		Notices:       notices,
	})
	defer func() { _ = broker.Close() }()

	hub := broker.CallbackHub()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	hub.nowFn = func() time.Time { return now }

	makeManifest := func(id string, usesWindow bool, perms []string) *Manifest {
		uses := []string{}
		if usesWindow {
			uses = append(uses, pluginsdk.AbilityHostWindow)
		}
		m := &Manifest{
			SchemaVersion: 1,
			ID:            id,
			DisplayName:   id,
			Version:       "1.0.0",
			Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./p.wasm"},
			Abilities: AbilitiesConfig{
				Provides: []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI},
				Uses:     uses,
			},
			Permissions: perms,
			Windows: []PluginWindowBlueprint{
				{WindowKey: "wardrobe", Preset: pluginsdk.WindowPresetPanel, Title: "Wardrobe"},
				{WindowKey: "mascot", Preset: pluginsdk.WindowPresetOverlay, Title: "Mascot"},
			},
		}
		if err := ValidateManifest(m, false); err != nil {
			t.Fatalf("ValidateManifest(%s): %v", id, err)
		}
		return m
	}

	// 1. 未声明 host.window@v1 一律返回 ReasonPluginWindowForbidden。
	noAbilityAuth := &PluginSessionAuth{
		PluginID: "plug-none",
		Manifest: makeManifest("plug-none", false, nil),
		Scope:    InvocationScope{GrantRevision: 1},
	}
	_, err := hub.OpenPluginWindowForAuth(ctx, noAbilityAuth, &pluginv1.OpenPluginWindowRequest{WindowKey: "wardrobe", UserInitiated: true})
	if pe := pluginsdk.ExtractPluginError(err); pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED ||
		!strings.Contains(pe.GetDetailJson(), string(contracts.ReasonPluginWindowForbidden)) {
		t.Fatalf("expected PLUGIN_WINDOW_FORBIDDEN without host.window@v1, got %+v", pe)
	}

	// 2. 无 window:manage 时：仅放行 user_initiated=true 且命中静态蓝图的开窗；后台开窗、动态未登记 key 与 Close 均被拒绝。
	noManageManifest := makeManifest("plug-basic", true, []string{"window:manage"})
	noManageAuth := &PluginSessionAuth{
		PluginID:           "plug-basic",
		Manifest:           noManageManifest,
		GrantedPermissions: nil, // Default-Deny: 未获授 window:manage
		Scope:              InvocationScope{GrantRevision: 1},
	}
	if _, err := hub.OpenPluginWindowForAuth(ctx, noManageAuth, &pluginv1.OpenPluginWindowRequest{
		WindowKey:     "wardrobe",
		UserInitiated: false,
	}); !strings.Contains(pluginsdk.ExtractPluginError(err).GetDetailJson(), string(contracts.ReasonPluginWindowForbidden)) {
		t.Fatalf("expected background open forbidden without window:manage, got %v", err)
	}
	if _, err := hub.OpenPluginWindowForAuth(ctx, noManageAuth, &pluginv1.OpenPluginWindowRequest{
		WindowKey:     "dynamic-run-1",
		UserInitiated: true,
	}); !strings.Contains(pluginsdk.ExtractPluginError(err).GetDetailJson(), string(contracts.ReasonPluginWindowForbidden)) {
		t.Fatalf("expected unregistered dynamic windowKey forbidden without window:manage, got %v", err)
	}
	openResp, err := hub.OpenPluginWindowForAuth(ctx, noManageAuth, &pluginv1.OpenPluginWindowRequest{
		WindowKey:     "wardrobe",
		UserInitiated: true,
	})
	if err != nil || !openResp.GetOk() || openResp.GetWindowKey() != "wardrobe" {
		t.Fatalf("expected user-initiated registered blueprint open allowed, got resp=%+v err=%v", openResp, err)
	}
	if _, err := hub.ClosePluginWindowForAuth(ctx, noManageAuth, &pluginv1.ClosePluginWindowRequest{
		WindowKey: "wardrobe",
	}); !strings.Contains(pluginsdk.ExtractPluginError(err).GetDetailJson(), string(contracts.ReasonPluginWindowForbidden)) {
		t.Fatalf("expected ClosePluginWindow forbidden without window:manage, got %v", err)
	}

	// 3. 获授 window:manage：验证 15 秒后台冷却限流与并发配额（总 <= 3、overlay <= 1、已存在 key 允许复用）。
	authA := &PluginSessionAuth{
		PluginID:           "plug-a",
		Manifest:           makeManifest("plug-a", true, []string{"window:manage"}),
		GrantedPermissions: []string{"window:manage"},
		Scope:              InvocationScope{GrantRevision: 1},
	}
	hcA := newInProcessHostClient(hub, authA)

	if _, err := hcA.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{WindowKey: "mascot", Preset: "overlay", UserInitiated: false}); err != nil {
		t.Fatalf("first non-gesture overlay open failed: %v", err)
	}
	// 15s 内第二次非手势新开窗 -> PLUGIN_WINDOW_RATE_LIMITED。
	_, rateErr := hcA.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{WindowKey: "panel-1", Preset: "panel", UserInitiated: false})
	if pe := pluginsdk.ExtractPluginError(rateErr); pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_RATE_LIMITED ||
		!strings.Contains(pe.GetDetailJson(), string(contracts.ReasonPluginWindowRateLimited)) {
		t.Fatalf("expected PLUGIN_WINDOW_RATE_LIMITED within 15s, got %+v", pe)
	}
	// 推进时钟 15s 后再次非手势开窗成功。
	now = now.Add(PluginWindowAutoOpenCooldown)
	if _, err := hcA.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{WindowKey: "panel-1", Preset: "panel", UserInitiated: false}); err != nil {
		t.Fatalf("expected open allowed after 15s cooldown, got %v", err)
	}
	// 同插件第二个 overlay 被配额拦截（overlay <= 1）。
	_, overlayQuotaErr := hcA.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{WindowKey: "overlay-2", Preset: "overlay", UserInitiated: true})
	if pe := pluginsdk.ExtractPluginError(overlayQuotaErr); pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED ||
		!strings.Contains(pe.GetDetailJson(), string(contracts.ReasonPluginWindowQuotaExceeded)) {
		t.Fatalf("expected overlay quota exceeded, got %+v", pe)
	}
	// 第 3 个窗口 panel-2 成功；第 4 个新窗口 panel-3 被总配额拦截；复用已有 panel-1 成功。
	if _, err := hcA.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{WindowKey: "panel-2", Preset: "panel", UserInitiated: true}); err != nil {
		t.Fatalf("third window should succeed: %v", err)
	}
	if _, err := hcA.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{WindowKey: "panel-3", Preset: "panel", UserInitiated: true}); !strings.Contains(pluginsdk.ExtractPluginError(err).GetDetailJson(), string(contracts.ReasonPluginWindowQuotaExceeded)) {
		t.Fatalf("expected 4th window quota exceeded, got %v", err)
	}
	if _, err := hcA.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{WindowKey: "panel-1", Preset: "panel", UserInitiated: true}); err != nil {
		t.Fatalf("reopening existing windowKey should reuse and succeed: %v", err)
	}

	// 4. ReportPluginWindowState 写入与跨插件严格隔离（plug-a 绝不可见/更新/关闭 plug-b 窗口）。
	authB := &PluginSessionAuth{
		PluginID:           "plug-b",
		Manifest:           makeManifest("plug-b", true, []string{"window:manage"}),
		GrantedPermissions: []string{"window:manage"},
		Scope:              InvocationScope{GrantRevision: 1},
	}
	hcB := newInProcessHostClient(hub, authB)

	if _, err := broker.ReportPluginWindowState(ctx, &corev1.ReportPluginWindowStateRequest{
		ClientId: "desktop-1",
		PluginId: "plug-a",
		Windows: []*corev1.PluginOpenWindowInstance{
			{WindowKey: "mascot", Preset: "overlay", Title: "Mascot", Visible: true, AlwaysOnTop: true, LogicalWidth: 112, LogicalHeight: 121},
		},
	}); err != nil {
		t.Fatalf("ReportPluginWindowState(plug-a): %v", err)
	}
	if _, err := broker.ReportPluginWindowState(ctx, &corev1.ReportPluginWindowStateRequest{
		ClientId: "desktop-1",
		PluginId: "plug-b",
		Windows: []*corev1.PluginOpenWindowInstance{
			{WindowKey: "secret-b", Preset: "panel", Title: "B Only", Visible: true, LogicalWidth: 520, LogicalHeight: 640},
		},
	}); err != nil {
		t.Fatalf("ReportPluginWindowState(plug-b): %v", err)
	}

	listA, err := hcA.Window().List(ctx)
	if err != nil || len(listA.GetWindows()) != 1 || listA.GetWindows()[0].GetWindowKey() != "mascot" {
		t.Fatalf("expected plug-a to see only mascot, got %+v err=%v", listA, err)
	}
	listB, err := hcB.Window().List(ctx)
	if err != nil || len(listB.GetWindows()) != 1 || listB.GetWindows()[0].GetWindowKey() != "secret-b" {
		t.Fatalf("expected plug-b to see only secret-b, got %+v err=%v", listB, err)
	}

	// plug-a 尝试更新或关闭 plug-b 的 secret-b -> PLUGIN_WINDOW_NOT_FOUND。
	_, crossUpdErr := hcA.Window().Update(ctx, &pluginv1.UpdatePluginWindowRequest{WindowKey: "secret-b"})
	if pe := pluginsdk.ExtractPluginError(crossUpdErr); pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND ||
		!strings.Contains(pe.GetDetailJson(), string(contracts.ReasonPluginWindowNotFound)) {
		t.Fatalf("expected cross-plugin Update denied with PLUGIN_WINDOW_NOT_FOUND, got %+v", pe)
	}
	_, crossCloseErr := hcA.Window().Close(ctx, "secret-b")
	if pe := pluginsdk.ExtractPluginError(crossCloseErr); pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND ||
		!strings.Contains(pe.GetDetailJson(), string(contracts.ReasonPluginWindowNotFound)) {
		t.Fatalf("expected cross-plugin Close denied with PLUGIN_WINDOW_NOT_FOUND, got %+v", pe)
	}

	// plug-a 更新自有窗口并核验 NoticeFrame #37 全字段透传（visible / summary done / refresh_view）。
	visTrue := true
	if _, err := hcA.Window().Update(ctx, &pluginv1.UpdatePluginWindowRequest{
		WindowKey:   "mascot",
		Visible:     &visTrue,
		RefreshView: true,
		Summary:     &pluginv1.PluginWindowSummary{Tone: "done", Title: "Finished", BadgeCount: 1},
	}); err != nil {
		t.Fatalf("UpdatePluginWindow(plug-a mascot): %v", err)
	}
	notices.mu.Lock()
	lastNotice := notices.windowCmds[len(notices.windowCmds)-1]
	notices.mu.Unlock()
	if lastNotice.GetOp() != "update" || !lastNotice.GetVisible() || !lastNotice.GetRefreshView() || lastNotice.GetSummary().GetTone() != "done" {
		t.Fatalf("unexpected update PluginWindowCommandNotice: %+v", lastNotice)
	}

	// 关闭自有窗口后，该窗口从快照移除且广播 op=close。
	if _, err := hcA.Window().Close(ctx, "mascot"); err != nil {
		t.Fatalf("ClosePluginWindow(plug-a mascot): %v", err)
	}
	listAAfter, _ := hcA.Window().List(ctx)
	if len(listAAfter.GetWindows()) != 0 {
		t.Fatalf("expected plug-a window list empty after close, got %+v", listAAfter.GetWindows())
	}
}

// ==============================
// WASM Wave 6 四个 host.window@v1 宿主桥接函数实机往返测试
// ==============================

func TestWasmWave6HostWindowBridgesRoundtrip(t *testing.T) {
	ctx := context.Background()
	notices := &spyNoticePublisher{}
	hub := NewHostCallbackHub(notices, nil)
	rt := NewWasmRuntime(hub)
	defer func() { _ = rt.Close() }()

	openReqBytes, err := proto.Marshal(&pluginv1.OpenPluginWindowRequest{
		WindowKey:     "wasm-panel",
		Preset:        pluginsdk.WindowPresetPanel,
		Title:         "From WASM",
		UserInitiated: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	wasmPath := filepath.Join(t.TempDir(), "wave6_window_probe.wasm")
	if err := os.WriteFile(wasmPath, buildWave6WindowBridgeWasm(openReqBytes), 0o600); err != nil {
		t.Fatal(err)
	}

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "wave6-wasm",
		DisplayName:   "Wave6 WASM",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./p.wasm"},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI},
			Uses:     []string{pluginsdk.AbilityHostWindow},
		},
		Permissions: []string{"window:manage"},
		Windows:     []PluginWindowBlueprint{{WindowKey: "wasm-panel", Preset: pluginsdk.WindowPresetPanel}},
	}
	auth := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: []string{"window:manage"},
		Scope:              InvocationScope{GrantRevision: 1},
	}

	// 调用导出函数 verdor_call_tool：内部依次调用 host_open_plugin_window 与 host_list_plugin_windows，
	// 并原样返回 host_open_plugin_window 的响应字节。
	var openResp pluginv1.OpenPluginWindowResponse
	if err := rt.Invoke(ctx, auth, wasmPath, wasmFnCallTool, &pluginv1.CallToolRequest{ToolName: "open"}, &openResp); err != nil {
		t.Fatalf("WASM Wave 6 bridge invoke failed: %v", err)
	}
	if !openResp.GetOk() || openResp.GetWindowKey() != "wasm-panel" {
		t.Fatalf("unexpected WASM host_open_plugin_window response: %+v", &openResp)
	}

	notices.mu.Lock()
	cmdCount := len(notices.windowCmds)
	var cmd *corev1.PluginWindowCommandNotice
	if cmdCount > 0 {
		cmd = notices.windowCmds[0]
	}
	notices.mu.Unlock()
	if cmdCount != 1 || cmd.GetPluginId() != "wave6-wasm" || cmd.GetWindowKey() != "wasm-panel" || cmd.GetOp() != "open" {
		t.Fatalf("expected 1 open notice from WASM host bridge, got count=%d cmd=%+v", cmdCount, cmd)
	}
}

// buildWave6WindowBridgeWasm 构造导入全部 4 个 Wave 6 宿主函数并实际调用 host_open_plugin_window 与
// host_list_plugin_windows 的最小合法 WASM 二进制模块。
func buildWave6WindowBridgeWasm(openReqBytes []byte) []byte {
	hostImports := []string{
		"host_open_plugin_window",
		"host_update_plugin_window",
		"host_close_plugin_window",
		"host_list_plugin_windows",
	}
	const reqOffset = 256

	var mod bytes.Buffer
	mod.Write([]byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00})
	// Type section: 0=(i32,i32)->i64, 1=(i32)->i32, 2=(i32,i32)->()
	writeWasmSection(&mod, 1, []byte{
		0x03,
		0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e,
		0x60, 0x01, 0x7f, 0x01, 0x7f,
		0x60, 0x02, 0x7f, 0x7f, 0x00,
	})

	// Import section: indices 0..3
	var imp bytes.Buffer
	imp.WriteByte(byte(len(hostImports)))
	for _, name := range hostImports {
		writeWasmStr(&imp, "verdor")
		writeWasmStr(&imp, name)
		imp.Write([]byte{0x00, 0x00})
	}
	writeWasmSection(&mod, 2, imp.Bytes())

	// Function section: idx 4=alloc(type 1), idx 5=free(type 2), idx 6=verdor_call_tool(type 0)
	writeWasmSection(&mod, 3, []byte{0x03, 0x01, 0x02, 0x00})
	writeWasmSection(&mod, 5, []byte{0x01, 0x00, 0x01})

	// Global section: bump allocator pointer starting at 2048 (mutable i32)
	var glob bytes.Buffer
	glob.Write([]byte{0x01, 0x7f, 0x01, 0x41})
	writeSignedLEB128(&glob, 2048)
	glob.WriteByte(0x0b)
	writeWasmSection(&mod, 6, glob.Bytes())

	// Export section
	var exp bytes.Buffer
	exp.WriteByte(0x04)
	writeWasmStr(&exp, "memory")
	exp.Write([]byte{0x02, 0x00})
	writeWasmStr(&exp, "verdor_alloc")
	exp.Write([]byte{0x00, 0x04})
	writeWasmStr(&exp, "verdor_free")
	exp.Write([]byte{0x00, 0x05})
	writeWasmStr(&exp, wasmFnCallTool)
	exp.Write([]byte{0x00, 0x06})
	writeWasmSection(&mod, 7, exp.Bytes())

	// verdor_alloc(size): old = g0; g0 = old + size; return old
	fnAlloc := []byte{
		0x01, 0x01, 0x7f, // 1 local i32 (local 1)
		0x23, 0x00, // global.get 0
		0x22, 0x01, // local.tee 1
		0x20, 0x00, // local.get 0 (size)
		0x6a,       // i32.add
		0x24, 0x00, // global.set 0
		0x20, 0x01, // local.get 1
		0x0b,
	}
	fnFree := []byte{0x00, 0x0b}

	// verdor_call_tool: calls host_list_plugin_windows(0, 0), drops result, then returns host_open_plugin_window(reqOffset, len)
	var fnCall bytes.Buffer
	fnCall.WriteByte(0x00)                                         // 0 locals
	fnCall.Write([]byte{0x41, 0x00, 0x41, 0x00, 0x10, 0x03, 0x1a}) // call host_list_plugin_windows(0,0); drop
	fnCall.WriteByte(0x41)
	writeSignedLEB128(&fnCall, reqOffset)
	fnCall.WriteByte(0x41)
	writeSignedLEB128(&fnCall, int64(len(openReqBytes)))
	fnCall.Write([]byte{0x10, 0x00, 0x0b}) // call host_open_plugin_window; end

	var code bytes.Buffer
	code.WriteByte(0x03)
	writeWasmBytes(&code, fnAlloc)
	writeWasmBytes(&code, fnFree)
	writeWasmBytes(&code, fnCall.Bytes())
	writeWasmSection(&mod, 10, code.Bytes())

	// Data section: place encoded OpenPluginWindowRequest at offset 256
	var data bytes.Buffer
	data.Write([]byte{0x01, 0x00, 0x41})
	writeSignedLEB128(&data, reqOffset)
	data.WriteByte(0x0b)
	writeWasmBytes(&data, openReqBytes)
	writeWasmSection(&mod, 11, data.Bytes())
	return mod.Bytes()
}
