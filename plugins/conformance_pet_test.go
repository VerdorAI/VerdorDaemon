package plugins_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
)

// runPetConformanceAssertions 端到端核验官方内置标杆插件 verdor-pet 通过真实 Broker 与
// HostCallbackHub 完整跑通 ui.window@v1 蓝图投影、ReadPluginAssetChunk 大图集分片读取、
// SDUI/Popover/Wardrobe 视图与 host.window@v1 全部 4 个 RPC（Open/Update/Close/List）。
func runPetConformanceAssertions(
	t *testing.T,
	ctx context.Context,
	broker *plugin.Broker,
	petInfo *corev1.PluginInfo,
	notices *spyNoticePublisher,
) {
	t.Helper()
	if petInfo == nil {
		t.Fatal("expected verdor-pet to be registered in BuiltinSpecs")
	}
	if !petInfo.GetTrusted() || petInfo.GetEnabled() || petInfo.GetReleaseStage() != "beta" || petInfo.GetDefaultEnabled() {
		t.Fatalf("unexpected initial verdor-pet PluginInfo: trusted=%v enabled=%v stage=%q defaultEnabled=%v",
			petInfo.GetTrusted(), petInfo.GetEnabled(), petInfo.GetReleaseStage(), petInfo.GetDefaultEnabled())
	}
	if len(petInfo.GetWindows()) != 2 {
		t.Fatalf("expected 2 window blueprints (mascot + wardrobe), got %d", len(petInfo.GetWindows()))
	}

	var mascotBP, wardrobeBP *corev1.PluginWindowBlueprintInfo
	for _, w := range petInfo.GetWindows() {
		switch w.GetWindowKey() {
		case "mascot":
			mascotBP = w
		case "wardrobe":
			wardrobeBP = w
		}
	}
	if mascotBP == nil || mascotBP.GetPreset() != "overlay" || mascotBP.GetAutoOpenOnEnable() ||
		mascotBP.GetPopover().GetViewId() != "mascot-popover" {
		t.Fatalf("unexpected mascot blueprint projection: %+v", mascotBP)
	}
	if wardrobeBP == nil || wardrobeBP.GetPreset() != "panel" || wardrobeBP.GetAutoOpenOnEnable() || !wardrobeBP.GetResizable() {
		t.Fatalf("unexpected wardrobe blueprint projection: %+v", wardrobeBP)
	}

	// 1. 启用 verdor-pet（授予其声明的最小权限集，含 window:manage / window:pointer_vector）。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "verdor-pet",
		ManifestHash:       petInfo.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: petInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("enable verdor-pet failed: %v", err)
	}

	// 2. 通过 ReadPluginAssetChunk 分片读取内嵌 overlay.html 并校验 SHA-256 与 304 协商（确认零内置手绘假图）。
	var htmlBuf bytes.Buffer
	var offset uint64
	var expectedSHA, firstETag string
	for {
		chunkResp, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
			PluginId:  "verdor-pet",
			AssetPath: "overlay.html",
			Offset:    offset,
			MaxBytes:  4 * 1024,
		})
		if err != nil {
			t.Fatalf("ReadPluginAssetChunk(overlay.html, offset=%d) failed: %v", offset, err)
		}
		if expectedSHA == "" {
			expectedSHA = chunkResp.GetFileSha256()
			firstETag = chunkResp.GetEtag()
		}
		htmlBuf.Write(chunkResp.GetChunk())
		offset += uint64(len(chunkResp.GetChunk()))
		if chunkResp.GetEof() {
			if uint64(htmlBuf.Len()) != chunkResp.GetTotalBytes() {
				t.Fatalf("asset size mismatch: read=%d total=%d", htmlBuf.Len(), chunkResp.GetTotalBytes())
			}
			break
		}
	}
	if htmlBuf.Len() == 0 || !strings.Contains(htmlBuf.String(), "verdor-plugin-v1") {
		t.Fatalf("unexpected embedded overlay.html payload len=%d", htmlBuf.Len())
	}
	sum := sha256.Sum256(htmlBuf.Bytes())
	if hex.EncodeToString(sum[:]) != expectedSHA {
		t.Fatalf("overlay.html SHA-256 mismatch: computed=%s resp=%s", hex.EncodeToString(sum[:]), expectedSHA)
	}
	notModResp, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:    "verdor-pet",
		AssetPath:   "overlay.html",
		IfNoneMatch: firstETag,
	})
	if err != nil || !notModResp.GetNotModified() {
		t.Fatalf("expected ReadPluginAssetChunk 304 NotModified, got %+v err=%v", notModResp, err)
	}

	// 3. 验证 mascot / mascot-popover / wardrobe 声明式视图与 window_summary (#12) 投影。
	mascotView, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "verdor-pet", ViewId: "mascot"})
	if err != nil || mascotView.GetDocument().GetRoot().GetKind() != "sprite_sheet" ||
		mascotView.GetDocument().GetWindowSummary().GetTone() != "muted" {
		t.Fatalf("unexpected mascot view: %+v err=%v", mascotView, err)
	}
	popView, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "verdor-pet", ViewId: "mascot-popover"})
	if err != nil || len(popView.GetDocument().GetFooterActions()) == 0 {
		t.Fatalf("unexpected mascot-popover view: %+v err=%v", popView, err)
	}
	wardView, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "verdor-pet", ViewId: "wardrobe"})
	if err != nil || wardView.GetDocument().GetViewId() != "wardrobe" {
		t.Fatalf("unexpected wardrobe view: %+v err=%v", wardView, err)
	}

	// 4. 验证 host.window@v1 全部 4 个 RPC（Open / Update / List / Close）+ ReportPluginWindowState + NoticeFrame #37。
	openAct, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-pet", ViewId: "mascot-popover", ActionId: "open_wardrobe",
	})
	if err != nil || !openAct.GetOk() {
		t.Fatalf("open_wardrobe failed: %+v err=%v", openAct, err)
	}
	cmds := notices.snapshotWindowCommands()
	if len(cmds) == 0 || cmds[len(cmds)-1].GetOp() != "open" || cmds[len(cmds)-1].GetWindowKey() != "wardrobe" || !cmds[len(cmds)-1].GetUserInitiated() {
		t.Fatalf("expected NoticeFrame #37 op=open for wardrobe, got %+v", cmds)
	}

	// 模拟客户端回执两个已打开窗口（mascot + wardrobe），验证 List / Update / Close 闭环。
	if _, err := broker.ReportPluginWindowState(ctx, &corev1.ReportPluginWindowStateRequest{
		ClientId: "desktop-conformance",
		PluginId: "verdor-pet",
		Windows: []*corev1.PluginOpenWindowInstance{
			{WindowKey: "mascot", Preset: "overlay", Visible: true, AlwaysOnTop: true},
			{WindowKey: "wardrobe", Preset: "panel", Visible: true, Focused: true},
		},
	}); err != nil {
		t.Fatalf("ReportPluginWindowState failed: %v", err)
	}

	listData, err := broker.QueryPluginData(ctx, &corev1.QueryPluginDataRequest{PluginId: "verdor-pet", DataKey: "windows"})
	if err != nil || !strings.Contains(listData.GetPayloadJson(), `"mascot"`) || !strings.Contains(listData.GetPayloadJson(), `"wardrobe"`) {
		t.Fatalf("host.window@v1 ListPluginWindows via QueryData(windows) failed: %+v err=%v", listData, err)
	}

	jumpAct, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-pet", ViewId: "wardrobe", ActionId: "trigger_jump",
	})
	if err != nil || !jumpAct.GetOk() {
		t.Fatalf("trigger_jump (UpdatePluginWindow) failed: %+v err=%v", jumpAct, err)
	}
	cmds = notices.snapshotWindowCommands()
	if cmds[len(cmds)-1].GetOp() != "update" || cmds[len(cmds)-1].GetWindowKey() != "mascot" {
		t.Fatalf("expected NoticeFrame #37 op=update for mascot, got %+v", cmds[len(cmds)-1])
	}

	closeAct, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-pet", ViewId: "wardrobe", ActionId: "close_wardrobe",
	})
	if err != nil || !closeAct.GetOk() {
		t.Fatalf("close_wardrobe (ClosePluginWindow) failed: %+v err=%v", closeAct, err)
	}
	cmds = notices.snapshotWindowCommands()
	if cmds[len(cmds)-1].GetOp() != "close" || cmds[len(cmds)-1].GetWindowKey() != "wardrobe" {
		t.Fatalf("expected NoticeFrame #37 op=close for wardrobe, got %+v", cmds[len(cmds)-1])
	}

	// 5. 停用 verdor-pet 后立即拒绝资产分片与视图读取。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId: "verdor-pet", ManifestHash: petInfo.GetManifestHash(),
		Trusted: true, Enabled: false, GrantedPermissions: petInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("disable verdor-pet failed: %v", err)
	}
	if _, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId: "verdor-pet", AssetPath: "overlay.html",
	}); err == nil {
		t.Fatal("expected disabled verdor-pet asset chunk read rejected")
	}
}
