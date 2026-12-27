package plugin

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// Stage 1.4 PNG / WebP 纯标准库头解析测试
// ==============================

func TestParseImageDimensionsHeaderPNGAndWebP(t *testing.T) {
	cases := []struct {
		name       string
		header     []byte
		wantW      uint32
		wantH      uint32
		wantFormat string
		wantErr    bool
	}{
		{"PNG v1 1536x1872", buildFakePNGHeader(1536, 1872), 1536, 1872, "png", false},
		{"WebP VP8X v2 1536x2288", buildFakeWebPVP8XHeader(1536, 2288), 1536, 2288, "webp", false},
		{"WebP VP8L v2 1536x2288", buildFakeWebPVP8LHeader(1536, 2288), 1536, 2288, "webp", false},
		{"WebP VP8 lossy v1 1536x1872", buildFakeWebPVP8LossyHeader(1536, 1872), 1536, 1872, "webp", false},
		{"truncated", []byte("RIFF\x00\x00\x00\x00WEBP"), 0, 0, "", true},
		{"non-image", []byte("not-an-image-payload-0123456789"), 0, 0, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, h, format, err := importer.ParseImageDimensionsHeader(tc.header)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %dx%d %s", w, h, format)
				}
				return
			}
			if err != nil || w != tc.wantW || h != tc.wantH || format != tc.wantFormat {
				t.Fatalf("got (%d,%d,%q,%v), want (%d,%d,%q,nil)", w, h, format, err, tc.wantW, tc.wantH, tc.wantFormat)
			}
		})
	}
}

// ==============================
// Stage 1.4 Codex 无 ui/ 只读发现、内存合成视图、白名单分片与隔离护栏测试
// ==============================

func TestCodexPetReadonlyDiscoverySynthesizedViewAndIsolation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	home := filepath.Join(root, "home")

	// 1. 构造 v2 WebP 宠物目录（~/.codex/pets/bamboo-fox）与旧 v1 PNG 目录（~/.codex/avatars/legacy-cat）。
	v2Dir := filepath.Join(home, ".codex", "pets", "bamboo-fox")
	writeTestFile(t, filepath.Join(v2Dir, "pet.json"), `{"id":"bamboo-fox","displayName":"Bamboo Fox","version":"1.2.0","spriteVersionNumber":2}`)
	v2Sprite := buildFakeWebPVP8XHeader(1536, 2288)
	if err := os.WriteFile(filepath.Join(v2Dir, "spritesheet.webp"), v2Sprite, 0o600); err != nil {
		t.Fatal(err)
	}

	v1Dir := filepath.Join(home, ".codex", "avatars", "legacy-cat")
	writeTestFile(t, filepath.Join(v1Dir, "pet.json"), `{"name":"legacy-cat","displayName":"Legacy Cat","spriteVersionNumber":1}`)
	if err := os.WriteFile(filepath.Join(v1Dir, "spritesheet.png"), buildFakePNGHeader(1536, 1872), 0o600); err != nil {
		t.Fatal(err)
	}

	// 尺寸与 spriteVersionNumber 不符的损坏包必须被静默拒绝，不进入发现列表。
	badDir := filepath.Join(home, ".codex", "pets", "broken-size")
	writeTestFile(t, filepath.Join(badDir, "pet.json"), `{"id":"broken-size","spriteVersionNumber":2}`)
	if err := os.WriteFile(filepath.Join(badDir, "spritesheet.webp"), buildFakeWebPVP8XHeader(512, 512), 0o600); err != nil {
		t.Fatal(err)
	}

	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{filepath.Join(root, "managed-plugins")},
		PluginDataDir:    filepath.Join(root, "plugin-data"),
	})
	defer func() { _ = broker.Close() }()
	broker.SetHomeDir(home)

	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins: %v", err)
	}
	if findPluginInfo(listResp.GetPlugins(), "broken-size") != nil {
		t.Fatal("mismatched dimension codex pet pack must not be discovered")
	}

	fox := findPluginInfo(listResp.GetPlugins(), "bamboo-fox")
	if fox == nil || !fox.GetReadonlyExternal() || fox.GetRuntimeKind() != corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_ASSETS {
		t.Fatalf("expected bamboo-fox discovered as readonly assets plugin, got %+v", fox)
	}
	if !slices.Contains(fox.GetAbilitiesProvides(), pluginsdk.AbilityUIWindow) || !slices.Contains(fox.GetAbilitiesProvides(), pluginsdk.AbilityUISDUI) {
		t.Fatalf("expected ui.window@v1 and ui.sdui@v1 provides, got %v", fox.GetAbilitiesProvides())
	}
	if len(fox.GetWindows()) != 1 || fox.GetWindows()[0].GetAutoOpenOnEnable() || fox.GetWindows()[0].GetPreset() != pluginsdk.WindowPresetOverlay {
		t.Fatalf("expected autoOpenOnEnable=false overlay window blueprint, got %+v", fox.GetWindows())
	}
	if findPluginInfo(listResp.GetPlugins(), "legacy-cat") == nil {
		t.Fatal("expected legacy ~/.codex/avatars/* pack discovered")
	}

	// 零写盘原目录断言：v2Dir 内仍仅有 pet.json 与 spritesheet.webp 两项。
	entries, err := os.ReadDir(v2Dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("read-only discovery must not write into source dir, got %d entries (err=%v)", len(entries), err)
	}

	// GetPluginView 返回内存合成 sprite_sheet ViewDocument（绑定 $host.activityState、11 行、3 轮沉降、拖拽、16 向极角）并支持 304。
	viewResp, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "bamboo-fox", ViewId: "mascot"})
	if err != nil || viewResp.GetDocument() == nil || viewResp.GetDocument().GetRoot().GetKind() != "sprite_sheet" {
		t.Fatalf("unexpected GetPluginView response: %+v err=%v", viewResp, err)
	}
	var props map[string]any
	if err := json.Unmarshal([]byte(viewResp.GetDocument().GetRoot().GetPropsJson()), &props); err != nil {
		t.Fatalf("unmarshal sprite_sheet props: %v", err)
	}
	if props["assetPath"] != "spritesheet.webp" || props["rows"].(float64) != 11 {
		t.Fatalf("unexpected sprite_sheet props: %+v", props)
	}
	tb := props["trackBinding"].(map[string]any)
	if tb["stateKey"] != "$host.activityState" {
		t.Fatalf("expected trackBinding.stateKey=$host.activityState, got %+v", tb)
	}
	pa := props["pointerAngleTrack"].(map[string]any)
	if pa["sectorCount"].(float64) != 16 {
		t.Fatalf("expected 16 pointer angle sectors for v2, got %+v", pa)
	}
	view304, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{
		PluginId:        "bamboo-fox",
		ViewId:          "mascot",
		KnownLayoutHash: viewResp.GetDocument().GetLayoutHash(),
		KnownDataRev:    viewResp.GetDocument().GetDataRev(),
	})
	if err != nil || !view304.GetNotModified() {
		t.Fatalf("expected GetPluginView NotModified on matching hash+rev, got %+v err=%v", view304, err)
	}

	// ReadPluginAssetChunk 精确白名单：放行 spritesheet.webp，拒绝同目录 pet.json。
	chunkResp, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "bamboo-fox",
		AssetPath: "spritesheet.webp",
	})
	if err != nil || len(chunkResp.GetChunk()) != len(v2Sprite) || !chunkResp.GetEof() {
		t.Fatalf("expected spritesheet.webp chunk read ok, got %+v err=%v", chunkResp, err)
	}
	_, deniedErr := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "bamboo-fox",
		AssetPath: "pet.json",
	})
	if reason, _ := rpcerr.ExtractErrorReason(deniedErr); reason != contracts.ReasonPluginPermissionDenied {
		t.Fatalf("expected pet.json blocked by allowedAssetFiles allowlist, got reason=%q err=%v", reason, deniedErr)
	}

	// design/0058 隔离护栏：非生产隔离 VERDOR_HOME 绝不越界扫描宿主机 ~/.codex/pets/，仅扫描隔离根下 .codex/pets/。
	isoRoot := filepath.Join(root, "isolated-verdor")
	if err := os.MkdirAll(isoRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	isoPetDir := filepath.Join(isoRoot, ".codex", "pets", "iso-fox")
	writeTestFile(t, filepath.Join(isoPetDir, "pet.json"), `{"id":"iso-fox","displayName":"Iso Fox","spriteVersionNumber":2}`)
	if err := os.WriteFile(filepath.Join(isoPetDir, "spritesheet.webp"), buildFakeWebPVP8XHeader(1536, 2288), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgMgr, err := config.NewManager(config.WithHomeDir(home), config.WithVerdorHome(isoRoot))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	isoBroker := NewBroker(BrokerConfig{
		ConfigManager: cfgMgr,
		PluginDataDir: filepath.Join(isoRoot, "plugin-data"),
	})
	defer func() { _ = isoBroker.Close() }()

	isoList, err := isoBroker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("isolated ListPlugins: %v", err)
	}
	if findPluginInfo(isoList.GetPlugins(), "bamboo-fox") != nil {
		t.Fatal("design/0058 violation: isolated runtime leaked host ~/.codex/pets/bamboo-fox")
	}
	if findPluginInfo(isoList.GetPlugins(), "iso-fox") == nil {
		t.Fatal("expected isolated runtime to discover <isoRoot>/.codex/pets/iso-fox")
	}
}

// ==============================
// Stage 1.4 显式导入 InstallExternalPlugin 标准化拷入 ui/ 闭环测试
// ==============================

func TestCodexPetExplicitInstallMaterializesUIAndStaticView(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	srcDir := filepath.Join(root, "pet-src")
	pluginsDir := filepath.Join(root, "managed-plugins")
	writeTestFile(t, filepath.Join(srcDir, "pet.json"), `{"id":"cloud-panda","displayName":"Cloud Panda","version":"2.0.0","spriteVersionNumber":2}`)
	spriteBytes := buildFakeWebPVP8LHeader(1536, 2288)
	if err := os.WriteFile(filepath.Join(srcDir, "spritesheet.webp"), spriteBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    filepath.Join(root, "plugin-data"),
	})
	defer func() { _ = broker.Close() }()

	instResp, err := broker.InstallExternalPlugin(ctx, &corev1.InstallExternalPluginRequest{
		SourceKind: corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
		Location:   srcDir,
	})
	if err != nil || instResp.GetPlugin() == nil || instResp.GetPlugin().GetPluginId() != "cloud-panda" {
		t.Fatalf("InstallExternalPlugin failed: resp=%+v err=%v", instResp, err)
	}

	// 验证图集与声明式静态视图 JSON 已标准化落盘至 plugins/cloud-panda/ui/。
	if _, err := os.Stat(filepath.Join(pluginsDir, "cloud-panda", "ui", "spritesheet.webp")); err != nil {
		t.Fatalf("expected materialized ui/spritesheet.webp: %v", err)
	}
	if _, err := os.Stat(filepath.Join(pluginsDir, "cloud-panda", "ui", "mascot.view.json")); err != nil {
		t.Fatalf("expected materialized ui/mascot.view.json: %v", err)
	}

	viewResp, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "cloud-panda", ViewId: "mascot"})
	if err != nil || viewResp.GetDocument().GetRoot().GetKind() != "sprite_sheet" {
		t.Fatalf("expected GetPluginView from ui/mascot.view.json, got %+v err=%v", viewResp, err)
	}
	chunkResp, err := broker.ReadPluginAssetChunk(ctx, &corev1.ReadPluginAssetChunkRequest{
		PluginId:  "cloud-panda",
		AssetPath: "spritesheet.webp",
	})
	if err != nil || len(chunkResp.GetChunk()) != len(spriteBytes) || !chunkResp.GetEof() {
		t.Fatalf("expected ReadPluginAssetChunk from installed ui/, got %+v err=%v", chunkResp, err)
	}
}

// ==============================
// 私有 PNG / WebP 最小合法二进制头夹具构造辅助
// ==============================

func buildFakePNGHeader(w, h uint32) []byte {
	buf := make([]byte, 32)
	copy(buf[0:8], []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
	binary.BigEndian.PutUint32(buf[8:12], 13)
	copy(buf[12:16], "IHDR")
	binary.BigEndian.PutUint32(buf[16:20], w)
	binary.BigEndian.PutUint32(buf[20:24], h)
	return buf
}

func buildFakeWebPVP8XHeader(w, h uint32) []byte {
	buf := make([]byte, 32)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], 24)
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8X")
	binary.LittleEndian.PutUint32(buf[16:20], 10)
	wm1 := w - 1
	hm1 := h - 1
	buf[24], buf[25], buf[26] = byte(wm1), byte(wm1>>8), byte(wm1>>16)
	buf[27], buf[28], buf[29] = byte(hm1), byte(hm1>>8), byte(hm1>>16)
	return buf
}

func buildFakeWebPVP8LHeader(w, h uint32) []byte {
	buf := make([]byte, 32)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], 24)
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8L")
	binary.LittleEndian.PutUint32(buf[16:20], 12)
	buf[20] = 0x2f
	bits := ((w - 1) & 0x3FFF) | (((h - 1) & 0x3FFF) << 14)
	binary.LittleEndian.PutUint32(buf[21:25], bits)
	return buf
}

func buildFakeWebPVP8LossyHeader(w, h uint32) []byte {
	buf := make([]byte, 32)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], 24)
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8 ")
	binary.LittleEndian.PutUint32(buf[16:20], 12)
	buf[20] = 0x10 // keyframe (bit 0 == 0)
	buf[23], buf[24], buf[25] = 0x9d, 0x01, 0x2a
	binary.LittleEndian.PutUint16(buf[26:28], uint16(w&0x3FFF))
	binary.LittleEndian.PutUint16(buf[28:30], uint16(h&0x3FFF))
	return buf
}
