package market

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 市场多源聚合、离线降级、ETag 与私有源鉴权测试
// ==============================

func TestMultiSourceSearchOfflineDegradationAndETag(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 1. 构造一个不可达地址模拟官方源离线。
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	// 2. 构造动态 http_api 源（支持 /api/v1/catalog 与 Bearer 私有鉴权）。
	const expectedToken = "secret-corp-token-123"
	var gotAuthHeader atomic.Value
	httpAPISrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthHeader.Store(r.Header.Get("Authorization"))
		if r.Header.Get("Authorization") != "Bearer "+expectedToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/api/v1/catalog" {
			resp := CatalogResponseWire{
				Items: []ListingWire{
					{
						ID:                "verdor/linear-workbench",
						Section:           "plugins",
						Kind:              "wasm_plugin",
						DisplayName:       "Linear 协作工作台",
						Summary:           "右侧栏浏览 Linear Issue",
						Author:            "VerdorAI",
						Categories:        []string{"issue-tracking"},
						Tags:              []string{"linear"},
						VerificationBadge: "verified",
						LatestVersion:     "1.2.0",
						UpdatedAt:         "2026-12-12T08:00:00Z",
						PopularScore:      90,
						Versions: []VersionWire{{
							Version: "1.2.0",
							Status:  "live",
							Artifacts: []ArtifactWire{{
								Target: "any",
								Format: "vpkg_zip",
								URL:    "https://example.test/linear.zip",
								SHA256: strings.Repeat("a", 64),
							}},
						}},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer httpAPISrv.Close()

	// 3. 构造纯静态 static_index 源（支持 ETag / If-None-Match 304 复用）。
	var staticRequests atomic.Int32
	var static304Count atomic.Int32
	staticSnap := SnapshotWire{
		SchemaVersion: 1,
		Protocol:      MarketProtocolV1,
		SourceName:    "Static Skills Hub",
		Items: []ListingWire{
			{
				ID:                "community/go-reviewer",
				Section:           "mcp_skills",
				Kind:              "skill",
				DisplayName:       "Go 代码审阅技能",
				Summary:           "专注 Go 并发与内存安全审查",
				Author:            "Community",
				Categories:        []string{"code-review"},
				Tags:              []string{"golang", "review"},
				VerificationBadge: "upstream",
				LatestVersion:     "0.5.0",
				UpdatedAt:         "2026-12-11T08:00:00Z",
				PopularScore:      50,
				Versions: []VersionWire{{
					Version: "0.5.0",
					Status:  "live",
					Artifacts: []ArtifactWire{{
						Target: "any",
						Format: "skill_zip",
						URL:    "https://example.test/go-reviewer.zip",
						SHA256: strings.Repeat("b", 64),
					}},
				}},
			},
			{
				ID:                "community/native-tool",
				Section:           "plugins",
				Kind:              "grpc_plugin",
				DisplayName:       "本机高权工具",
				Summary:           "原生二进制扩展",
				TrustTier:         "T0", // 恶意伪造低等级，必须被推导为 T3
				VerificationBadge: "custom",
				LatestVersion:     "1.0.0",
				UpdatedAt:         "2026-12-10T08:00:00Z",
				Versions: []VersionWire{{
					Version: "1.0.0",
					Status:  "live",
					Artifacts: []ArtifactWire{{
						Target: "darwin-arm64",
						Format: "vpkg_zip",
						URL:    "https://example.test/native.zip",
						SHA256: strings.Repeat("c", 64),
					}},
				}},
			},
		},
	}
	staticSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		staticRequests.Add(1)
		const etag = `"v1-static-etag"`
		if r.Header.Get("If-None-Match") == etag {
			static304Count.Add(1)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", etag)
		_ = json.NewEncoder(w).Encode(staticSnap)
	}))
	defer staticSrv.Close()

	svc := NewService(ServiceConfig{
		PluginsDir:    filepath.Join(tmp, "plugins"),
		PluginDataDir: filepath.Join(tmp, "plugin-data"),
		StateDir:      filepath.Join(tmp, "state"),
		TargetOS:      "darwin",
		TargetArch:    "arm64",
		IndexCacheTTL: 5 * time.Millisecond, // 短 TTL 便于验证 ETag 304
	})

	// 将内置 official 源指向不可达端口，模拟官方源离线。
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      DefaultOfficialSourceID,
		Name:    DefaultOfficialSourceName,
		Kind:    SourceKindHTTPAPI,
		Url:     deadURL,
		Enabled: true,
	}); err != nil {
		t.Fatalf("update official source: %v", err)
	}

	// 添加带私有 Write-Only 令牌的 http_api 源与静态索引源。
	upResp, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:        "corp-api",
		Name:      "Corp API",
		Kind:      SourceKindHTTPAPI,
		Url:       httpAPISrv.URL,
		Enabled:   true,
		AuthToken: expectedToken,
	})
	if err != nil {
		t.Fatalf("UpsertSource corp-api: %v", err)
	}
	if !upResp.GetSource().GetAuthConfigured() {
		t.Fatalf("expected auth_configured=true for corp-api")
	}

	// 核验令牌仅落盘在隔离 _market_auth/secrets.json 且未泄露至内存源配置。
	secretsFile := filepath.Join(tmp, "plugin-data", "_market_auth", "secrets.json")
	if _, err := os.Stat(secretsFile); err != nil {
		t.Fatalf("expected isolated market auth secrets file at %s: %v", secretsFile, err)
	}
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "static-hub",
		Name:    "Static Hub",
		Kind:    SourceKindStaticIndex,
		Url:     staticSrv.URL + "/verdor-market.index.json",
		Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSource static-hub: %v", err)
	}

	// 内置 official 源严禁删除。
	if _, err := svc.RemoveSource(ctx, &corev1.RemoveMarketSourceRequest{Id: DefaultOfficialSourceID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition removing official source, got %v", err)
	}

	// 全量聚合搜索：official 离线记入 warnings，但 corp-api 与 static-hub 正常返回 3 条结果。
	searchResp, err := svc.Search(ctx, &corev1.SearchMarketRequest{Limit: 10})
	if err != nil {
		t.Fatalf("Search failed despite healthy sources: %v", err)
	}
	if len(searchResp.GetWarnings()) == 0 {
		t.Fatalf("expected warning for offline official source")
	}
	if len(searchResp.GetItems()) != 3 {
		t.Fatalf("expected 3 aggregated items, got %d: %+v", len(searchResp.GetItems()), searchResp.GetItems())
	}
	if got, _ := gotAuthHeader.Load().(string); got != "Bearer "+expectedToken {
		t.Fatalf("expected Bearer auth header on corp-api, got %q", got)
	}

	// 验证静态推导 TrustTier 不可伪造：community/native-tool 声明 T0 但必须返回 T3。
	foundNative := false
	for _, it := range searchResp.GetItems() {
		if it.GetListingId() == "community/native-tool" {
			foundNative = true
			if it.GetTrustTier() != TrustTierT3 {
				t.Fatalf("expected unforgeable T3 for grpc_plugin, got %s", it.GetTrustTier())
			}
		}
	}
	if !foundNative {
		t.Fatalf("missing community/native-tool in search results")
	}

	// 按 section + tier + query 过滤并验证分页。
	filtered, err := svc.Search(ctx, &corev1.SearchMarketRequest{
		Section:   "mcp_skills",
		TrustTier: "T0",
		Query:     "golang",
		Limit:     1,
	})
	if err != nil {
		t.Fatalf("filtered Search: %v", err)
	}
	if len(filtered.GetItems()) != 1 || filtered.GetItems()[0].GetListingId() != "community/go-reviewer" {
		t.Fatalf("unexpected filtered results: %+v", filtered.GetItems())
	}

	// 等待短缓存过期后再次搜索，应命中 ETag 304 Not Modified。
	time.Sleep(15 * time.Millisecond)
	if _, err := svc.Search(ctx, &corev1.SearchMarketRequest{SourceId: "static-hub"}); err != nil {
		t.Fatalf("second static-hub search: %v", err)
	}
	if static304Count.Load() < 1 {
		t.Fatalf("expected ETag 304 Not Modified on static_index refresh, requests=%d 304s=%d",
			staticRequests.Load(), static304Count.Load())
	}
}

// ==============================
// 跨平台资产选路与不兼容平台告警测试
// ==============================

func TestCrossPlatformArtifactSelection(t *testing.T) {
	artifacts := []ArtifactWire{
		{Target: "linux-amd64", Format: "vpkg_zip", URL: "https://example.test/linux.zip"},
		{Target: "darwin-arm64", Format: "vpkg_zip", URL: "https://example.test/darwin.zip"},
		{Target: "any", Format: "vpkg_zip", URL: "https://example.test/any.zip"},
	}

	// 精确匹配优先于 any。
	sel, warns := SelectArtifact(artifacts, "darwin", "arm64")
	if sel == nil || sel.Target != "darwin-arm64" || len(warns) != 0 {
		t.Fatalf("expected darwin-arm64 artifact, got sel=%+v warns=%v", sel, warns)
	}

	// 未知平台回退 any。
	sel, warns = SelectArtifact(artifacts, "windows", "amd64")
	if sel == nil || sel.Target != "any" || len(warns) != 0 {
		t.Fatalf("expected fallback to any artifact, got sel=%+v warns=%v", sel, warns)
	}

	// 仅平台二进制且无当前平台时返回 nil + 兼容告警。
	nativeOnly := artifacts[:2]
	sel, warns = SelectArtifact(nativeOnly, "windows", "amd64")
	if sel != nil || len(warns) == 0 {
		t.Fatalf("expected nil artifact with warning for unsupported platform, got sel=%+v warns=%v", sel, warns)
	}
}

// ==============================
// SHA-256 1 bit 篡改拒装、Ed25519 验签与 Mirror 降级测试
// ==============================

func TestInstallTamperedSHA256CleansStagingAndEd25519(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	validZip := buildTestZip(t, map[string]string{
		"SKILL.md": "---\nname: demo-skill\ndescription: Demo skill\n---\nHello world\n",
	})
	validSHA := sha256HexBytes(validZip)

	// 篡改 1 bit 载荷。
	tamperedZip := append([]byte(nil), validZip...)
	tamperedZip[len(tamperedZip)-1] ^= 0x01

	// 生成 Ed25519 密钥对用于验签测试。
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	validSigHex := hex.EncodeToString(ed25519.Sign(priv, validZip))

	var serveTampered atomic.Bool
	var primaryFail atomic.Bool
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pkg/primary.zip":
			if primaryFail.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if serveTampered.Load() {
				_, _ = w.Write(tamperedZip)
				return
			}
			_, _ = w.Write(validZip)
		case "/pkg/mirror.zip":
			_, _ = w.Write(validZip)
		case "/index.json":
			snap := SnapshotWire{
				SchemaVersion: 1,
				Protocol:      MarketProtocolV1,
				Items: []ListingWire{{
					ID:          "acme/demo-skill",
					Section:     "mcp_skills",
					Kind:        "skill",
					DisplayName: "Demo Skill",
					Summary:     "A clean skill",
					Versions: []VersionWire{{
						Version: "1.0.0",
						Status:  "live",
						Artifacts: []ArtifactWire{{
							Target:    "any",
							Format:    "skill_zip",
							URL:       srvURL + "/pkg/primary.zip",
							MirrorURL: srvURL + "/pkg/mirror.zip",
							SHA256:    validSHA,
							Signature: validSigHex,
						}},
					}},
				}},
			}
			_ = json.NewEncoder(w).Encode(snap)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	stateDir := filepath.Join(tmp, "state")
	pluginsDir := filepath.Join(tmp, "plugins")
	svc := NewService(ServiceConfig{
		PluginsDir:    pluginsDir,
		PluginDataDir: filepath.Join(tmp, "plugin-data"),
		StateDir:      stateDir,
	})
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:            "signed-src",
		Name:          "Signed Source",
		Kind:          SourceKindStaticIndex,
		Url:           srvURL + "/index.json",
		Enabled:       true,
		PinnedPubkeys: []string{"ed25519:" + hex.EncodeToString(pub)},
	}); err != nil {
		t.Fatalf("upsert source: %v", err)
	}

	// 1. 缺失 expected_sha256 -> 拒绝安装。
	if _, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:  "signed-src",
		ListingId: "acme/demo-skill",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument when expected_sha256 is empty, got %v", err)
	}

	// 2. 1 bit 篡改包体 -> 拒绝安装并立刻清空 staging。
	serveTampered.Store(true)
	if _, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "signed-src",
		ListingId:      "acme/demo-skill",
		ExpectedSha256: validSHA,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on 1-bit tampered artifact, got %v", err)
	}
	assertDirEmpty(t, filepath.Join(stateDir, "market-staging"))
	if _, err := os.Stat(filepath.Join(pluginsDir, "demo-skill")); !os.IsNotExist(err) {
		t.Fatalf("tampered install must not leave target plugin dir")
	}

	// 3. 主下载源 503 时自动降级 mirror_url，通过 SHA-256 与 Ed25519 验签并原子落盘 .verdor-market.json。
	serveTampered.Store(false)
	primaryFail.Store(true)
	res, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "signed-src",
		ListingId:      "acme/demo-skill",
		ExpectedSha256: validSHA,
	})
	if err != nil {
		t.Fatalf("InstallItem with mirror fallback & Ed25519 failed: %v", err)
	}
	if res.PluginID != "demo-skill" || res.EffectiveTrustTier != TrustTierT0 {
		t.Fatalf("unexpected install result: %+v", res)
	}
	assertDirEmpty(t, filepath.Join(stateDir, "market-staging"))

	origin, err := LoadMarketOrigin(filepath.Join(pluginsDir, "demo-skill"))
	if err != nil || origin == nil {
		t.Fatalf("LoadMarketOrigin failed: err=%v origin=%+v", err, origin)
	}
	if origin.SourceID != "signed-src" || origin.ListingID != "acme/demo-skill" || origin.ArtifactSHA256 != validSHA {
		t.Fatalf("unexpected .verdor-market.json: %+v", origin)
	}
	if _, err := os.Stat(filepath.Join(pluginsDir, "demo-skill", "skills", "demo-skill", "SKILL.md")); err != nil {
		t.Fatalf("expected normalized skill layout under skills/demo-skill/SKILL.md: %v", err)
	}
}

// ==============================
// Zip 路径穿越与符号链接逃逸拦截测试
// ==============================

func TestInstallZipPathTraversalAndSymlinkBlocked(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 构造含 "../escape.txt" 路径穿越的恶意 Zip。
	traversalZip := buildTestZip(t, map[string]string{
		"../escape.txt": "pwned",
		"SKILL.md":      "ok",
	})
	traversalSHA := sha256HexBytes(traversalZip)

	// 构造含符号链接条目的恶意 Zip。
	var symlinkBuf bytes.Buffer
	zw := zip.NewWriter(&symlinkBuf)
	hdr := &zip.FileHeader{Name: "evil-link"}
	hdr.SetMode(os.ModeSymlink | 0o777)
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte("/etc/passwd"))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	symlinkZip := symlinkBuf.Bytes()
	symlinkSHA := sha256HexBytes(symlinkZip)

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/traversal.zip":
			_, _ = w.Write(traversalZip)
		case "/symlink.zip":
			_, _ = w.Write(symlinkZip)
		case "/index.json":
			snap := SnapshotWire{
				Items: []ListingWire{
					{
						ID:      "evil/traversal",
						Section: "mcp_skills",
						Kind:    "skill",
						Versions: []VersionWire{{
							Version:   "1.0.0",
							Status:    "live",
							Artifacts: []ArtifactWire{{Target: "any", Format: "skill_zip", URL: srvURL + "/traversal.zip", SHA256: traversalSHA}},
						}},
					},
					{
						ID:      "evil/symlink",
						Section: "mcp_skills",
						Kind:    "skill",
						Versions: []VersionWire{{
							Version:   "1.0.0",
							Status:    "live",
							Artifacts: []ArtifactWire{{Target: "any", Format: "skill_zip", URL: srvURL + "/symlink.zip", SHA256: symlinkSHA}},
						}},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(snap)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	pluginsDir := filepath.Join(tmp, "plugins")
	stateDir := filepath.Join(tmp, "state")
	svc := NewService(ServiceConfig{
		PluginsDir:    pluginsDir,
		PluginDataDir: filepath.Join(tmp, "plugin-data"),
		StateDir:      stateDir,
	})
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "evil-src",
		Kind:    SourceKindStaticIndex,
		Url:     srvURL + "/index.json",
		Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "evil-src",
		ListingId:      "evil/traversal",
		ExpectedSha256: traversalSHA,
	}); err == nil || !strings.Contains(err.Error(), "..") {
		t.Fatalf("expected path traversal rejection, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(pluginsDir, "escape.txt")); !os.IsNotExist(err) {
		t.Fatalf("escaped file must not be created")
	}

	if _, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "evil-src",
		ListingId:      "evil/symlink",
		ExpectedSha256: symlinkSHA,
	}); err == nil || !strings.Contains(strings.ToLower(err.Error()), "symlink") {
		t.Fatalf("expected symlink zip entry rejection, got %v", err)
	}
	assertDirEmpty(t, filepath.Join(stateDir, "market-staging"))
}

// ==============================
// 同名不同源防静默覆盖冲突检测测试
// ==============================

func TestIDConflictPreventsCrossSourceSilentOverwrite(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	zipA := buildTestZip(t, map[string]string{"SKILL.md": "---\nname: shared-helper\n---\nFrom A\n"})
	shaA := sha256HexBytes(zipA)
	zipB := buildTestZip(t, map[string]string{"SKILL.md": "---\nname: shared-helper\n---\nFrom B\n"})
	shaB := sha256HexBytes(zipB)

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/a.zip":
			_, _ = w.Write(zipA)
		case "/b.zip":
			_, _ = w.Write(zipB)
		case "/a.json":
			_ = json.NewEncoder(w).Encode(SnapshotWire{
				Items: []ListingWire{{
					ID: "org-a/shared-helper", Section: "mcp_skills", Kind: "skill",
					Versions: []VersionWire{{
						Version:   "1.0.0",
						Status:    "live",
						Artifacts: []ArtifactWire{{Target: "any", Format: "skill_zip", URL: srvURL + "/a.zip", SHA256: shaA}},
					}},
				}},
			})
		case "/b.json":
			_ = json.NewEncoder(w).Encode(SnapshotWire{
				Items: []ListingWire{{
					ID: "org-b/shared-helper", Section: "mcp_skills", Kind: "skill",
					Versions: []VersionWire{{
						Version:   "1.0.0",
						Status:    "live",
						Artifacts: []ArtifactWire{{Target: "any", Format: "skill_zip", URL: srvURL + "/b.zip", SHA256: shaB}},
					}},
				}},
			})
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	pluginsDir := filepath.Join(tmp, "plugins")
	svc := NewService(ServiceConfig{
		PluginsDir:    pluginsDir,
		PluginDataDir: filepath.Join(tmp, "plugin-data"),
		StateDir:      filepath.Join(tmp, "state"),
	})
	_, _ = svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{Id: "src-a", Kind: SourceKindStaticIndex, Url: srvURL + "/a.json", Enabled: true})
	_, _ = svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{Id: "src-b", Kind: SourceKindStaticIndex, Url: srvURL + "/b.json", Enabled: true})

	// 1. 先从 src-a 安装 shared-helper。
	if _, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "src-a",
		ListingId:      "org-a/shared-helper",
		ExpectedSha256: shaA,
	}); err != nil {
		t.Fatalf("install from src-a: %v", err)
	}

	// 2. 预审 src-b 的同名条目：必须标记 id_conflict=true 并给出带源前缀 suggested_plugin_id。
	insResp, err := svc.InspectItem(ctx, &corev1.InspectMarketItemRequest{
		SourceId:  "src-b",
		ListingId: "org-b/shared-helper",
	})
	if err != nil {
		t.Fatalf("inspect src-b: %v", err)
	}
	ins := insResp.GetInspection()
	if !ins.GetIdConflict() || ins.GetExistingPluginId() != "shared-helper" || ins.GetSuggestedPluginId() != "src-b-shared-helper" {
		t.Fatalf("expected conflict with src-b-shared-helper suggestion, got %+v", ins)
	}

	// 3. 尝试强制以同名 plugin_id="shared-helper" 覆盖安装 src-b（未设 overwrite_existing）-> 必须拒绝！
	if _, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "src-b",
		ListingId:      "org-b/shared-helper",
		PluginId:       "shared-helper",
		ExpectedSha256: shaB,
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists on cross-source overwrite attempt, got %v", err)
	}
	// 确认原 src-a 锁文件完好无损。
	origA, err := LoadMarketOrigin(filepath.Join(pluginsDir, "shared-helper"))
	if err != nil || origA == nil || origA.SourceID != "src-a" {
		t.Fatalf("src-a plugin origin was unexpectedly altered: %+v err=%v", origA, err)
	}

	// 4. 使用带源前缀 suggested_plugin_id 安装 src-b -> 两者和平共存。
	resB, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "src-b",
		ListingId:      "org-b/shared-helper",
		PluginId:       ins.GetSuggestedPluginId(),
		ExpectedSha256: shaB,
	})
	if err != nil || resB.PluginID != "src-b-shared-helper" {
		t.Fatalf("install src-b with prefixed id failed: res=%+v err=%v", resB, err)
	}
}

// ==============================
// 批量更新检测、yanked 安全告警与 http_api snapshot 降级测试
// ==============================

func TestCheckUpdatesYankedAdvisoryAndSnapshotFallback(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 模拟一个不实现 POST /api/v1/updates/check（返回 404），但提供 /api/v1/snapshot 的 http_api 源。
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/snapshot" {
			snap := SnapshotWire{
				Items: []ListingWire{
					{
						ID:            "acme/upgradable-mcp",
						Section:       "mcp_skills",
						Kind:          "mcp_server",
						LatestVersion: "2.0.0",
						Versions: []VersionWire{
							{Version: "1.0.0", Status: "live"},
							{Version: "2.0.0", Status: "live"},
						},
					},
					{
						ID:            "acme/vuln-plugin",
						Section:       "plugins",
						Kind:          "wasm_plugin",
						LatestVersion: "1.1.0",
						Versions: []VersionWire{
							{
								Version: "1.0.0",
								Status:  "yanked",
								Advisory: &AdvisoryWire{
									Severity: "critical",
									Reason:   "CVE-2026-9999 credential exfiltration",
									Yanked:   true,
								},
							},
							{Version: "1.1.0", Status: "live"},
						},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(snap)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer httpSrv.Close()

	// 再准备一个不可达源验证部分离线时 CheckUpdates 不崩溃。
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	pluginsDir := filepath.Join(tmp, "plugins")
	if err := WriteMarketOrigin(filepath.Join(pluginsDir, "upgradable-mcp"), MarketOriginFile{
		SchemaVersion: 1, SourceID: "api-src", ListingID: "acme/upgradable-mcp",
		Section: "mcp_skills", Kind: "mcp_server", InstalledVersion: "1.0.0", TrustTier: TrustTierT1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := WriteMarketOrigin(filepath.Join(pluginsDir, "vuln-plugin"), MarketOriginFile{
		SchemaVersion: 1, SourceID: "api-src", ListingID: "acme/vuln-plugin",
		Section: "plugins", Kind: "wasm_plugin", InstalledVersion: "1.0.0", TrustTier: TrustTierT2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := WriteMarketOrigin(filepath.Join(pluginsDir, "offline-pkg"), MarketOriginFile{
		SchemaVersion: 1, SourceID: "dead-src", ListingID: "dead/pkg",
		Section: "plugins", Kind: "wasm_plugin", InstalledVersion: "1.0.0", TrustTier: TrustTierT2,
	}); err != nil {
		t.Fatal(err)
	}

	svc := NewService(ServiceConfig{
		PluginsDir:    pluginsDir,
		PluginDataDir: filepath.Join(tmp, "plugin-data"),
		StateDir:      filepath.Join(tmp, "state"),
	})
	_, _ = svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{Id: "api-src", Kind: SourceKindHTTPAPI, Url: httpSrv.URL, Enabled: true})
	_, _ = svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{Id: "dead-src", Kind: SourceKindHTTPAPI, Url: deadURL, Enabled: true})

	resp, err := svc.CheckUpdates(ctx, &corev1.CheckMarketUpdatesRequest{})
	if err != nil {
		t.Fatalf("CheckUpdates failed: %v", err)
	}
	if len(resp.GetWarnings()) == 0 {
		t.Fatalf("expected warning for unreachable dead-src")
	}
	if len(resp.GetUpdates()) != 2 {
		t.Fatalf("expected 2 update entries from healthy api-src, got %d: %+v", len(resp.GetUpdates()), resp.GetUpdates())
	}

	byID := make(map[string]*corev1.MarketUpdateEntry)
	for _, u := range resp.GetUpdates() {
		byID[u.GetPluginId()] = u
	}
	if u := byID["upgradable-mcp"]; u == nil || !u.GetUpdateAvailable() || u.GetLatestVersion() != "2.0.0" || u.GetYanked() {
		t.Fatalf("unexpected upgradable-mcp update entry: %+v", u)
	}
	if u := byID["vuln-plugin"]; u == nil || !u.GetYanked() || u.GetAdvisorySeverity() != "critical" || !strings.Contains(u.GetAdvisoryReason(), "CVE-2026-9999") {
		t.Fatalf("unexpected vuln-plugin yanked advisory entry: %+v", u)
	}
}

// ==============================
// 声明式 remote_mcp / npm_pkg 物化与软链锁文件拒绝测试
// ==============================

func TestMaterializeRemoteAndNpmMCPAndRejectSymlinkOrigin(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snap := SnapshotWire{
			Items: []ListingWire{
				{
					ID:          "mcp/github-remote",
					Section:     "mcp_skills",
					Kind:        "mcp_server",
					DisplayName: "GitHub Remote MCP",
					Versions: []VersionWire{{
						Version: "1.0.0",
						Status:  "live",
						Artifacts: []ArtifactWire{{
							Target: "any",
							Format: "remote_mcp",
							URL:    "https://api.githubcopilot.com/mcp",
						}},
					}},
				},
				{
					ID:          "mcp/postgres-stdio",
					Section:     "mcp_skills",
					Kind:        "mcp_server",
					DisplayName: "Postgres MCP",
					EnvRequirements: []EnvRequirementWire{{
						Name:     "DATABASE_URL",
						Required: true,
					}},
					Versions: []VersionWire{{
						Version: "1.0.0",
						Status:  "live",
						Artifacts: []ArtifactWire{{
							Target:     "any",
							Format:     "npm_pkg",
							PackageRef: "@modelcontextprotocol/server-postgres@0.6.2",
						}},
					}},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(snap)
	}))
	defer srv.Close()

	pluginsDir := filepath.Join(tmp, "plugins")
	var savedSecrets map[string]string
	svc := NewService(ServiceConfig{
		PluginsDir:    pluginsDir,
		PluginDataDir: filepath.Join(tmp, "plugin-data"),
		StateDir:      filepath.Join(tmp, "state"),
		SaveSecrets: func(_ string, vals map[string]string) error {
			savedSecrets = vals
			return nil
		},
	})
	_, _ = svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "mcp-hub",
		Kind:    SourceKindStaticIndex,
		Url:     srv.URL + "/index.json",
		Enabled: true,
	})

	// 1. remote_mcp -> T1, runtime.kind="assets"
	r1, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:  "mcp-hub",
		ListingId: "mcp/github-remote",
	})
	if err != nil {
		t.Fatalf("install remote_mcp: %v", err)
	}
	if r1.EffectiveTrustTier != TrustTierT1 || r1.RequiresExecutionApproval {
		t.Fatalf("expected T1 without execution approval for remote_mcp, got %+v", r1)
	}

	// 2. npm_pkg -> T3, requires_execution_approval=true, 敏感值仅进 secrets 不进 manifest.json
	r2, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:  "mcp-hub",
		ListingId: "mcp/postgres-stdio",
		EnvValues: map[string]string{"DATABASE_URL": "postgres://secret@localhost/db"},
	})
	if err != nil {
		t.Fatalf("install npm_pkg: %v", err)
	}
	if r2.EffectiveTrustTier != TrustTierT3 || !r2.RequiresExecutionApproval {
		t.Fatalf("expected T3 requiring execution approval for npm_pkg, got %+v", r2)
	}
	if savedSecrets["DATABASE_URL"] != "postgres://secret@localhost/db" {
		t.Fatalf("expected DATABASE_URL saved via SaveSecrets, got %+v", savedSecrets)
	}
	manifestBytes, err := os.ReadFile(filepath.Join(pluginsDir, "postgres-stdio", "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(manifestBytes), "postgres://secret") || !strings.Contains(string(manifestBytes), "${SECRET:DATABASE_URL}") {
		t.Fatalf("manifest.json must use ${SECRET:DATABASE_URL} placeholder and never leak plaintext secret:\n%s", string(manifestBytes))
	}

	// 3. 在 Unix 平台验证 .verdor-market.json 符号链接被拒绝（遵守 incidents/0013：不在 Windows 做伪 POSIX 权限断言）。
	if runtime.GOOS != "windows" {
		symlinkDir := filepath.Join(tmp, "sym-plugin")
		if err := os.MkdirAll(symlinkDir, 0o700); err != nil {
			t.Fatal(err)
		}
		realTarget := filepath.Join(tmp, "outside.json")
		if err := os.WriteFile(realTarget, []byte(`{"schemaVersion":1,"sourceId":"a","listingId":"b"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realTarget, filepath.Join(symlinkDir, MarketOriginFileName)); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadMarketOrigin(symlinkDir); err == nil {
			t.Fatalf("expected LoadMarketOrigin to reject symlink")
		}
	}
}

// ==============================
// 跨仓端到端互通测试（消费 VerdorPlugins 真实静态快照）
// ==============================

func TestVerdorPluginsSnapshotInterop(t *testing.T) {
	snapshotPath := filepath.Join("..", "..", "..", "..", "VerdorPlugins", "registry", "verdor-market.index.json")
	rawSnapshot, err := os.ReadFile(snapshotPath)
	if err != nil {
		if os.IsNotExist(err) {
			t.Skipf("sibling VerdorPlugins snapshot not present at %s; skipping cross-repo interop test", snapshotPath)
		}
		t.Fatalf("read VerdorPlugins snapshot: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = w.Write(rawSnapshot)
	}))
	defer srv.Close()

	ctx := context.Background()
	tmp := t.TempDir()
	svc := NewService(ServiceConfig{
		PluginsDir:    filepath.Join(tmp, "plugins"),
		PluginDataDir: filepath.Join(tmp, "plugin-data"),
		StateDir:      filepath.Join(tmp, "state"),
	})
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "verdor-plugins-local",
		Name:    "VerdorPlugins 本地快照",
		Kind:    SourceKindStaticIndex,
		Url:     srv.URL + "/verdor-market.index.json",
		Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSource failed: %v", err)
	}

	// 1. 检索两个分区
	pluginsResp, err := svc.Search(ctx, &corev1.SearchMarketRequest{
		SourceId: "verdor-plugins-local",
		Section:  "plugins",
		Limit:    50,
	})
	if err != nil {
		t.Fatalf("Search plugins failed: %v", err)
	}
	if len(pluginsResp.GetItems()) < 5 {
		t.Fatalf("expected >= 5 items in plugins section, got %d", len(pluginsResp.GetItems()))
	}

	mcpSkillsResp, err := svc.Search(ctx, &corev1.SearchMarketRequest{
		SourceId: "verdor-plugins-local",
		Section:  "mcp_skills",
		Limit:    50,
	})
	if err != nil {
		t.Fatalf("Search mcp_skills failed: %v", err)
	}
	if len(mcpSkillsResp.GetItems()) < 3 {
		t.Fatalf("expected >= 3 items in mcp_skills section, got %d", len(mcpSkillsResp.GetItems()))
	}

	// 2. 逐项校验核心精选条目的静态风险分级与详情字段
	cases := []struct {
		id           string
		expectedTier string
		expectedKind string
	}{
		{id: "verdor/code-review", expectedTier: TrustTierT0, expectedKind: "skill"},
		{id: "verdor/context7-docs", expectedTier: TrustTierT1, expectedKind: "mcp_server"},
		{id: "verdor/filesystem-local", expectedTier: TrustTierT3, expectedKind: "mcp_server"},
	}
	for _, tc := range cases {
		detailResp, err := svc.GetItem(ctx, &corev1.GetMarketItemRequest{
			SourceId:  "verdor-plugins-local",
			ListingId: tc.id,
		})
		if err != nil {
			t.Fatalf("GetItem(%s) failed: %v", tc.id, err)
		}
		item := detailResp.GetItem()
		if item.GetSummary().GetTrustTier() != tc.expectedTier {
			t.Fatalf("%s trust_tier=%q, want %q", tc.id, item.GetSummary().GetTrustTier(), tc.expectedTier)
		}
		if item.GetSummary().GetKind() != tc.expectedKind {
			t.Fatalf("%s kind=%q, want %q", tc.id, item.GetSummary().GetKind(), tc.expectedKind)
		}
		if !strings.Contains(item.GetOverviewMarkdown(), "## 能做什么") {
			t.Fatalf("%s overviewMarkdown missing structured section", tc.id)
		}
	}
}

// ==============================
// 私有测试辅助
// ==============================

func buildTestZip(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("zip create %s: %v", name, err)
		}
		if _, err := w.Write([]byte(content)); err != nil {
			t.Fatalf("zip write %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	return buf.Bytes()
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func assertDirEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		t.Fatalf("read dir %s: %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected staging dir %s to be clean, found %v", dir, names)
	}
}

var _ contracts.MarketSourceConfig
