package external

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func buildTestZip(t *testing.T, entries map[string][]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range entries {
		hdr := &zip.FileHeader{
			Name:   name,
			Method: zip.Deflate,
		}
		hdr.SetMode(0o755)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("zip CreateHeader(%s): %v", name, err)
		}
		if _, err := w.Write(content); err != nil {
			t.Fatalf("zip Write(%s): %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip Close: %v", err)
	}
	return buf.Bytes()
}

func buildTestTarGz(t *testing.T, entries map[string][]byte, addSymlink string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for name, content := range entries {
		if err := tw.WriteHeader(&tar.Header{
			Name:     name,
			Mode:     0o755,
			Size:     int64(len(content)),
			Typeflag: tar.TypeReg,
		}); err != nil {
			t.Fatalf("tar WriteHeader(%s): %v", name, err)
		}
		if _, err := tw.Write(content); err != nil {
			t.Fatalf("tar Write(%s): %v", name, err)
		}
	}
	if addSymlink != "" {
		if err := tw.WriteHeader(&tar.Header{
			Name:     addSymlink,
			Typeflag: tar.TypeSymlink,
			Linkname: "/etc/passwd",
		}); err != nil {
			t.Fatalf("tar symlink WriteHeader: %v", err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	return buf.Bytes()
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestACPManagedInstaller_TLSBinaryFlowAndSecurityGuards(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses POSIX shell script artifact")
	}

	goodZip := buildTestZip(t, map[string][]byte{
		"bin/opencode": []byte("#!/bin/sh\necho opencode 1.2.3\n"),
	})
	goodSHA := sha256Hex(goodZip)

	unverifiedBin := []byte("#!/bin/sh\necho cursor-agent 2.0.0\n")
	badZipSlip := buildTestZip(t, map[string][]byte{
		"../escape.sh": []byte("malicious"),
	})
	badSymlinkTar := buildTestTarGz(t, map[string][]byte{
		"goose": []byte("#!/bin/sh\necho ok\n"),
	}, "evil-link")

	var srvURL string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/registry.json":
			plat := "darwin-aarch64"
			doc := map[string]any{
				"version": "1",
				"agents": []map[string]any{
					// 严禁进入白名单的代理，必须被彻底过滤。
					{
						"id":      "claude-acp",
						"version": "9.9.9",
						"distribution": map[string]any{
							"binary": map[string]any{plat: map[string]any{"archive": srvURL + "/opencode.zip", "cmd": "./bin/opencode", "sha256": goodSHA}},
						},
					},
					{
						"id":      "codex-acp",
						"version": "9.9.9",
						"distribution": map[string]any{
							"binary": map[string]any{plat: map[string]any{"archive": srvURL + "/opencode.zip", "cmd": "./bin/opencode", "sha256": goodSHA}},
						},
					},
					// 正常带 SHA256 的 ZIP 代理（opencode）
					{
						"id":      "opencode",
						"version": "1.2.3",
						"distribution": map[string]any{
							"binary": map[string]any{
								plat: map[string]any{
									"archive": srvURL + "/opencode.zip",
									"cmd":     "./bin/opencode",
									"args":    []string{"acp"},
									"sha256":  goodSHA,
								},
							},
						},
					},
					// 无 SHA256 的裸二进制代理（cursor）
					{
						"id":      "cursor",
						"version": "2.0.0",
						"distribution": map[string]any{
							"binary": map[string]any{
								plat: map[string]any{
									"archive": srvURL + "/cursor-raw",
									"cmd":     "./cursor-agent",
									"args":    []string{"acp"},
								},
							},
						},
					},
					// SHA256 故意不匹配（cline）
					{
						"id":      "cline",
						"version": "3.0.0",
						"distribution": map[string]any{
							"binary": map[string]any{
								plat: map[string]any{
									"archive": srvURL + "/opencode.zip",
									"cmd":     "./bin/opencode",
									"sha256":  strings.Repeat("0", 64),
								},
							},
						},
					},
					// Zip Slip 攻击包（kilo）
					{
						"id":      "kilo",
						"version": "1.0.0",
						"distribution": map[string]any{
							"binary": map[string]any{
								plat: map[string]any{
									"archive": srvURL + "/zipslip.zip",
									"cmd":     "./bin/kilo",
									"sha256":  sha256Hex(badZipSlip),
								},
							},
						},
					},
					// Tar symlink 攻击包（goose）
					{
						"id":      "goose",
						"version": "1.0.0",
						"distribution": map[string]any{
							"binary": map[string]any{
								plat: map[string]any{
									"archive": srvURL + "/symlink.tar.gz",
									"cmd":     "./goose",
									"sha256":  sha256Hex(badSymlinkTar),
								},
							},
						},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(doc)
		case "/opencode.zip":
			_, _ = w.Write(goodZip)
		case "/cursor-raw":
			_, _ = w.Write(unverifiedBin)
		case "/zipslip.zip":
			_, _ = w.Write(badZipSlip)
		case "/symlink.tar.gz":
			_, _ = w.Write(badSymlinkTar)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	daemonDir := t.TempDir()
	reg := harness.NewRegistry(harness.DriverDeps{})
	activeTurn := false
	installer := NewACPManagedInstaller(ACPManagedInstallerOptions{
		Registry:      reg,
		DaemonDir:     daemonDir,
		RegistryURL:   srvURL + "/registry.json",
		HTTPClient:    srv.Client(),
		HasActiveTurn: func() bool { return activeTurn },
		GOOS:          "darwin",
		GOARCH:        "arm64",
	})

	ctx := context.Background()

	// 1. 禁止安装未入精选白名单的 claude-acp / codex-acp。
	for _, forbidden := range []string{"claude-acp", "codex-acp", "claude-code", "codex"} {
		var last *corev1.InstallHarnessResponse
		if err := installer.InstallHarness(ctx, &corev1.InstallHarnessRequest{ProviderId: forbidden}, func(f *corev1.InstallHarnessResponse) error {
			last = f
			return nil
		}); err != nil {
			t.Fatalf("InstallHarness(%s) returned transport err: %v", forbidden, err)
		}
		if last == nil || last.GetErrorCode() != InstallErrInvalidProvider {
			t.Fatalf("expected %s rejected with %s, got %+v", forbidden, InstallErrInvalidProvider, last)
		}
	}

	// 2. 正常安装带 SHA256 的 opencode ZIP。
	var stages []corev1.HarnessInstallStage
	if err := installer.InstallHarness(ctx, &corev1.InstallHarnessRequest{ProviderId: "opencode"}, func(f *corev1.InstallHarnessResponse) error {
		stages = append(stages, f.GetStage())
		return nil
	}); err != nil {
		t.Fatalf("InstallHarness(opencode): %v", err)
	}
	if len(stages) == 0 || stages[len(stages)-1] != corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_READY {
		t.Fatalf("expected READY stage, got %v", stages)
	}
	manifest, err := ReadManagedAgentManifest(daemonDir, "opencode")
	if err != nil || manifest == nil || manifest.Version != "1.2.3" || manifest.SHA256 != goodSHA {
		t.Fatalf("unexpected opencode manifest: %+v err=%v", manifest, err)
	}
	if _, statErr := os.Stat(manifest.EntryCmd); statErr != nil {
		t.Fatalf("expected installed binary at %s: %v", manifest.EntryCmd, statErr)
	}

	// 验证白名单缓存已彻底剥离 claude-acp / codex-acp。
	cacheRaw, err := os.ReadFile(filepath.Join(daemonDir, "cache", "acp-registry.json"))
	if err != nil {
		t.Fatalf("read cache: %v", err)
	}
	if strings.Contains(string(cacheRaw), "claude-acp") || strings.Contains(string(cacheRaw), "codex-acp") {
		t.Fatalf("cache leaked forbidden registry IDs: %s", string(cacheRaw))
	}

	// 3. 无 SHA256 的 cursor 必须先返回 UNVERIFIED_REQUIRED，二次确认 allow_unverified=true 后安装成功。
	var unverifiedFrame *corev1.InstallHarnessResponse
	_ = installer.InstallHarness(ctx, &corev1.InstallHarnessRequest{ProviderId: "cursor"}, func(f *corev1.InstallHarnessResponse) error {
		unverifiedFrame = f
		return nil
	})
	if unverifiedFrame == nil || unverifiedFrame.GetErrorCode() != InstallErrUnverified {
		t.Fatalf("expected UNVERIFIED_REQUIRED for cursor, got %+v", unverifiedFrame)
	}
	var verifiedCursorFrame *corev1.InstallHarnessResponse
	_ = installer.InstallHarness(ctx, &corev1.InstallHarnessRequest{ProviderId: "cursor", AllowUnverified: true}, func(f *corev1.InstallHarnessResponse) error {
		verifiedCursorFrame = f
		return nil
	})
	if verifiedCursorFrame == nil || verifiedCursorFrame.GetStage() != corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_READY {
		t.Fatalf("expected READY for cursor with allow_unverified=true, got %+v", verifiedCursorFrame)
	}

	// 4. SHA256 不匹配必须拒装（CHECKSUM_MISMATCH）。
	var mismatchFrame *corev1.InstallHarnessResponse
	_ = installer.InstallHarness(ctx, &corev1.InstallHarnessRequest{ProviderId: "cline"}, func(f *corev1.InstallHarnessResponse) error {
		mismatchFrame = f
		return nil
	})
	if mismatchFrame == nil || mismatchFrame.GetErrorCode() != InstallErrChecksumMismatch {
		t.Fatalf("expected CHECKSUM_MISMATCH, got %+v", mismatchFrame)
	}

	// 5. Zip Slip 与 tar symlink 必须拒装（EXTRACT_FAILED）。
	var zipSlipFrame *corev1.InstallHarnessResponse
	_ = installer.InstallHarness(ctx, &corev1.InstallHarnessRequest{ProviderId: "kilo"}, func(f *corev1.InstallHarnessResponse) error {
		zipSlipFrame = f
		return nil
	})
	if zipSlipFrame == nil || zipSlipFrame.GetErrorCode() != InstallErrExtractFailed {
		t.Fatalf("expected EXTRACT_FAILED for zip slip, got %+v", zipSlipFrame)
	}
	var symlinkFrame *corev1.InstallHarnessResponse
	_ = installer.InstallHarness(ctx, &corev1.InstallHarnessRequest{ProviderId: "goose"}, func(f *corev1.InstallHarnessResponse) error {
		symlinkFrame = f
		return nil
	})
	if symlinkFrame == nil || symlinkFrame.GetErrorCode() != InstallErrExtractFailed {
		t.Fatalf("expected EXTRACT_FAILED for tar symlink, got %+v", symlinkFrame)
	}

	// 6. 验证 P2-2：探测端可从数组格式缓存正确读取最新版本。
	if cachedVer := readCachedRegistryVersion(daemonDir, "opencode"); cachedVer != "1.2.3" {
		t.Fatalf("expected readCachedRegistryVersion=1.2.3, got %q", cachedVer)
	}

	// 7. 验证 P0-1：卸载路径穿越与非精选白名单必须被拒绝且不触碰托管根外目录。
	outsideVictim := filepath.Join(daemonDir, "victim-dir")
	if err := os.MkdirAll(outsideVictim, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, badID := range []string{"../victim-dir", "../../tmp", "claude-code", "codex", "unknown-evil"} {
		if _, err := installer.UninstallHarness(ctx, badID); err == nil {
			t.Fatalf("expected UninstallHarness(%q) rejected", badID)
		}
	}
	if _, statErr := os.Stat(outsideVictim); statErr != nil {
		t.Fatalf("victim-dir outside managed root should remain untouched: %v", statErr)
	}

	// 8. 活跃回合期间阻止卸载；回合结束后成功卸载并清除托管目录。
	activeTurn = true
	if _, err := installer.UninstallHarness(ctx, "opencode"); err == nil {
		t.Fatalf("expected UninstallHarness blocked while active turn running")
	}
	activeTurn = false
	uResp, err := installer.UninstallHarness(ctx, "opencode")
	if err != nil || !uResp.GetUninstalled() {
		t.Fatalf("UninstallHarness(opencode) failed: resp=%+v err=%v", uResp, err)
	}
	if _, statErr := os.Stat(filepath.Join(ManagedAgentsRootDir(daemonDir), "opencode")); !os.IsNotExist(statErr) {
		t.Fatalf("expected managed dir removed, statErr=%v", statErr)
	}
}

func TestACPManagedInstaller_RejectsHTTPSDowngradeRedirect(t *testing.T) {
	plainHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"version":"1","agents":[]}`))
	}))
	defer plainHTTP.Close()

	tlsRedirect := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plainHTTP.URL+"/registry.json", http.StatusFound)
	}))
	defer tlsRedirect.Close()

	inst := NewACPManagedInstaller(ACPManagedInstallerOptions{
		DaemonDir:   t.TempDir(),
		RegistryURL: tlsRedirect.URL + "/registry.json",
		HTTPClient:  tlsRedirect.Client(),
	})
	if _, err := inst.CheckHarnessCatalogUpdates(context.Background(), true); err == nil {
		t.Fatalf("expected HTTPS -> HTTP redirect rejected by CheckRedirect")
	}
}

func TestResolveNPMInstalledBin_StringAndMapForms(t *testing.T) {
	dir := t.TempDir()
	binDir := filepath.Join(dir, "node_modules", ".bin")
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Map form: @google/gemini-cli -> {"gemini": "dist/index.js"}
	geminiPkgDir := filepath.Join(dir, "node_modules", "@google", "gemini-cli")
	if err := os.MkdirAll(geminiPkgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(geminiPkgDir, "package.json"), []byte(`{"name":"@google/gemini-cli","bin":{"gemini":"dist/index.js"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "gemini"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "gemini.cmd"), []byte("@echo off\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	unixRel, err := resolveNPMInstalledBin(dir, "@google/gemini-cli", "", false)
	if err != nil || unixRel != filepath.Join("node_modules", ".bin", "gemini") {
		t.Fatalf("unexpected unix bin: %q err=%v", unixRel, err)
	}
	winRel, err := resolveNPMInstalledBin(dir, "@google/gemini-cli", "", true)
	if err != nil || winRel != filepath.Join("node_modules", ".bin", "gemini.cmd") {
		t.Fatalf("unexpected win bin: %q err=%v", winRel, err)
	}

	// String form: @scope/my-tool -> "bin/cli.js" => binary short name "my-tool"
	strPkgDir := filepath.Join(dir, "node_modules", "@scope", "my-tool")
	if err := os.MkdirAll(strPkgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(strPkgDir, "package.json"), []byte(`{"name":"@scope/my-tool","bin":"bin/cli.js"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "my-tool"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	strRel, err := resolveNPMInstalledBin(dir, "@scope/my-tool", "", false)
	if err != nil || strRel != filepath.Join("node_modules", ".bin", "my-tool") {
		t.Fatalf("unexpected string-form bin: %q err=%v", strRel, err)
	}
}
