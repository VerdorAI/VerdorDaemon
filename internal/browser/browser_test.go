package browser

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type fakeCDPBackend struct {
	mu          sync.Mutex
	cookies     []CookieRecord
	tabs        map[string]string // sessionID -> url
	nextTabNum  int
	closed      bool
	lastInput   string
	lastViewport struct {
		w, h   uint32
		mobile bool
	}
}

func newFakeCDPBackend() *fakeCDPBackend {
	return &fakeCDPBackend{
		tabs: make(map[string]string),
	}
}

func (f *fakeCDPBackend) CreateTab(_ context.Context, initialURL string, width, height uint32) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextTabNum++
	tid := "target-" + string(rune('0'+f.nextTabNum))
	sid := "session-" + string(rune('0'+f.nextTabNum))
	f.tabs[sid] = initialURL
	f.lastViewport.w = width
	f.lastViewport.h = height
	return tid, sid, nil
}

func (f *fakeCDPBackend) CloseTab(_ context.Context, _ string) error { return nil }

func (f *fakeCDPBackend) Navigate(_ context.Context, sessionID, rawURL string) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tabs[sessionID] = rawURL
	return "Title: " + rawURL, rawURL, nil
}

func (f *fakeCDPBackend) GoBack(_ context.Context, _ string) error    { return nil }
func (f *fakeCDPBackend) GoForward(_ context.Context, _ string) error { return nil }
func (f *fakeCDPBackend) Reload(_ context.Context, _ string) error    { return nil }

func (f *fakeCDPBackend) SetViewport(_ context.Context, _ string, width, height uint32, mobile bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastViewport.w = width
	f.lastViewport.h = height
	f.lastViewport.mobile = mobile
	return nil
}

func (f *fakeCDPBackend) DispatchInput(_ context.Context, _ string, req *corev1.BrowserDispatchInputRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastInput = req.GetKind()
	return nil
}

func (f *fakeCDPBackend) CaptureFrame(_ context.Context, _ string, _ uint32) (string, uint32, uint32, error) {
	return "data:image/jpeg;base64,ZmFrZQ==", 1024, 720, nil
}

func (f *fakeCDPBackend) QueryNavigation(_ context.Context, sessionID string) (string, string, bool, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u := f.tabs[sessionID]
	return u, "Page Title", false, false, nil
}

func (f *fakeCDPBackend) GetCookies(_ context.Context) ([]CookieRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]CookieRecord, len(f.cookies))
	copy(out, f.cookies)
	return out, nil
}

func (f *fakeCDPBackend) SetCookies(_ context.Context, cookies []CookieRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cookies = append(f.cookies, cookies...)
	return nil
}

func (f *fakeCDPBackend) ClearCookies(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cookies = nil
	return nil
}

func (f *fakeCDPBackend) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func writeFakeExecutable(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatalf("write fake exec %s: %v", path, err)
	}
}

func TestProbeRuntimeFourTierWaterfall(t *testing.T) {
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")

	// 1. 显式自定义路径无效时必须诚实报错，绝不静默回退到系统浏览器。
	sysChrome := filepath.Join(tmp, "sys", "chrome")
	writeFakeExecutable(t, sysChrome)
	resBadCustom := ProbeRuntime(ProbeOptions{
		DaemonDir:        daemonDir,
		CustomExecutable: filepath.Join(tmp, "does-not-exist"),
		SystemCandidatesFn: func(_, _ string) []candidateSpec {
			return []candidateSpec{{name: "Google Chrome", paths: []string{sysChrome}}}
		},
	})
	if resBadCustom.Available || resBadCustom.Source != RuntimeSourceCustom || resBadCustom.ErrorMessage == "" {
		t.Fatalf("expected invalid custom path to fail honestly, got %+v", resBadCustom)
	}

	// 2. 合法自定义路径优先于系统浏览器。
	customBin := filepath.Join(tmp, "custom", "my-chrome")
	writeFakeExecutable(t, customBin)
	resCustom := ProbeRuntime(ProbeOptions{
		DaemonDir:        daemonDir,
		CustomExecutable: customBin,
		SystemCandidatesFn: func(_, _ string) []candidateSpec {
			return []candidateSpec{{name: "Google Chrome", paths: []string{sysChrome}}}
		},
	})
	if !resCustom.Available || resCustom.Source != RuntimeSourceCustom || resCustom.ExecutablePath != customBin {
		t.Fatalf("expected custom runtime hit, got %+v", resCustom)
	}

	// 3. 无自定义路径时命中第 2 级本机已装系统浏览器。
	resSys := ProbeRuntime(ProbeOptions{
		DaemonDir: daemonDir,
		SystemCandidatesFn: func(_, _ string) []candidateSpec {
			return []candidateSpec{{name: "Microsoft Edge", paths: []string{sysChrome}}}
		},
	})
	if !resSys.Available || resSys.Source != RuntimeSourceSystem || resSys.BrowserName != "Microsoft Edge" {
		t.Fatalf("expected system runtime hit, got %+v", resSys)
	}

	// 4. 既无自定义路径也无系统浏览器、托管目录为空时返回 missing（绝不静默下载）。
	resMissing := ProbeRuntime(ProbeOptions{
		DaemonDir: daemonDir,
		SystemCandidatesFn: func(_, _ string) []candidateSpec {
			return nil
		},
	})
	if resMissing.Available || resMissing.Source != RuntimeSourceMissing {
		t.Fatalf("expected missing runtime, got %+v", resMissing)
	}
}

func TestInstallManagedKernelVerifiesSHA256AndRejectsZipSlip(t *testing.T) {
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")

	// 构造含合法 chrome-headless-shell 的测试压缩包。
	var goodZip bytes.Buffer
	zw := zip.NewWriter(&goodZip)
	hdr := &zip.FileHeader{Name: "chrome-headless-shell-mac-arm64/chrome-headless-shell", Method: zip.Deflate}
	hdr.SetMode(0o700)
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		t.Fatalf("create zip entry: %v", err)
	}
	_, _ = w.Write([]byte("#!/bin/sh\nexit 0\n"))
	_ = zw.Close()

	sum := sha256.Sum256(goodZip.Bytes())
	goodSHA := hex.EncodeToString(sum[:])

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/manifest.json":
			_ = json.NewEncoder(rw).Encode(map[string]any{
				"channels": map[string]any{
					"Stable": map[string]any{
						"version": "135.0.0.1",
						"downloads": map[string]any{
							"chrome-headless-shell": []map[string]any{
								{
									"platform": "mac-arm64",
									"url":      srv.URL + "/kernel.zip",
									"sha256":   goodSHA,
								},
							},
						},
					},
				},
			})
		case "/kernel.zip":
			_, _ = rw.Write(goodZip.Bytes())
		default:
			rw.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var stages []string
	probed, err := InstallManagedKernel(context.Background(), ManagedInstallerOptions{
		DaemonDir:     daemonDir,
		ManifestURL:   srv.URL + "/manifest.json",
		HTTPClient:    srv.Client(),
		GOOS:          "darwin",
		GOARCH:        "arm64",
		AllowInsecure: true,
	}, func(p ManagedInstallProgress) {
		stages = append(stages, p.Stage)
	})
	if err != nil {
		t.Fatalf("InstallManagedKernel failed: %v", err)
	}
	if !probed.Available || probed.Source != RuntimeSourceManaged || probed.ManagedRevision != "135.0.0.1" {
		t.Fatalf("unexpected managed probe result: %+v", probed)
	}
	if len(stages) < 3 {
		t.Fatalf("expected progress stages reported, got %v", stages)
	}

	// 验证第 3 级探测自动命中刚安装的托管内核。
	reProbed := ProbeRuntime(ProbeOptions{
		DaemonDir: daemonDir,
		GOOS:      "darwin",
		GOARCH:    "arm64",
		SystemCandidatesFn: func(_, _ string) []candidateSpec {
			return nil
		},
	})
	if !reProbed.Available || reProbed.Source != RuntimeSourceManaged {
		t.Fatalf("expected ProbeRuntime to hit managed kernel, got %+v", reProbed)
	}

	// 验证 SHA-256 篡改会被拒绝。
	if _, err := InstallManagedKernel(context.Background(), ManagedInstallerOptions{
		DaemonDir:      daemonDir,
		ManifestURL:    srv.URL + "/manifest.json",
		HTTPClient:     srv.Client(),
		GOOS:           "darwin",
		GOARCH:         "arm64",
		AllowInsecure:  true,
		ExpectedSHA256: "0000000000000000000000000000000000000000000000000000000000000000",
	}, nil); err == nil {
		t.Fatalf("expected sha256 mismatch to fail")
	}

	// 验证 Zip Slip 路径穿越被拒绝。
	badZipPath := filepath.Join(tmp, "evil.zip")
	var evilBuf bytes.Buffer
	ezw := zip.NewWriter(&evilBuf)
	ew, _ := ezw.Create("../escape.sh")
	_, _ = ew.Write([]byte("evil"))
	_ = ezw.Close()
	_ = os.WriteFile(badZipPath, evilBuf.Bytes(), 0o600)
	if err := safeExtractZip(badZipPath, filepath.Join(tmp, "extract")); err == nil {
		t.Fatalf("expected zip slip path traversal to be rejected")
	}
}

func TestFilterExactHostCookiesSecurityBoundaries(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	records := []CookieRecord{
		{Name: "sid", Value: "exact-ok", Domain: "app.example.com", Path: "/", Secure: true, Expires: float64(now.Add(time.Hour).Unix())},
		{Name: "dot_exact", Value: "dot-exact-ok", Domain: ".app.example.com", Path: "/docs", Secure: true},
		{Name: "parent_wild", Value: "must-not-leak", Domain: ".example.com", Path: "/", Secure: true},
		{Name: "other_sub", Value: "must-not-leak", Domain: "other.example.com", Path: "/", Secure: true},
		{Name: "expired", Value: "old", Domain: "app.example.com", Path: "/", Secure: true, Expires: float64(now.Add(-time.Minute).Unix())},
		{Name: "wrong_path", Value: "nope", Domain: "app.example.com", Path: "/admin", Secure: true},
		{Name: "plain_ok", Value: "http-ok", Domain: "app.example.com", Path: "/", Secure: false},
	}

	httpsURL, _ := url.Parse("https://app.example.com/docs/page")
	gotHTTPS := FilterExactHostCookies(records, httpsURL, now)
	if len(gotHTTPS) != 3 {
		t.Fatalf("expected 3 matching exact-host https cookies, got %d: %+v", len(gotHTTPS), gotHTTPS)
	}

	// Secure Cookie 严禁通过明文 http:// 发出。
	httpURL, _ := url.Parse("http://app.example.com/docs/page")
	gotHTTP := FilterExactHostCookies(records, httpURL, now)
	if len(gotHTTP) != 1 || gotHTTP[0].Name != "plain_ok" {
		t.Fatalf("expected only non-secure cookie on http://, got %+v", gotHTTP)
	}
}

func TestManagerCookieGateImportAndTabLifecycle(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(config.WithHomeDir(tmp), config.WithMachineID("test-machine"))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}

	fakeBackend := newFakeCDPBackend()
	invalidated := 0
	mgr := NewManager(ManagerOptions{
		ConfigManager:    cfgMgr,
		OnCookiesMutated: func() { invalidated++ },
		ProbeOverride: func(_ ProbeOptions) RuntimeProbeResult {
			return RuntimeProbeResult{
				Available:      true,
				Source:         RuntimeSourceSystem,
				BrowserName:    "Google Chrome",
				ExecutablePath: "/usr/bin/fake-chrome",
			}
		},
		LaunchOverride: func(_ context.Context, _ LaunchOptions) (CDPBackend, error) {
			return fakeBackend, nil
		},
	})
	defer mgr.Close()

	// 导入旧版 Electron persist:verdor-preview Cookie。
	impResp, err := mgr.BrowserImportCookies(ctx, &corev1.BrowserImportCookiesRequest{
		Source: "electron-legacy-preview",
		Cookies: []*corev1.BrowserCookieEntry{
			{Name: "session", Value: "abc123", Domain: "git.example.com", Path: "/", Secure: true},
			{Name: "bad name", Value: "skip", Domain: "git.example.com"},
		},
	})
	if err != nil {
		t.Fatalf("BrowserImportCookies failed: %v", err)
	}
	if impResp.GetImportedCount() != 1 || impResp.GetSkippedCount() != 1 {
		t.Fatalf("unexpected import counts: %+v", impResp)
	}
	if invalidated != 1 {
		t.Fatalf("expected cache invalidation on cookie import")
	}

	// 默认关闭 allow_internal_cookies 时，ExactHostCookies 必须返回空。
	targetURL, _ := url.Parse("https://git.example.com/org/repo")
	if got, _ := mgr.ExactHostCookies(ctx, targetURL); len(got) != 0 {
		t.Fatalf("expected 0 cookies while allow_internal_cookies is false, got %+v", got)
	}

	// 开启 allow_internal_cookies 后仅返回精确主机名 Cookie。
	allowTrue := true
	if _, err := cfgMgr.UpdateSettings(ctx, contracts.SettingsPatch{AllowBrowserInternalCookies: &allowTrue}); err != nil {
		t.Fatalf("UpdateSettings failed: %v", err)
	}
	got, err := mgr.ExactHostCookies(ctx, targetURL)
	if err != nil || len(got) != 1 || got[0].Name != "session" || got[0].Value != "abc123" {
		t.Fatalf("expected exact-host cookie when enabled, got %+v (err=%v)", got, err)
	}

	// 校验 URL 协议白名单：file:// 必须拒绝。
	if _, err := mgr.BrowserOpenTab(ctx, &corev1.BrowserOpenTabRequest{Url: "file:///etc/passwd"}); err == nil {
		t.Fatalf("expected file:// URL to be rejected")
	}

	// 正常打开标签页、切手机视口、派发输入并关闭。
	tabResp, err := mgr.BrowserOpenTab(ctx, &corev1.BrowserOpenTabRequest{
		TabId: "tab-1",
		Url:   "https://git.example.com/org/repo",
	})
	if err != nil || tabResp.GetTab().GetTabId() != "tab-1" {
		t.Fatalf("BrowserOpenTab failed: %+v, err=%v", tabResp, err)
	}
	if _, err := mgr.BrowserControl(ctx, &corev1.BrowserControlRequest{
		TabId:          "tab-1",
		Action:         "set_viewport",
		ViewportPreset: "mobile_390",
	}); err != nil {
		t.Fatalf("set_viewport failed: %v", err)
	}
	if fakeBackend.lastViewport.w != 390 || !fakeBackend.lastViewport.mobile {
		t.Fatalf("expected mobile_390 viewport applied, got %+v", fakeBackend.lastViewport)
	}
	if _, err := mgr.BrowserDispatchInput(ctx, &corev1.BrowserDispatchInputRequest{
		TabId: "tab-1",
		Kind:  "click",
		X:     120,
		Y:     80,
	}); err != nil {
		t.Fatalf("BrowserDispatchInput failed: %v", err)
	}
	if _, err := mgr.BrowserControl(ctx, &corev1.BrowserControlRequest{Action: "clear_cookies"}); err != nil {
		t.Fatalf("clear_cookies failed: %v", err)
	}
	if gotAfterClear, _ := mgr.ExactHostCookies(ctx, targetURL); len(gotAfterClear) != 0 {
		t.Fatalf("expected 0 cookies after clear_cookies, got %+v", gotAfterClear)
	}
}
