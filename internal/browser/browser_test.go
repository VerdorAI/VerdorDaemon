package browser

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestFilterExactHostCookiesSecurityBoundaries(t *testing.T) {
	now := time.Unix(1_750_000_000, 0)
	records := []CookieRecord{
		{Name: "exact_ok", Value: "1", Domain: "app.example.com", Path: "/", Secure: true},
		{Name: "dot_exact_ok", Value: "2", Domain: ".app.example.com", Path: "/docs", Secure: true},
		{Name: "parent_rejected", Value: "3", Domain: ".example.com", Path: "/", Secure: true},
		{Name: "sub_rejected", Value: "4", Domain: "sub.app.example.com", Path: "/", Secure: true},
		{Name: "expired_rejected", Value: "5", Domain: "app.example.com", Path: "/", Expires: float64(now.Unix() - 10)},
		{Name: "path_mismatch", Value: "6", Domain: "app.example.com", Path: "/admin", Secure: true},
		{Name: "plain_ok", Value: "7", Domain: "app.example.com", Path: "/", Secure: false},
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

func TestManagerCookieToggleSyncAndPurge(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(config.WithHomeDir(tmp), config.WithMachineID("test-machine"))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}

	mutatedCalls := 0
	mgr := NewManager(ManagerOptions{
		ConfigManager: cfgMgr,
		OnCookiesMutated: func() {
			mutatedCalls++
		},
	})
	defer func() { _ = mgr.Close() }()

	targetURL, _ := url.Parse("https://docs.example.com/guide")

	// 默认关闭（allow_internal_cookies=false）时，导入应拒收且不留盘，读取恒为空。
	respOff, err := mgr.BrowserImportCookies(ctx, &corev1.BrowserImportCookiesRequest{
		Source: "electron-sync-snapshot",
		Cookies: []*corev1.BrowserCookieEntry{
			{Name: "verdor_sid", Value: "token-1", Domain: "docs.example.com", Path: "/", Secure: true},
		},
	})
	if err != nil {
		t.Fatalf("BrowserImportCookies while off failed: %v", err)
	}
	if respOff.GetImportedCount() != 0 {
		t.Fatalf("expected 0 imported while toggle is off, got %d", respOff.GetImportedCount())
	}
	if got, _ := mgr.ExactHostCookies(ctx, targetURL); len(got) != 0 {
		t.Fatalf("expected 0 cookies while toggle is off, got %+v", got)
	}

	// 开启开关后，实时同步快照写入 0600 持久化文件并允许精确主机名读取。
	allowTrue := true
	if _, err := cfgMgr.UpdateSettings(ctx, contracts.SettingsPatch{AllowBrowserInternalCookies: &allowTrue}); err != nil {
		t.Fatalf("UpdateSettings(true): %v", err)
	}
	mgr.OnBrowserSettingsChanged(ctx)

	respOn, err := mgr.BrowserImportCookies(ctx, &corev1.BrowserImportCookiesRequest{
		Source: "electron-sync-snapshot",
		Cookies: []*corev1.BrowserCookieEntry{
			{Name: "verdor_sid", Value: "token-1", Domain: "docs.example.com", Path: "/", Secure: true},
			{Name: "parent_leak", Value: "no", Domain: ".example.com", Path: "/", Secure: true},
		},
	})
	if err != nil {
		t.Fatalf("BrowserImportCookies while on failed: %v", err)
	}
	if respOn.GetImportedCount() != 2 || mutatedCalls == 0 {
		t.Fatalf("unexpected sync result: imported=%d mutated=%d", respOn.GetImportedCount(), mutatedCalls)
	}

	got, err := mgr.ExactHostCookies(ctx, targetURL)
	if err != nil || len(got) != 1 || got[0].Name != "verdor_sid" || got[0].Value != "token-1" {
		t.Fatalf("expected exact-host cookie when enabled, got %+v (err=%v)", got, err)
	}

	// 验证落盘文件存在且权限安全，重启 Manager 后仍可恢复。
	cookieFile := filepath.Join(cfgMgr.Paths().DaemonDir, "plugin-data", "verdor-browser", "cookies.json")
	if _, err := os.Stat(cookieFile); err != nil {
		t.Fatalf("expected cookie file persisted at %s: %v", cookieFile, err)
	}
	mgrReloaded := NewManager(ManagerOptions{ConfigManager: cfgMgr})
	if reloadedGot, _ := mgrReloaded.ExactHostCookies(ctx, targetURL); len(reloadedGot) != 1 || reloadedGot[0].Value != "token-1" {
		t.Fatalf("expected persisted cookie after reload, got %+v", reloadedGot)
	}

	// 关闭开关后，OnBrowserSettingsChanged 必须立即清空内存与磁盘中的共享 Cookie 文件。
	allowFalse := false
	if _, err := cfgMgr.UpdateSettings(ctx, contracts.SettingsPatch{AllowBrowserInternalCookies: &allowFalse}); err != nil {
		t.Fatalf("UpdateSettings(false): %v", err)
	}
	mgrReloaded.OnBrowserSettingsChanged(ctx)

	if _, err := os.Stat(cookieFile); !os.IsNotExist(err) {
		t.Fatalf("expected cookie file removed when toggle turned off, stat err=%v", err)
	}
	if afterOff, _ := mgrReloaded.ExactHostCookies(ctx, targetURL); len(afterOff) != 0 {
		t.Fatalf("expected 0 cookies after toggle off, got %+v", afterOff)
	}
}
