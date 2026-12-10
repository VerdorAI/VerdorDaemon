package config

import (
	"context"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type stubBrowserRuntimeHook struct {
	summary      *corev1.BrowserRuntimeSummary
	changedCount int
}

func (s *stubBrowserRuntimeHook) ProbeRuntimeSummary(_ context.Context) *corev1.BrowserRuntimeSummary {
	return s.summary
}

func (s *stubBrowserRuntimeHook) OnBrowserSettingsChanged(_ context.Context) {
	s.changedCount++
}

func TestBrowserSettingsDefaultsPatchAndIsolation(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	hook := &stubBrowserRuntimeHook{
		summary: &corev1.BrowserRuntimeSummary{
			Available:      true,
			Source:         "system",
			BrowserName:    "Google Chrome",
			ExecutablePath: "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
		},
	}
	handler := NewConfigServiceHandler(mgr, nil).WithBrowserRuntimeHook(hook)

	// 默认情况下内置浏览器 Cookie 复用必须严格关闭（false），持久化模式为 isolated。
	initSummary, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary failed: %v", err)
	}
	if initSummary.GetAllowBrowserInternalCookies() {
		t.Fatalf("expected allow_browser_internal_cookies default false, got true")
	}
	if initSummary.GetBrowserPersistenceMode() != contracts.BrowserPersistenceModeIsolated {
		t.Fatalf("expected default browser_persistence_mode=isolated, got %q", initSummary.GetBrowserPersistenceMode())
	}
	if initSummary.GetBrowserRuntime().GetBrowserName() != "Google Chrome" {
		t.Fatalf("expected browser runtime summary attached, got %+v", initSummary.GetBrowserRuntime())
	}

	// 开启内部 Cookie 复用并设置自定义浏览器路径。
	allowTrue := true
	customPath := "/opt/chromium/chrome"
	updated, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		AllowBrowserInternalCookies: &allowTrue,
		BrowserExecutablePath:       &customPath,
	})
	if err != nil {
		t.Fatalf("UpdateSettings browser fields failed: %v", err)
	}
	if !updated.GetSummary().GetAllowBrowserInternalCookies() {
		t.Fatalf("expected allow_browser_internal_cookies=true after update")
	}
	if updated.GetSummary().GetBrowserExecutablePath() != customPath {
		t.Fatalf("expected browser_executable_path=%q, got %q", customPath, updated.GetSummary().GetBrowserExecutablePath())
	}
	if hook.changedCount != 1 {
		t.Fatalf("expected OnBrowserSettingsChanged called once, got %d", hook.changedCount)
	}

	// 局部更新其余无关设置项时，不得将 allow_browser_internal_cookies 零值覆写。
	thinking := "high"
	afterOther, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DefaultThinkingLevel: &thinking,
	})
	if err != nil {
		t.Fatalf("UpdateSettings unrelated field failed: %v", err)
	}
	if !afterOther.GetSummary().GetAllowBrowserInternalCookies() {
		t.Fatalf("unrelated settings update clobbered allow_browser_internal_cookies")
	}
	if afterOther.GetSummary().GetBrowserExecutablePath() != customPath {
		t.Fatalf("unrelated settings update clobbered browser_executable_path")
	}
	if hook.changedCount != 1 {
		t.Fatalf("unrelated settings update should not trigger OnBrowserSettingsChanged, got %d", hook.changedCount)
	}

	// 拒绝 camelCase 键名落盘。
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"browser":{"allowInternalCookies":true}}`), 0o600); err != nil {
		t.Fatalf("write invalid camelCase settings: %v", err)
	}
	if _, err := mgr.Settings(ctx); err == nil {
		t.Fatalf("expected camelCase key under browser to be rejected")
	}
}
