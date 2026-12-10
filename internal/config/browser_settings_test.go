package config

import (
	"context"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

type stubBrowserSettingsHook struct {
	changedCount int
}

func (s *stubBrowserSettingsHook) OnBrowserSettingsChanged(_ context.Context) {
	s.changedCount++
}

func TestBrowserSettingsDefaultsPatchAndIsolation(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	hook := &stubBrowserSettingsHook{}
	handler := NewConfigServiceHandler(mgr, nil).WithBrowserSettingsHook(hook)

	// 默认情况下内置浏览器 Cookie 共享必须严格关闭（false）。
	initSummary, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary failed: %v", err)
	}
	if initSummary.GetAllowBrowserInternalCookies() {
		t.Fatalf("expected allow_browser_internal_cookies default false, got true")
	}

	// 开启内部 Cookie 复用。
	allowTrue := true
	updated, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		AllowBrowserInternalCookies: &allowTrue,
	})
	if err != nil {
		t.Fatalf("UpdateSettings browser field failed: %v", err)
	}
	if !updated.GetSummary().GetAllowBrowserInternalCookies() {
		t.Fatalf("expected allow_browser_internal_cookies=true after update")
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
