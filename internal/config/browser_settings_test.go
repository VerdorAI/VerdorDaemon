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

func TestBrowserUseSettingsPresenceAndMulticastHooks(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	hookA := &stubBrowserSettingsHook{}
	hookB := &stubBrowserSettingsHook{}
	handler := NewConfigServiceHandler(mgr, nil).WithBrowserSettingsHook(hookA)
	handler.AddBrowserSettingsHook(hookB)

	// 默认值：browser_use_enabled=true、enable_full_cdp_access=false、默认本地回环白名单。
	initSummary, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary failed: %v", err)
	}
	if !initSummary.GetBrowserUseEnabled() {
		t.Fatalf("expected browser_use_enabled default true")
	}
	if initSummary.GetEnableFullCdpAccess() {
		t.Fatalf("expected enable_full_cdp_access default false")
	}
	if got := initSummary.GetBrowserUseAllowedDomains().GetHosts(); len(got) != 3 {
		t.Fatalf("expected 3 default allowed hosts, got %v", got)
	}

	// 显式清空允许域名列表（空 hosts 切片），同时关闭 browser_use_enabled、开启高级调试。
	useFalse := false
	cdpTrue := true
	updated, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		BrowserUseEnabled:        &useFalse,
		EnableFullCdpAccess:      &cdpTrue,
		BrowserUseAllowedDomains: &corev1.BrowserAllowedDomains{Hosts: []string{}},
	})
	if err != nil {
		t.Fatalf("UpdateSettings failed: %v", err)
	}
	if updated.GetSummary().GetBrowserUseEnabled() {
		t.Fatalf("expected browser_use_enabled=false")
	}
	if !updated.GetSummary().GetEnableFullCdpAccess() {
		t.Fatalf("expected enable_full_cdp_access=true")
	}
	if got := updated.GetSummary().GetBrowserUseAllowedDomains().GetHosts(); len(got) != 0 {
		t.Fatalf("expected explicit empty allowed hosts, got %v", got)
	}
	if hookA.changedCount != 1 || hookB.changedCount != 1 {
		t.Fatalf("expected both browser hooks notified once, got A=%d B=%d", hookA.changedCount, hookB.changedCount)
	}

	// 无关局部更新不得覆写已清空的域名列表或开关。
	thinking := "medium"
	afterOther, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{DefaultThinkingLevel: &thinking})
	if err != nil {
		t.Fatalf("UpdateSettings unrelated failed: %v", err)
	}
	if afterOther.GetSummary().GetBrowserUseEnabled() || !afterOther.GetSummary().GetEnableFullCdpAccess() {
		t.Fatalf("unrelated update clobbered browser use flags")
	}
	if got := afterOther.GetSummary().GetBrowserUseAllowedDomains().GetHosts(); len(got) != 0 {
		t.Fatalf("unrelated update clobbered explicit empty allowed domains: %v", got)
	}
}
