package config

import (
	"context"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

type stubComputerSettingsHook struct {
	changedCount int
}

func (s *stubComputerSettingsHook) OnComputerSettingsChanged(_ context.Context) {
	s.changedCount++
}

func TestComputerUseSettingsDefaultsPatchAndMulticastHooks(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	hookA := &stubComputerSettingsHook{}
	hookB := &stubComputerSettingsHook{}
	handler := NewConfigServiceHandler(mgr, nil).WithComputerSettingsHook(hookA)
	handler.SetComputerSettingsHook(hookB)

	// 默认值：computer_use_enabled=false 与 computer_use_images_enabled=false。
	initSummary, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary failed: %v", err)
	}
	if initSummary.GetComputerUseEnabled() || initSummary.GetComputerUseImagesEnabled() {
		t.Fatalf("expected computer_use flags default false, got enabled=%v images=%v",
			initSummary.GetComputerUseEnabled(), initSummary.GetComputerUseImagesEnabled())
	}

	// 开启总开关，images_enabled 保持 false。
	enableTrue := true
	updated, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		ComputerUseEnabled: &enableTrue,
	})
	if err != nil {
		t.Fatalf("UpdateSettings computer_use_enabled failed: %v", err)
	}
	if !updated.GetSummary().GetComputerUseEnabled() || updated.GetSummary().GetComputerUseImagesEnabled() {
		t.Fatalf("expected enabled=true images=false, got enabled=%v images=%v",
			updated.GetSummary().GetComputerUseEnabled(), updated.GetSummary().GetComputerUseImagesEnabled())
	}
	if hookA.changedCount != 1 || hookB.changedCount != 1 {
		t.Fatalf("expected multicast hooks called once each, got %d / %d", hookA.changedCount, hookB.changedCount)
	}

	// 开启 images_enabled，不得覆写已开启的 computer_use_enabled。
	imgTrue := true
	withImages, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		ComputerUseImagesEnabled: &imgTrue,
	})
	if err != nil {
		t.Fatalf("UpdateSettings computer_use_images_enabled failed: %v", err)
	}
	if !withImages.GetSummary().GetComputerUseEnabled() || !withImages.GetSummary().GetComputerUseImagesEnabled() {
		t.Fatalf("expected both flags true after partial update, got enabled=%v images=%v",
			withImages.GetSummary().GetComputerUseEnabled(), withImages.GetSummary().GetComputerUseImagesEnabled())
	}
	if hookA.changedCount != 2 || hookB.changedCount != 2 {
		t.Fatalf("expected multicast hooks called twice, got %d / %d", hookA.changedCount, hookB.changedCount)
	}

	// 写入与归一化计算机已授权软件白名单（去重、小写归一化、支持清空）。
	withAllowed, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		ComputerUseAllowedApps: &corev1.ComputerAllowedApps{
			AppIds: []string{" Com.Apple.Notes ", "com.apple.notes", "net.netease.music", ""},
		},
	})
	if err != nil {
		t.Fatalf("UpdateSettings computer_use_allowed_apps failed: %v", err)
	}
	gotAllowed := withAllowed.GetSummary().GetComputerUseAllowedApps().GetAppIds()
	if len(gotAllowed) != 2 || gotAllowed[0] != "com.apple.notes" || gotAllowed[1] != "net.netease.music" {
		t.Fatalf("unexpected normalized allowed_apps: %v", gotAllowed)
	}
	if hookA.changedCount != 3 || hookB.changedCount != 3 {
		t.Fatalf("expected multicast hooks called 3 times after allowed_apps update, got %d / %d", hookA.changedCount, hookB.changedCount)
	}

	// 清空已授权软件列表。
	clearedAllowed, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		ComputerUseAllowedApps: &corev1.ComputerAllowedApps{AppIds: []string{}},
	})
	if err != nil {
		t.Fatalf("UpdateSettings clear allowed_apps failed: %v", err)
	}
	if len(clearedAllowed.GetSummary().GetComputerUseAllowedApps().GetAppIds()) != 0 {
		t.Fatalf("expected empty allowed_apps after clear, got %v", clearedAllowed.GetSummary().GetComputerUseAllowedApps().GetAppIds())
	}

	// 无关设置更新不得覆写 computer_use 字段，也不得触发 hook。
	thinking := "low"
	afterUnrelated, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DefaultThinkingLevel: &thinking,
	})
	if err != nil {
		t.Fatalf("UpdateSettings unrelated failed: %v", err)
	}
	if !afterUnrelated.GetSummary().GetComputerUseEnabled() || !afterUnrelated.GetSummary().GetComputerUseImagesEnabled() {
		t.Fatal("unrelated update clobbered computer_use settings")
	}
	if hookA.changedCount != 4 || hookB.changedCount != 4 {
		t.Fatal("unrelated update unexpectedly triggered ComputerSettingsHook")
	}

	// 关闭总开关时，ResolveComputerUseImagesEnabled 同步收紧返回 false。
	enableFalse := false
	disabled, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		ComputerUseEnabled: &enableFalse,
	})
	if err != nil {
		t.Fatalf("UpdateSettings disable failed: %v", err)
	}
	if disabled.GetSummary().GetComputerUseEnabled() || disabled.GetSummary().GetComputerUseImagesEnabled() {
		t.Fatal("expected effective computer_use_images_enabled=false when computer_use_enabled=false")
	}

	// 拒绝 camelCase 键名落盘。
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"computer_use":{"imagesEnabled":true}}`), 0o600); err != nil {
		t.Fatalf("write invalid camelCase settings: %v", err)
	}
	if _, err := mgr.Settings(ctx); err == nil {
		t.Fatal("expected camelCase key under computer_use to be rejected")
	}
}
