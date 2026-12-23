package config

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLocaleSettingsAndOutputLocalePartialUpdate(t *testing.T) {
	t.Parallel()

	m := newTestManager(t)
	h := NewConfigServiceHandler(m, nil)
	ctx := context.Background()

	// 1. 默认配置摘要返回 system。
	sum, err := h.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary: %v", err)
	}
	if sum.GetLocale() != contracts.SettingsLocaleSystem {
		t.Fatalf("default summary locale=%q, want %q", sum.GetLocale(), contracts.SettingsLocaleSystem)
	}

	// 2. 更新顶层 locale 与 bamboo_capabilities.output_locale，均递增 assistanceRevision。
	rev0 := m.AssistanceRevision()
	zhLocale := "zh-CN"
	updResp, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		Locale: &zhLocale,
		BambooCapabilities: &corev1.BambooCapabilitiesConfig{
			Enabled:      true,
			OutputLocale: "zh-CN",
			Features:     map[string]bool{"auto_title": true},
		},
	})
	if err != nil {
		t.Fatalf("UpdateSettings(zh-CN): %v", err)
	}
	if updResp.GetSummary().GetLocale() != "zh-CN" {
		t.Fatalf("summary.Locale=%q, want zh-CN", updResp.GetSummary().GetLocale())
	}
	if updResp.GetSummary().GetBambooCapabilities().GetOutputLocale() != "zh-CN" {
		t.Fatalf("summary.BambooCapabilities.OutputLocale=%q, want zh-CN", updResp.GetSummary().GetBambooCapabilities().GetOutputLocale())
	}
	if m.CurrentLocale() != "zh-CN" {
		t.Fatalf("CurrentLocale()=%q, want zh-CN", m.CurrentLocale())
	}
	rev1 := m.AssistanceRevision()
	if rev1 <= rev0 {
		t.Fatalf("expected assistanceRevision increment after locale + output_locale update: %d -> %d", rev0, rev1)
	}

	// 3. 局部更新 BambooCapabilities 时 OutputLocale 为空串：严格保留既有 "zh-CN"，绝不发生零值覆写。
	updResp2, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		BambooCapabilities: &corev1.BambooCapabilitiesConfig{
			Enabled:      true,
			OutputLocale: "",
			Features:     map[string]bool{"session_recap": true},
		},
	})
	if err != nil {
		t.Fatalf("UpdateSettings(partial empty output_locale): %v", err)
	}
	if got := updResp2.GetSummary().GetBambooCapabilities().GetOutputLocale(); got != "zh-CN" {
		t.Fatalf("partial update overwrote OutputLocale: got %q, want zh-CN", got)
	}
	persisted, err := m.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings: %v", err)
	}
	if persisted.BambooCapabilities == nil || persisted.BambooCapabilities.OutputLocale != "zh-CN" {
		t.Fatalf("persisted OutputLocale=%+v, want zh-CN", persisted.BambooCapabilities)
	}

	// 4. 仅变更顶层 locale 时也必须递增 assistanceRevision（供 follow_ui 场景失效旧任务）。
	rev2 := m.AssistanceRevision()
	enLocale := "en-US"
	if _, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{Locale: &enLocale}); err != nil {
		t.Fatalf("UpdateSettings(en-US): %v", err)
	}
	if m.AssistanceRevision() <= rev2 {
		t.Fatalf("expected assistanceRevision increment on top-level locale change")
	}

	// 5. 未知 locale 与未知 output_locale 回落至 system / follow_ui。
	unknownLocale := "fr-FR"
	updResp3, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		Locale: &unknownLocale,
		BambooCapabilities: &corev1.BambooCapabilitiesConfig{
			Enabled:      true,
			OutputLocale: "de-DE",
		},
	})
	if err != nil {
		t.Fatalf("UpdateSettings(unknown locales): %v", err)
	}
	if got := updResp3.GetSummary().GetLocale(); got != contracts.SettingsLocaleSystem {
		t.Fatalf("unknown locale=%q, want system", got)
	}
	if got := updResp3.GetSummary().GetBambooCapabilities().GetOutputLocale(); got != contracts.OutputLocaleFollowUI {
		t.Fatalf("unknown output_locale=%q, want follow_ui", got)
	}
}

func TestMapConfigError_CodedError(t *testing.T) {
	t.Parallel()

	ce := contracts.NewCodedError(
		contracts.ErrConfigInvalid,
		contracts.ReasonConfigRollbackLimitOutOfRange,
		"rollback limit exceeded",
		map[string]string{"limit": "50"},
	)
	mapped := mapConfigError(ce)
	st, ok := status.FromError(mapped)
	if !ok {
		t.Fatalf("expected gRPC status, got %v", mapped)
	}
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("code=%v, want InvalidArgument", st.Code())
	}
	var found *errdetails.ErrorInfo
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			found = info
		}
	}
	if found == nil || found.GetReason() != string(contracts.ReasonConfigRollbackLimitOutOfRange) {
		t.Fatalf("expected ErrorInfo reason %q, got %+v", contracts.ReasonConfigRollbackLimitOutOfRange, found)
	}
	if found.GetMetadata()["limit"] != "50" {
		t.Fatalf("unexpected metadata: %+v", found.GetMetadata())
	}
}
