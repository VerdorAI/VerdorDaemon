package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestStage32_PermissionModeSlashPresetsAndUsageBilingual(t *testing.T) {
	t.Parallel()

	// 1. contracts.EnsureYOLOPermissionModeOptionLocalized & ModeSwitchResumePrompt 双语输出。
	optsZh := contracts.EnsureYOLOPermissionModeOptionLocalized(nil, "default", i18n.LocaleZhCN)
	optsEn := contracts.EnsureYOLOPermissionModeOptionLocalized(nil, "default", i18n.LocaleEnUS)
	if len(optsZh) == 0 || optsZh[0].GetName() != "权限模式" {
		t.Fatalf("expected zh-CN permission mode option name, got %+v", optsZh)
	}
	if len(optsEn) == 0 || optsEn[0].GetName() != "Permission Mode" {
		t.Fatalf("expected en-US permission mode option name, got %+v", optsEn)
	}
	if contracts.ModeSwitchResumePrompt("zh-CN") != contracts.DefaultModeSwitchResumePrompt ||
		!strings.Contains(contracts.ModeSwitchResumePrompt("en-US"), "Continue") {
		t.Fatalf("unexpected ModeSwitchResumePrompt outputs")
	}

	// 2. config.DefaultProviderPresetsLocalized 双语输出（含原签名向后兼容）。
	presetsZh := config.DefaultProviderPresetsLocalized(i18n.LocaleZhCN)
	presetsEn := config.DefaultProviderPresetsLocalized(i18n.LocaleEnUS)
	findPreset := func(list []*corev1.ProviderPreset, id string) *corev1.ProviderPreset {
		for _, p := range list {
			if p.GetPresetId() == id {
				return p
			}
		}
		return nil
	}
	if p := findPreset(presetsZh, "custom_openai"); p == nil || p.GetDisplayName() != "自定义接口（OpenAI 兼容）" {
		t.Fatalf("expected zh-CN custom_openai preset, got %+v", p)
	}
	if p := findPreset(presetsEn, "custom_openai"); p == nil || p.GetDisplayName() != "Custom Endpoint (OpenAI Compatible)" {
		t.Fatalf("expected en-US custom_openai preset, got %+v", p)
	}

	// 3. actor_slash: ListSlashCommandsForCapabilitiesLocalized 与 /help、/clear 双语输出。
	caps := &corev1.HarnessCapabilities{SupportsConversationRollback: true}
	cmdsZh := ListSlashCommandsForCapabilitiesLocalized(caps, i18n.LocaleZhCN)
	cmdsEn := ListSlashCommandsForCapabilitiesLocalized(caps, i18n.LocaleEnUS)
	if cmdsZh[0].GetDescription() != "查看可用命令" || cmdsEn[0].GetDescription() != "Show available commands" {
		t.Fatalf("slash commands bilingual mismatch: zh=%q en=%q", cmdsZh[0].GetDescription(), cmdsEn[0].GetDescription())
	}

	store, err := storage.Open(filepath.Join(t.TempDir(), "daemon", "stage32.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-stage32-bilingual",
		Title:         "Test",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}
	if err := store.CreateSession(context.Background(), rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	actor := NewSessionActor(SessionActorConfig{
		Session: rec,
		Harness: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, caps),
		Store:   store,
	})
	defer actor.Close(context.Background())

	helpZh, err := actor.SendCommand(i18n.WithLocale(context.Background(), i18n.LocaleZhCN), &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-help-zh",
		Command:     &corev1.SendSessionCommandRequest_SlashCommand{SlashCommand: &corev1.SlashCommand{Name: "/help"}},
	}, ClientIdentity{ID: "c1"})
	if err != nil || !strings.Contains(helpZh.GetMessage(), "可用命令") {
		t.Fatalf("/help(zh-CN) mismatch: resp=%+v err=%v", helpZh, err)
	}
	helpEn, err := actor.SendCommand(i18n.WithLocale(context.Background(), i18n.LocaleEnUS), &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-help-en",
		Command:     &corev1.SendSessionCommandRequest_SlashCommand{SlashCommand: &corev1.SlashCommand{Name: "/help"}},
	}, ClientIdentity{ID: "c1"})
	if err != nil || !strings.Contains(helpEn.GetMessage(), "Available commands") {
		t.Fatalf("/help(en-US) mismatch: resp=%+v err=%v", helpEn, err)
	}

	// 4. storage.QueryUsageOverview 自由对话标签随 locale 切换（自由对话 vs Free Chat）。
	if err := store.RecordContinuationSummaryUsage(context.Background(), contracts.UsageLedgerRecord{
		SessionID:     rec.SessionID,
		TurnID:        "turn-free-1",
		ProviderID:    "bamboo",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelID:       "gpt-5",
		ProjectID:     "",
		InputTokens:    100,
		OutputTokens:   50,
		RecordedUnixMs: 1_700_000_000_000,
	}); err != nil {
		t.Fatalf("RecordContinuationSummaryUsage: %v", err)
	}
	ovZh, err := store.QueryUsageOverview(i18n.WithLocale(context.Background(), i18n.LocaleZhCN), 0, 0)
	if err != nil || len(ovZh.TopProjects) == 0 || ovZh.TopProjects[0].DisplayName != "自由对话" {
		t.Fatalf("QueryUsageOverview(zh-CN) free chat label mismatch: %+v err=%v", ovZh, err)
	}
	ovEn, err := store.QueryUsageOverview(i18n.WithLocale(context.Background(), i18n.LocaleEnUS), 0, 0)
	if err != nil || len(ovEn.TopProjects) == 0 || ovEn.TopProjects[0].DisplayName != "Free Chat" {
		t.Fatalf("QueryUsageOverview(en-US) free chat label mismatch: %+v err=%v", ovEn, err)
	}
}
