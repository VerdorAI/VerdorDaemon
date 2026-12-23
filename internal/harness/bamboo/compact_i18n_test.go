package bamboo

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func TestBambooCompact_BilingualPromptsHeadersAndCrossLanguageSecondPass(t *testing.T) {
	restore := i18n.SetOSEnvLookupForTest(func(string) (string, bool) { return "", false })
	defer restore()

	ctxEn := i18n.WithLocale(context.Background(), i18n.LocaleEnUS)
	ctxZh := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)

	mgr := setupCompactTestConfig(t, true)
	client := &compactCaptureClient{
		replies: []string{
			"1. Core goals: ship fullstack i18n.\n2. Completed: finalized contracts.",
			"1. 核心目标：完成全栈国际化。\n2. 已完成：补齐双语测试。",
		},
	}
	sess := newBambooSession(
		mgr,
		func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) { return client, nil },
		contracts.OpenSessionOptions{SessionID: "sess-compact-i18n"},
		"openai", "gpt-4.1", "medium", "ask",
	)
	defer func() { _ = sess.Close(ctxEn) }()

	// 1. 英文界面短历史错误提示为英文。
	if _, err := sess.Compact(ctxEn, ""); !errors.Is(err, contracts.ErrPreconditionFailed) || !strings.Contains(err.Error(), "too short to compact") {
		t.Fatalf("expected English short history message, got: %v", err)
	}

	// 2. 英文界面执行首次压缩：系统提示、对话转写角色前缀与落盘摘要头均为英文。
	if err := sess.sessionStore.Save(ctxEn, sess.storeKey, []bamboo.BambooMessage{
		bamboo.NewUserMessage("Turn 1 question about i18n"),
		bamboo.NewAssistantMessage("Turn 1 answer about contracts"),
		bamboo.NewUserMessage("Turn 2 question about prompts"),
		bamboo.NewAssistantMessage("Turn 2 answer about prompts"),
		bamboo.NewUserMessage("Turn 3 recent question"),
		bamboo.NewAssistantMessage("Turn 3 recent answer"),
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := sess.Compact(ctxEn, "Preserve API contracts"); err != nil {
		t.Fatalf("English Compact failed: %v", err)
	}
	if len(client.systems) != 1 || !strings.Contains(client.systems[0], "context compaction assistant") || !strings.Contains(client.systems[0], "Preserve API contracts") {
		t.Fatalf("expected English compaction system prompt, got: %v", client.systems)
	}
	if !strings.Contains(client.userPrompts[0], "User: Turn 1 question") || !strings.Contains(client.userPrompts[0], "Assistant: Turn 1 answer") {
		t.Fatalf("expected English transcript prefixes, got: %s", client.userPrompts[0])
	}
	msgsAfterEn, err := sess.sessionStore.Load(ctxEn, sess.storeKey)
	if err != nil || len(msgsAfterEn) != 5 {
		t.Fatalf("expected 1 summary + 4 kept messages, got len=%d err=%v", len(msgsAfterEn), err)
	}
	summaryMsgText, _ := extractTextBlock(msgsAfterEn[0].Content[0])
	if !strings.HasPrefix(summaryMsgText, compactionSummaryHeaderEn) {
		t.Fatalf("expected English compaction header, got: %q", summaryMsgText)
	}
	if !isCompactionSummaryMessage(msgsAfterEn[0]) {
		t.Fatal("isCompactionSummaryMessage must recognize English header")
	}

	// 3. 切换至中文界面并追加新轮次后再次压缩：旧英文摘要被识别为前序摘要（而非普通用户轮），并生成中文摘要头。
	msgsAfterEn = append(msgsAfterEn,
		bamboo.NewUserMessage("第 4 轮新问题"),
		bamboo.NewAssistantMessage("第 4 轮新回答"),
	)
	if err := sess.sessionStore.Save(ctxZh, sess.storeKey, msgsAfterEn); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Compact(ctxZh, "保留接口约束"); err != nil {
		t.Fatalf("Chinese second Compact failed: %v", err)
	}
	if len(client.systems) != 2 || !strings.Contains(client.systems[1], "中文结构化上下文摘要") {
		t.Fatalf("expected Chinese compaction system prompt on second pass, got: %v", client.systems[1])
	}
	if !strings.Contains(client.userPrompts[1], "[此前压缩摘要]") {
		t.Fatalf("expected previous English summary recognized as preamble in Chinese pass, got: %s", client.userPrompts[1])
	}
	msgsAfterZh, err := sess.sessionStore.Load(ctxZh, sess.storeKey)
	if err != nil || len(msgsAfterZh) != 5 {
		t.Fatalf("expected 1 summary + 4 kept messages after zh pass, got len=%d err=%v", len(msgsAfterZh), err)
	}
	zhSummaryText, _ := extractTextBlock(msgsAfterZh[0].Content[0])
	if !strings.HasPrefix(zhSummaryText, compactionSummaryHeader) {
		t.Fatalf("expected Chinese compaction header, got: %q", zhSummaryText)
	}
}

func TestBambooCompact_OutputLocaleOverrideUnderEnglishUI(t *testing.T) {
	restore := i18n.SetOSEnvLookupForTest(func(string) (string, bool) { return "", false })
	defer restore()

	ctxEn := i18n.WithLocale(context.Background(), i18n.LocaleEnUS)
	mgr := setupCompactTestConfig(t, true)
	if _, err := mgr.UpdateSettings(ctxEn, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:      true,
			ProviderID:   "openai",
			ModelID:      "gpt-4.1-mini",
			OutputLocale: contracts.SettingsLocaleZhCN,
			Features: map[string]bool{
				string(platformai.FeatureContextSummary): true,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	client := &compactCaptureClient{}
	sess := newBambooSession(
		mgr,
		func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) { return client, nil },
		contracts.OpenSessionOptions{SessionID: "sess-compact-override"},
		"openai", "gpt-4.1", "medium", "ask",
	)
	defer func() { _ = sess.Close(ctxEn) }()

	if err := sess.sessionStore.Save(ctxEn, sess.storeKey, []bamboo.BambooMessage{
		bamboo.NewUserMessage("Turn 1"),
		bamboo.NewAssistantMessage("Answer 1"),
		bamboo.NewUserMessage("Turn 2"),
		bamboo.NewAssistantMessage("Answer 2"),
		bamboo.NewUserMessage("Turn 3"),
		bamboo.NewAssistantMessage("Answer 3"),
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := sess.Compact(ctxEn, ""); err != nil {
		t.Fatalf("Compact with zh-CN output_locale override failed: %v", err)
	}
	if len(client.systems) != 1 || !strings.Contains(client.systems[0], "中文结构化上下文摘要") {
		t.Fatalf("expected Chinese compaction prompt under output_locale=zh-CN override, got: %v", client.systems)
	}
}
