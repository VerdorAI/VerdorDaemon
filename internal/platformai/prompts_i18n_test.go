package platformai

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/grpc/metadata"
)

func TestResolveOutputLocale_PrecedenceMatrix(t *testing.T) {
	restore := i18n.SetOSEnvLookupForTest(func(string) (string, bool) { return "", false })
	defer restore()

	ctxZh := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)
	ctxEn := i18n.WithLocale(context.Background(), i18n.LocaleEnUS)
	ctxHeaderZh := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "zh-CN"))

	cases := []struct {
		name string
		ctx  context.Context
		cfg  *contracts.SettingsConfig
		want string
	}{
		{
			name: "zh UI + follow_ui -> zh-CN",
			ctx:  ctxZh,
			cfg:  &contracts.SettingsConfig{BambooCapabilities: &contracts.BambooCapabilitiesConfig{OutputLocale: contracts.OutputLocaleFollowUI}},
			want: i18n.LocaleZhCN,
		},
		{
			name: "en UI + follow_ui -> en-US",
			ctx:  ctxEn,
			cfg:  &contracts.SettingsConfig{BambooCapabilities: &contracts.BambooCapabilitiesConfig{OutputLocale: contracts.OutputLocaleFollowUI}},
			want: i18n.LocaleEnUS,
		},
		{
			name: "en UI + output_locale zh-CN override -> zh-CN",
			ctx:  ctxEn,
			cfg:  &contracts.SettingsConfig{BambooCapabilities: &contracts.BambooCapabilitiesConfig{OutputLocale: contracts.SettingsLocaleZhCN}},
			want: i18n.LocaleZhCN,
		},
		{
			name: "zh UI + output_locale en-US override -> en-US",
			ctx:  ctxZh,
			cfg:  &contracts.SettingsConfig{BambooCapabilities: &contracts.BambooCapabilitiesConfig{OutputLocale: contracts.SettingsLocaleEnUS}},
			want: i18n.LocaleEnUS,
		},
		{
			name: "incoming metadata header + empty output_locale -> zh-CN",
			ctx:  ctxHeaderZh,
			cfg:  &contracts.SettingsConfig{Locale: "en-US", BambooCapabilities: &contracts.BambooCapabilitiesConfig{}},
			want: i18n.LocaleZhCN,
		},
		{
			name: "no header + settings.Locale zh-CN + follow_ui -> zh-CN",
			ctx:  context.Background(),
			cfg:  &contracts.SettingsConfig{Locale: "zh-CN", BambooCapabilities: &contracts.BambooCapabilitiesConfig{OutputLocale: contracts.OutputLocaleFollowUI}},
			want: i18n.LocaleZhCN,
		},
		{
			name: "no header + system settings + empty OS env -> en-US",
			ctx:  context.Background(),
			cfg:  &contracts.SettingsConfig{Locale: "system", BambooCapabilities: &contracts.BambooCapabilitiesConfig{}},
			want: i18n.LocaleEnUS,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ResolveOutputLocale(tc.ctx, tc.cfg); got != tc.want {
				t.Fatalf("ResolveOutputLocale() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPlatformAI_BilingualPromptsAndEnglishRuneLimits(t *testing.T) {
	restore := i18n.SetOSEnvLookupForTest(func(string) (string, bool) { return "", false })
	defer restore()

	allFeatures := map[string]bool{
		string(FeatureAutoTitle):             true,
		string(FeatureProjectRename):         true,
		string(FeatureProjectDescription):    true,
		string(FeatureSessionRecap):          true,
		string(FeatureNextActionSuggestions): true,
		string(FeatureAutoTag):               true,
		string(FeatureCommitAssist):          true,
		string(FeatureContextSummary):        true,
	}

	// 65-char English project name (>48 Chinese limit, <=80 English limit)
	enName65 := "Verdor Distributed Local AI Orchestration Daemon Runtime Services"
	if n := utf8.RuneCountInString(enName65); n != 65 {
		t.Fatalf("fixture enName65 length=%d, want 65", n)
	}
	// 240-char English project description (>160 Chinese limit, <=320 English limit)
	enDesc240 := "VerdorDaemon is a pure Go local orchestration service providing gRPC session actors, SQLite WAL persistence, Bamboo and external harness scheduling, MCP gateway aggregation, and multi-runtime plugin hosting for developer workspaces globally"
	if n := utf8.RuneCountInString(enDesc240); n != 240 {
		t.Fatalf("fixture enDesc240 length=%d, want 240", n)
	}
	// 150-char English recap item (>100 Chinese limit, <=220 English limit)
	enRecap150 := "Implemented bilingual PlatformAI prompt resolution, solidified async task locales in grant fingerprints, and relaxed English rune validation thresholds"
	if n := utf8.RuneCountInString(enRecap150); n != 151 && n != 150 {
		// 精确调整为 150 字符
		enRecap150 = enRecap150[:150]
	}
	// 75-char English next action (>48 Chinese limit, <=96 English limit)
	enNext75 := "Run the full bilingual unit test suite with race detection across packages."
	if n := utf8.RuneCountInString(enNext75); n != 75 {
		t.Fatalf("fixture enNext75 length=%d, want 75", n)
	}

	t.Run("zh_ui_follow_ui_prompts_and_zh_limits", func(t *testing.T) {
		ctx := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)
		m := assistanceConfig(t)
		_, err := m.UpdateSettings(ctx, contracts.SettingsPatch{
			BambooCapabilities: &contracts.BambooCapabilitiesConfig{
				Enabled:      true,
				ProviderID:   "google",
				ModelID:      "vendor/C",
				OutputLocale: contracts.OutputLocaleFollowUI,
				Features:     allFeatures,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		var gotSystems []string
		var replyText string
		r := NewRunner(m).WithClientBuilder(func(ResolvedModelTarget) (bamboo.BambooClient, error) {
			return &mockBambooClient{
				completeFn: func(_ context.Context, _ []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
					gotSystems = append(gotSystems, system)
					return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock(replyText)}}, nil
				},
			}, nil
		})

		renameGrant, err := r.PrepareProjectRename(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// 中文上限 48：65 字符在 zh-CN 下必须被拒绝，合法中文名正常通过。
		replyText = enName65
		if _, err := renameGrant.SuggestProjectName(ctx, "repo", nil, ""); !errors.Is(err, errGeneration) {
			t.Fatalf("expected 65-rune name rejected under zh-CN, got err=%v", err)
		}
		replyText = "幽篁守护进程"
		gotName, err := renameGrant.SuggestProjectName(ctx, "repo", nil, "")
		if err != nil || gotName != "幽篁守护进程" {
			t.Fatalf("zh SuggestProjectName got %q err=%v", gotName, err)
		}
		if !strings.Contains(gotSystems[0], "简体中文") {
			t.Fatalf("expected Chinese system prompt, got: %s", gotSystems[0])
		}

		descGrant, err := r.PrepareProjectDescription(ctx)
		if err != nil {
			t.Fatal(err)
		}
		replyText = enDesc240
		if _, err := descGrant.GenerateProjectDescription(ctx, "repo", nil, "README content"); !errors.Is(err, errGeneration) {
			t.Fatalf("expected 240-rune description rejected under zh-CN, got err=%v", err)
		}

		recapGrant, err := r.PrepareSessionRecap(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(map[string]any{"done": []string{enRecap150}, "next": []string{}})
		replyText = string(b)
		if _, err := recapGrant.GenerateSessionRecap(ctx, nil, []VisibleTurn{{User: "u", Assistant: "a"}}); !errors.Is(err, errGeneration) {
			t.Fatalf("expected 150-rune recap rejected under zh-CN, got err=%v", err)
		}
	})

	t.Run("en_ui_follow_ui_prompts_and_relaxed_en_limits", func(t *testing.T) {
		ctx := i18n.WithLocale(context.Background(), i18n.LocaleEnUS)
		m := assistanceConfig(t)
		_, err := m.UpdateSettings(ctx, contracts.SettingsPatch{
			BambooCapabilities: &contracts.BambooCapabilitiesConfig{
				Enabled:      true,
				ProviderID:   "google",
				ModelID:      "vendor/C",
				OutputLocale: contracts.OutputLocaleFollowUI,
				Features:     allFeatures,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		var lastSystem string
		var replyText string
		r := NewRunner(m).WithClientBuilder(func(ResolvedModelTarget) (bamboo.BambooClient, error) {
			return &mockBambooClient{
				completeFn: func(_ context.Context, _ []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
					lastSystem = system
					return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock(replyText)}}, nil
				},
			}, nil
		})

		// 1. 65-char English project name passes
		renameGrant, err := r.PrepareProjectRename(ctx)
		if err != nil {
			t.Fatal(err)
		}
		replyText = enName65
		gotName, err := renameGrant.SuggestProjectName(ctx, "repo", nil, "")
		if err != nil || gotName != enName65 {
			t.Fatalf("en SuggestProjectName 65-char failed: got=%q err=%v", gotName, err)
		}
		if !strings.Contains(lastSystem, "in English") {
			t.Fatalf("expected English project rename prompt, got: %s", lastSystem)
		}
		// 81-char English name still rejected
		replyText = strings.Repeat("a", 81)
		if _, err := renameGrant.SuggestProjectName(ctx, "repo", nil, ""); !errors.Is(err, errGeneration) {
			t.Fatalf("expected 81-char name rejected under en-US, got err=%v", err)
		}

		// 2. 240-char English description passes
		descGrant, err := r.PrepareProjectDescription(ctx)
		if err != nil {
			t.Fatal(err)
		}
		replyText = enDesc240
		gotDesc, err := descGrant.GenerateProjectDescription(ctx, "repo", nil, "README content")
		if err != nil || gotDesc != enDesc240 {
			t.Fatalf("en GenerateProjectDescription 240-char failed: got=%q err=%v", gotDesc, err)
		}
		if !strings.Contains(lastSystem, "in English") {
			t.Fatalf("expected English project description prompt, got: %s", lastSystem)
		}

		// 3. 150-char English recap passes
		recapGrant, err := r.PrepareSessionRecap(ctx)
		if err != nil {
			t.Fatal(err)
		}
		recapJSON, _ := json.Marshal(map[string]any{"done": []string{enRecap150}, "next": []string{enRecap150}})
		replyText = string(recapJSON)
		gotRecap, err := recapGrant.GenerateSessionRecap(ctx, nil, []VisibleTurn{{User: "u", Assistant: "a"}})
		if err != nil || len(gotRecap.Done) != 1 || gotRecap.Done[0] != enRecap150 {
			t.Fatalf("en GenerateSessionRecap 150-char failed: got=%+v err=%v", gotRecap, err)
		}
		if !strings.Contains(lastSystem, "in English") {
			t.Fatalf("expected English recap prompt, got: %s", lastSystem)
		}

		// 4. PostTurnBundle: 150-char English done + 75-char English next_actions pass
		bundleGrant, err := r.PreparePostTurnBundle(ctx, true)
		if err != nil {
			t.Fatal(err)
		}
		bundleJSON, _ := json.Marshal(map[string]any{
			"done":         []string{enRecap150},
			"next_actions": []string{enNext75},
			"tags":         map[string]any{"add": []string{"performance-tuning"}, "remove": []string{}},
		})
		replyText = string(bundleJSON)
		bundleRes, err := bundleGrant.Generate(ctx, PostTurnMask{Recap: true, NextActions: true, AutoTag: true}, PostTurnBundleInput{
			Title: "Fullstack i18n rollout",
			Turns: []VisibleTurn{{User: "Add English support", Assistant: "Done"}},
			ExistingTags: []ExistingTagHint{
				{TagID: "tag-perf", Name: "performance-tuning", Icon: "sparkles", ColorToken: "bamboo"},
			},
		}, "auto")
		if err != nil {
			t.Fatalf("en PostTurnBundle failed: %v", err)
		}
		if len(bundleRes.Done) != 1 || bundleRes.Done[0] != enRecap150 {
			t.Fatalf("unexpected en bundle done: %+v", bundleRes.Done)
		}
		if len(bundleRes.NextActions) != 1 || bundleRes.NextActions[0] != enNext75 {
			t.Fatalf("unexpected en bundle next_actions: %+v", bundleRes.NextActions)
		}
		if len(bundleRes.TagSuggestions) != 1 || bundleRes.TagSuggestions[0].ExistingTagID != "tag-perf" {
			t.Fatalf("expected 18-char English tag name accepted, got %+v", bundleRes.TagSuggestions)
		}
		if !strings.Contains(lastSystem, "in English") {
			t.Fatalf("expected English bundle prompt, got: %s", lastSystem)
		}

		// 5. Session title relaxed limit (56 chars > 36 Chinese cap, <= 72 English cap)
		enTitle56 := "Implement Fullstack Bilingual Support for Verdor Services"
		replyText = enTitle56
		gotTitle, err := r.SuggestSessionTitle(ctx, "Please implement bilingual support")
		if err != nil || gotTitle != enTitle56 {
			t.Fatalf("en SuggestSessionTitle 56-char failed: got=%q err=%v", gotTitle, err)
		}
		if !strings.Contains(lastSystem, "in English") {
			t.Fatalf("expected English title prompt, got: %s", lastSystem)
		}

		// 6. TestCapabilityModel & InspectContextSummary use English UI messages
		replyText = "OK"
		testResp := r.TestCapabilityModel(ctx, "", "")
		if !testResp.GetOk() || testResp.GetMessage() != "Connection OK" {
			t.Fatalf("expected English TestCapabilityModel response, got %+v", testResp)
		}
		rec, err := r.InspectContextSummary(ctx)
		if err != nil || rec.AccountAlias != "API key" {
			t.Fatalf("expected English account alias 'API key', got %+v err=%v", rec, err)
		}
	})

	t.Run("en_ui_with_zh_output_locale_override", func(t *testing.T) {
		ctxEn := i18n.WithLocale(context.Background(), i18n.LocaleEnUS)
		m := assistanceConfig(t)
		_, err := m.UpdateSettings(ctxEn, contracts.SettingsPatch{
			BambooCapabilities: &contracts.BambooCapabilitiesConfig{
				Enabled:      true,
				ProviderID:   "google",
				ModelID:      "vendor/C",
				OutputLocale: contracts.SettingsLocaleZhCN,
				Features:     allFeatures,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		var gotSystem string
		r := NewRunner(m).WithClientBuilder(func(ResolvedModelTarget) (bamboo.BambooClient, error) {
			return &mockBambooClient{
				completeFn: func(_ context.Context, _ []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
					gotSystem = system
					return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock("幽篁编排引擎")}}, nil
				},
			}, nil
		})

		grant, err := r.PrepareProjectRename(ctxEn)
		if err != nil {
			t.Fatal(err)
		}
		if grant.OutputLocale() != i18n.LocaleZhCN {
			t.Fatalf("expected solidified outputLocale=zh-CN, got %q", grant.OutputLocale())
		}
		name, err := grant.SuggestProjectName(ctxEn, "verdor", nil, "")
		if err != nil || name != "幽篁编排引擎" {
			t.Fatalf("SuggestProjectName with zh-CN override failed: got=%q err=%v", name, err)
		}
		if !strings.Contains(gotSystem, "简体中文") {
			t.Fatalf("expected Chinese system prompt under en-US UI + zh-CN output_locale override, got: %s", gotSystem)
		}

		// UI 测试状态文案仍遵循 en-US 界面语言。
		testResp := r.TestCapabilityModel(ctxEn, "", "")
		if !testResp.GetOk() || testResp.GetMessage() != "Connection OK" {
			t.Fatalf("expected UI message in en-US despite zh-CN output_locale, got %+v", testResp)
		}

		// 切换 output_locale 为 en-US 后，旧 grant 指纹立即失效（targetFingerprint 含 outputLocale）。
		_, err = m.UpdateSettings(ctxEn, contracts.SettingsPatch{
			BambooCapabilities: &contracts.BambooCapabilitiesConfig{
				Enabled:      true,
				ProviderID:   "google",
				ModelID:      "vendor/C",
				OutputLocale: contracts.SettingsLocaleEnUS,
				Features:     allFeatures,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if grant.Valid(ctxEn) {
			t.Fatal("expected grant invalidated after output_locale changed")
		}
	})
}
