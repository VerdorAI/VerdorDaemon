package daemon

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/grpc/metadata"
)

func TestContinuationPipeline_BilingualPurifyBudgetPromptAndExtract(t *testing.T) {
	extracted := &extractedContinuationHistory{
		SessionID:       "sess-i18n",
		SourceSegmentID: 1,
		CutoffSeq:       4,
		CutoffTurnID:    "t2",
		HistoryVersion:  "v1",
		Turns: []extractedContinuationTurn{
			{
				TurnNumber: 1,
				TurnID:     "t1",
				Messages: []*contracts.StoredMessage{
					{
						MessageID: "m1",
						Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
						Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "Run tests"}}}},
					},
					{
						MessageID: "m2",
						Role:      corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
						Blocks: []*corev1.ContentBlock{
							{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "All tests passed."}}},
							{Block: &corev1.ContentBlock_ToolResult{ToolResult: &corev1.ToolResultContentBlock{ToolName: "bash", Output: "PASS"}}},
						},
					},
				},
			},
			{
				TurnNumber:  2,
				TurnID:      "t2",
				Interrupted: true,
				Messages: []*contracts.StoredMessage{
					{
						MessageID: "m3",
						Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
						Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "Continue refactoring"}}}},
					},
				},
			},
		},
	}

	smallTarget := &contracts.ResolvedContinuationTarget{
		ProviderID:          "pi",
		RecipientProvider:   "Pi",
		ContextWindowTokens: 7000,
	}

	// 1. en-US purification, budget overflow message, and first-turn prompt.
	purifiedEn := purifyContinuationHistoryWithLocale(i18n.LocaleEnUS, extracted, smallTarget, nil)
	if !strings.Contains(purifiedEn.FullTranscriptBody, "### Turn 1") ||
		!strings.Contains(purifiedEn.FullTranscriptBody, "[User]") ||
		!strings.Contains(purifiedEn.FullTranscriptBody, "Tool bash (succeeded): PASS") ||
		!strings.Contains(purifiedEn.FullTranscriptBody, continuationInterruptedMarkerEn) {
		t.Fatalf("unexpected English purified transcript:\n%s", purifiedEn.FullTranscriptBody)
	}

	_, fitsEn, reasonEn := evaluateContinuationBudgetWithLocale(i18n.LocaleEnUS, purifiedEn, &contracts.ResolvedContinuationTarget{
		ProviderID:           "pi",
		RecipientProvider:    "Pi",
		ContextWindowTokens:  7000,
		SystemOverheadTokens: 3000,
		ReservedOutputTokens: 3600,
	}, 400, 0)
	if fitsEn || !strings.Contains(reasonEn, "exceeds Pi's context limit") {
		t.Fatalf("expected English budget overflow reason, got fits=%v reason=%q", fitsEn, reasonEn)
	}

	fullPromptEn, err := buildContinuationFirstTurnPromptWithLocale(
		i18n.LocaleEnUS,
		corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		purifiedEn,
		"",
		"Finish the migration",
		"pi",
	)
	if err != nil {
		t.Fatalf("buildContinuationFirstTurnPromptWithLocale(en) failed: %v", err)
	}
	if !strings.Contains(fullPromptEn, "IMPORTANT: The following is read-only conversation history.") ||
		!strings.Contains(fullPromptEn, continuationLeadInTranscriptEn) {
		t.Fatalf("unexpected English continuation prompt:\n%s", fullPromptEn)
	}

	// Multi-hop extraction strips English lead-in cleanly.
	stripped, cnt := stripContinuationWrapperAndDelta(fullPromptEn)
	if cnt == 0 || stripped != "Finish the migration" {
		t.Fatalf("expected English continuation wrapper stripped to user prompt, got %q (cnt=%d)", stripped, cnt)
	}

	// 2. zh-CN remains 100% compatible.
	purifiedZh := purifyContinuationHistoryWithLocale(i18n.LocaleZhCN, extracted, smallTarget, nil)
	if !strings.Contains(purifiedZh.FullTranscriptBody, "### 第 1 轮") ||
		!strings.Contains(purifiedZh.FullTranscriptBody, "工具 bash（成功）：PASS") ||
		!strings.Contains(purifiedZh.FullTranscriptBody, continuationInterruptedMarkerZh) {
		t.Fatalf("unexpected Chinese purified transcript:\n%s", purifiedZh.FullTranscriptBody)
	}
}

func TestContinuationSummary_BilingualAndOutputLocaleOverride(t *testing.T) {
	restore := i18n.SetOSEnvLookupForTest(func(string) (string, bool) { return "", false })
	defer restore()

	ctxEn := i18n.WithLocale(context.Background(), i18n.LocaleEnUS)
	cfgMgr, runner, _ := setupDaemonSummaryRunner(t, 3200)
	_, recipientEn, err := runner.PrepareContextSummary(ctxEn)
	if err != nil {
		t.Fatalf("PrepareContextSummary(en) failed: %v", err)
	}

	var seenSystems []string
	var seenStages []string
	runner.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockSummaryBambooClient{
			completeFn: func(_ context.Context, messages []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				seenSystems = append(seenSystems, system)
				prompt := extractPromptText(messages)
				if strings.Contains(prompt, "Below is the purified transcript of the latest turn") {
					return &bamboo.Response{
						Content: []bamboo.ContentBlock{bamboo.NewTextBlock("## Current Goal\nShip fullstack i18n\n## Confirmed Decisions\nUse BCP-47\n## Latest Progress\nFinished PlatformAI\n## Open Items & Next Steps\nRun tests")},
						Usage:   bamboo.Usage{InputTokens: 200, OutputTokens: 80},
					}, nil
				}
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("- Stage note")},
					Usage:   bamboo.Usage{InputTokens: 100, OutputTokens: 40},
				}, nil
			},
		}, nil
	})

	turns := make([]PurifiedContinuationTurn, 0, 4)
	for i := 1; i <= 4; i++ {
		turns = append(turns, PurifiedContinuationTurn{
			TurnNumber: uint32(i),
			TurnID:     fmt.Sprintf("turn-%d", i),
			Records: []*corev1.ContinuationPreviewRecord{
				{TurnNumber: uint32(i), MessageId: fmt.Sprintf("u-%d", i), Role: corev1.MessageRole_MESSAGE_ROLE_USER, AuthorLabel: "User", PurifiedText: fmt.Sprintf("Turn %d details: %s", i, strings.Repeat("architecture notes ", 45))},
				{TurnNumber: uint32(i), MessageId: fmt.Sprintf("a-%d", i), Role: corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, AuthorLabel: "codex · gpt-5", PurifiedText: fmt.Sprintf("Turn %d conclusion: %s", i, strings.Repeat("implementation plan ", 45))},
			},
		})
	}
	preview := &continuationPreviewEntry{
		PreviewID:                   "prev-en-sum",
		SessionID:                   "sess-en-sum",
		Locale:                      i18n.LocaleEnUS,
		SummaryRecipientFingerprint: recipientEn.RecipientFingerprint,
		Snapshot:                    &PurifiedContinuationSnapshot{SessionID: "sess-en-sum", Turns: turns},
	}

	res, err := runContinuationSummary(ctxEn, runner, preview, "sreq-en-1", recipientEn.RecipientFingerprint, func(f *corev1.ContinuationSummaryFrame) error {
		seenStages = append(seenStages, f.GetStageLabel())
		return nil
	}, nil)
	if err != nil {
		t.Fatalf("runContinuationSummary(en) failed: %v", err)
	}
	if !strings.Contains(res.FinalSummaryText, "## Current Goal") {
		t.Fatalf("expected English merged summary, got:\n%s", res.FinalSummaryText)
	}
	if len(seenSystems) < 2 || !strings.Contains(seenSystems[0], "read-only conversation chunk summary assistant") || !strings.Contains(seenSystems[len(seenSystems)-1], "four-section English Markdown") {
		t.Fatalf("expected English system prompts, got: %v", seenSystems)
	}
	if len(seenStages) == 0 || seenStages[len(seenStages)-1] != "Summary ready" {
		t.Fatalf("expected English stage labels ending with 'Summary ready', got: %v", seenStages)
	}

	// English UI + output_locale="zh-CN" override: AI prompts switch to Chinese while UI stage labels remain English.
	if _, err := cfgMgr.UpdateSettings(ctxEn, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:      true,
			ProviderID:   "anthropic",
			ModelID:      "claude-haiku-4-5",
			OutputLocale: contracts.SettingsLocaleZhCN,
			Features:     map[string]bool{string(platformai.FeatureContextSummary): true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	_, recipientOverride, err := runner.PrepareContextSummary(ctxEn)
	if err != nil {
		t.Fatalf("PrepareContextSummary(override) failed: %v", err)
	}
	seenSystems = nil
	seenStages = nil
	previewOverride := &continuationPreviewEntry{
		PreviewID:                   "prev-override",
		SessionID:                   "sess-override",
		Locale:                      i18n.LocaleEnUS,
		SummaryRecipientFingerprint: recipientOverride.RecipientFingerprint,
		Snapshot:                    &PurifiedContinuationSnapshot{SessionID: "sess-override", Turns: turns[:1]},
	}
	if _, err := runContinuationSummary(ctxEn, runner, previewOverride, "sreq-ov-1", recipientOverride.RecipientFingerprint, func(f *corev1.ContinuationSummaryFrame) error {
		seenStages = append(seenStages, f.GetStageLabel())
		return nil
	}, nil); err != nil {
		t.Fatalf("runContinuationSummary(override) failed: %v", err)
	}
	if len(seenSystems) != 1 || !strings.Contains(seenSystems[0], "四段式中文 Markdown") {
		t.Fatalf("expected Chinese AI prompt under zh-CN output_locale override, got: %v", seenSystems)
	}
	if len(seenStages) == 0 || seenStages[len(seenStages)-1] != "Summary ready" {
		t.Fatalf("expected English UI stage label under en-US UI, got: %v", seenStages)
	}
}

func TestSessionRecap_SolidifiesIncomingLocaleAcrossDebounce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var (
			mu          sync.Mutex
			genLocales  []string
			skipMsgSeen string
		)
		f := &recapFixture{memStore: newMemStore(), cancel: cancel}
		if err := f.CreateSession(ctx, &contracts.SessionRecord{SessionID: "main", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}); err != nil {
			t.Fatal(err)
		}
		f.scheduler = &recapScheduler{
			ctx:    ctx,
			store:  f,
			states: make(map[string]*recapState),
			notify: func(string) { f.notices++ },
			recordSkip: func(_, _, msg string) {
				mu.Lock()
				skipMsgSeen = msg
				mu.Unlock()
			},
			prepare: func(prepCtx context.Context) (recapGrant, error) {
				return &localeRecordingRecapGrant{
					outputLocale: i18n.LocaleFromContext(prepCtx),
					onGenerate: func(genCtx context.Context) (platformai.Recap, error) {
						mu.Lock()
						genLocales = append(genLocales, i18n.LocaleFromContext(genCtx))
						mu.Unlock()
						return platformai.Recap{}, nil
					},
				}, nil
			},
		}

		// 投递携带入站 x-verdor-locale: en-US 的请求并在投递后立即取消请求 ctx。
		reqCtx, reqCancel := context.WithCancel(metadata.NewIncomingContext(
			t.Context(),
			metadata.Pairs(contracts.MetadataClientLocale, "en-US"),
		))
		f.latest = 1
		f.scheduler.enqueueWithContext(reqCtx, "main", "t1", 1)
		reqCancel()
		synctest.Wait()
		recapAdvance(recapQuiet)

		mu.Lock()
		gotLocales := append([]string(nil), genLocales...)
		gotSkip := skipMsgSeen
		mu.Unlock()
		if len(gotLocales) != 1 || gotLocales[0] != i18n.LocaleEnUS {
			t.Fatalf("expected solidified en-US locale in async recap generate, got %v", gotLocales)
		}
		if !strings.Contains(gotSkip, "No recap highlights") {
			t.Fatalf("expected English skip message under en-US, got %q", gotSkip)
		}

		// 核对错误文案双语切换。
		if _, msgZh := classifyRecapErrorForLocale(i18n.LocaleZhCN, context.DeadlineExceeded, nil); !strings.Contains(msgZh, "超时") {
			t.Fatalf("unexpected zh recap timeout message: %q", msgZh)
		}
		if _, msgEn := classifyRecapErrorForLocale(i18n.LocaleEnUS, context.DeadlineExceeded, nil); !strings.Contains(msgEn, "timed out") {
			t.Fatalf("unexpected en recap timeout message: %q", msgEn)
		}
	})
}

type localeRecordingRecapGrant struct {
	outputLocale string
	onGenerate   func(context.Context) (platformai.Recap, error)
}

func (g *localeRecordingRecapGrant) OutputLocale() string            { return g.outputLocale }
func (g *localeRecordingRecapGrant) Valid(ctx context.Context) bool  { return ctx.Err() == nil }
func (g *localeRecordingRecapGrant) GenerateSessionRecap(ctx context.Context, _ *platformai.Recap, _ []platformai.VisibleTurn) (platformai.Recap, error) {
	return g.onGenerate(ctx)
}

func TestBoundarySteerText_Bilingual(t *testing.T) {
	for _, key := range []string{"boundary_failed", "model_unavailable", "attachment_unavailable", "continue_prefix", "continue_failed"} {
		zh := boundarySteerText(i18n.LocaleZhCN, key)
		en := boundarySteerText(i18n.LocaleEnUS, key)
		if zh == "" || en == "" || zh == en {
			t.Fatalf("boundarySteerText(%q) must return distinct non-empty zh/en strings: zh=%q en=%q", key, zh, en)
		}
	}
}
