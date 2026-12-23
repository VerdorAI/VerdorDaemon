package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type mockSummaryBambooClient struct {
	completeFn func(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (*bamboo.Response, error)
}

func (m *mockSummaryBambooClient) Chat(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	resp, err := m.completeFn(ctx, messages, system, cfg)
	if err != nil {
		return nil, err
	}
	ch := make(chan bamboo.StreamEvent, 8)
	if resp != nil {
		usage := resp.Usage
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: usage.InputTokens}}
		for _, blk := range resp.Content {
			if tb, ok := blk.(*bamboo.TextBlock); ok && tb != nil {
				ch <- bamboo.StreamEvent{
					Type:  bamboo.EventContentBlockDelta,
					Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: tb.Text},
				}
			} else if tbv, ok := blk.(bamboo.TextBlock); ok {
				ch <- bamboo.StreamEvent{
					Type:  bamboo.EventContentBlockDelta,
					Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: tbv.Text},
				}
			}
		}
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Usage: &usage}
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
	}
	close(ch)
	return ch, nil
}

func (m *mockSummaryBambooClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, errors.New("unexpected non-streaming Complete call")
}

func setupDaemonSummaryRunner(t *testing.T, ctxWindow uint64) (*config.Manager, *platformai.Runner, *platformai.ContextSummaryRecipient) {
	t.Helper()
	ctx := context.Background()
	mgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.SetProviderAuth(ctx, "anthropic", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-ant-summary-secret-do-not-leak-0001",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "anthropic", contracts.ModelProviderConfig{
		DisplayName: "Anthropic",
		API:         config.APIAnthropicMessages,
		BaseURL:     "https://api.anthropic.com",
		Models: []contracts.ModelEntryConfig{
			{ID: "claude-haiku-4-5", Name: "Claude Haiku 4.5", ContextWindow: ctxWindow, MaxTokens: 1024},
			{ID: "claude-sonnet-4-5", Name: "Claude Sonnet 4.5", ContextWindow: 200000, MaxTokens: 4096},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderID:    "anthropic",
			ModelID:       "claude-haiku-4-5",
			ThinkingLevel: "off",
			Features: map[string]bool{
				string(platformai.FeatureContextSummary): true,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	runner := platformai.NewRunner(mgr)
	recipient, err := runner.InspectContextSummary(ctx)
	if err != nil {
		t.Fatalf("InspectContextSummary failed: %v", err)
	}
	return mgr, runner, recipient
}

func extractPromptText(messages []bamboo.BambooMessage) string {
	var parts []string
	for _, msg := range messages {
		for _, blk := range msg.Content {
			if tb, ok := blk.(*bamboo.TextBlock); ok {
				parts = append(parts, tb.Text)
			} else if tbv, ok := blk.(bamboo.TextBlock); ok {
				parts = append(parts, tbv.Text)
			}
		}
	}
	return strings.Join(parts, "\n")
}

func TestContinuationSummary_MultiChunk_Merge_UsageLedger_And_NoDraftLeak(t *testing.T) {
	ctx := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)
	// 设置小上下文窗口（3200）以强制触发多轮分片 + 合并末轮核对调用。
	_, runner, _ := setupDaemonSummaryRunner(t, 3200)
	recipient, err := runner.InspectContextSummary(ctx)
	if err != nil {
		t.Fatalf("InspectContextSummary(zh-CN) failed: %v", err)
	}

	var seenPrompts []string
	var seenToolChoices []string
	callNum := 0
	runner.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockSummaryBambooClient{
			completeFn: func(_ context.Context, messages []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (*bamboo.Response, error) {
				callNum++
				seenToolChoices = append(seenToolChoices, cfg.ToolChoice)
				prompt := extractPromptText(messages)
				seenPrompts = append(seenPrompts, prompt)

				if strings.Contains(prompt, "以下是最新一轮的原始净化对话") {
					return &bamboo.Response{
						Content: []bamboo.ContentBlock{bamboo.NewTextBlock("## 当前目标\n完成跨渠道对话接续\n## 已确认事项\n采用运行段模型\n## 本轮进展\n已完成核心管线实现\n## 未完成与下一步\n补齐集成测试")},
						Usage:   bamboo.Usage{InputTokens: 300, OutputTokens: 120},
					}, nil
				}
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock(fmt.Sprintf("阶段摘要 #%d：保留了核心决定", callNum))},
					Usage:   bamboo.Usage{InputTokens: 200, OutputTokens: 80},
				}, nil
			},
		}, nil
	})

	// 构造 4 轮较长对话，触发多片切分；同时确保未发草稿绝不进入预览快照或摘要提示词。
	turns := make([]PurifiedContinuationTurn, 0, 4)
	for i := 1; i <= 4; i++ {
		turns = append(turns, PurifiedContinuationTurn{
			TurnNumber: uint32(i),
			TurnID:     fmt.Sprintf("turn-%d", i),
			Records: []*corev1.ContinuationPreviewRecord{
				{
					TurnNumber:   uint32(i),
					MessageId:    fmt.Sprintf("m-%d-u", i),
					Role:         corev1.MessageRole_MESSAGE_ROLE_USER,
					AuthorLabel:  "用户",
					PurifiedText: fmt.Sprintf("第 %d 轮需求：%s", i, strings.Repeat("详细设计讨论内容 ", 40)),
				},
				{
					TurnNumber:   uint32(i),
					MessageId:    fmt.Sprintf("m-%d-a", i),
					Role:         corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
					AuthorLabel:  "codex · gpt-5",
					PurifiedText: fmt.Sprintf("第 %d 轮结论：%s", i, strings.Repeat("已确认实现步骤 ", 40)),
				},
			},
		})
	}
	snap := &PurifiedContinuationSnapshot{
		SessionID:          "sess-sum-1",
		IncludedTurnCount:  4,
		Turns:              turns,
		FullTranscriptBody: renderPurifiedTranscript(turns),
	}
	preview := &continuationPreviewEntry{
		PreviewID:                   "prev-sum-1",
		SessionID:                   "sess-sum-1",
		ClientID:                    "client-1",
		SummaryRecipientFingerprint: recipient.RecipientFingerprint,
		Target: &contracts.ResolvedContinuationTarget{
			ProviderID:           "pi",
			ContextWindowTokens:  128000,
			ReservedOutputTokens: 4096,
			SystemOverheadTokens: 2048,
		},
		DraftCharCount: 42,
		Snapshot:       snap,
	}

	cache := newContinuationPreviewCache()
	if err := cache.Put(preview); err != nil {
		t.Fatal(err)
	}

	var frames []*corev1.ContinuationSummaryFrame
	var recordedUsage []contracts.UsageLedgerRecord

	res, err := runContinuationSummaryCached(
		ctx,
		cache,
		runner,
		preview,
		"sreq-multi-1",
		recipient.RecipientFingerprint,
		func(f *corev1.ContinuationSummaryFrame) error {
			frames = append(frames, f)
			return nil
		},
		func(_ context.Context, rec contracts.UsageLedgerRecord) error {
			recordedUsage = append(recordedUsage, rec)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("runContinuationSummaryCached failed: %v", err)
	}
	if callNum < 3 {
		t.Fatalf("expected multi-chunk + merge calls (>=3), got %d", callNum)
	}
	for i, tc := range seenToolChoices {
		if tc != "" {
			t.Fatalf("call %d must omit ToolChoice when no tools are provided (design/0067 §2.1): got %q", i, tc)
		}
	}
	// 最后一次合并调用必须包含末轮核对原文。
	lastPrompt := seenPrompts[len(seenPrompts)-1]
	if !strings.Contains(lastPrompt, "第 4 轮结论") {
		t.Fatal("expected merge call to include final turn for verification")
	}
	// 输出必须包含四段式结构且通过目标窗口预算。
	for _, heading := range []string{"当前目标", "已确认事项", "本轮进展", "未完成与下一步"} {
		if !strings.Contains(res.FinalSummaryText, heading) {
			t.Fatalf("missing section %q in summary: %s", heading, res.FinalSummaryText)
		}
	}
	if !res.FitsTargetBudget || res.EstimatedSummaryTokens == 0 {
		t.Fatalf("unexpected summary budget evaluation: %+v", res)
	}
	// 校验流式进度帧。
	if len(frames) < 3 {
		t.Fatalf("expected progress + done frames, got %d", len(frames))
	}
	lastFrame := frames[len(frames)-1]
	if !lastFrame.Done || lastFrame.FinalSummaryText != res.FinalSummaryText || lastFrame.CompletedChunks != lastFrame.TotalChunks {
		t.Fatalf("unexpected final frame: %+v", lastFrame)
	}
	// 校验汇总 Token 消耗写入 usage_turn_ledger 且使用独立 continuation_summary: 前缀。
	if len(recordedUsage) != 1 {
		t.Fatalf("expected 1 aggregated usage ledger record, got %d", len(recordedUsage))
	}
	u := recordedUsage[0]
	wantIn := uint64((callNum-1)*200 + 300)
	wantOut := uint64((callNum-1)*80 + 120)
	if u.TurnID != contracts.ContinuationSummaryTurnPrefix+"sreq-multi-1" || u.InputTokens != wantIn || u.OutputTokens != wantOut || u.ModelProvider != "anthropic" || u.ModelID != "claude-haiku-4-5" {
		t.Fatalf("unexpected usage ledger record: %+v (want in=%d out=%d)", u, wantIn, wantOut)
	}

	// 同 summary_request_id 幂等重试：必须命中缓存，不再次调用模型。
	callsBeforeRetry := callNum
	res2, err := runContinuationSummaryCached(ctx, cache, runner, preview, "sreq-multi-1", recipient.RecipientFingerprint, nil, nil)
	if err != nil {
		t.Fatalf("idempotent retry failed: %v", err)
	}
	if callNum != callsBeforeRetry || res2.FinalSummaryText != res.FinalSummaryText {
		t.Fatalf("expected cached idempotent hit without extra LLM call: calls %d->%d", callsBeforeRetry, callNum)
	}
}

func TestContinuationSummary_ChunkFailureAbortsEntirely_NoHalfSummary_NoLeak(t *testing.T) {
	ctx := context.Background()
	_, runner, recipient := setupDaemonSummaryRunner(t, 3200)

	calls := 0
	runner.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockSummaryBambooClient{
			completeFn: func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				calls++
				if calls == 2 {
					return nil, errors.New("upstream 500 with sk-ant-summary-secret-do-not-leak-0001 and PRIVATE_TRANSCRIPT_BODY")
				}
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("阶段 1 局部摘要")},
					Usage:   bamboo.Usage{InputTokens: 150, OutputTokens: 60},
				}, nil
			},
		}, nil
	})

	turns := []PurifiedContinuationTurn{
		{
			TurnNumber: 1,
			TurnID:     "t1",
			Records: []*corev1.ContinuationPreviewRecord{
				{TurnNumber: 1, Role: corev1.MessageRole_MESSAGE_ROLE_USER, AuthorLabel: "用户", PurifiedText: "PRIVATE_TRANSCRIPT_BODY " + strings.Repeat("历史详情一 ", 90)},
			},
		},
		{
			TurnNumber: 2,
			TurnID:     "t2",
			Records: []*corev1.ContinuationPreviewRecord{
				{TurnNumber: 2, Role: corev1.MessageRole_MESSAGE_ROLE_USER, AuthorLabel: "用户", PurifiedText: "PRIVATE_TRANSCRIPT_BODY " + strings.Repeat("历史详情二 ", 90)},
			},
		},
	}
	preview := &continuationPreviewEntry{
		PreviewID:                   "prev-fail",
		SessionID:                   "sess-fail",
		SummaryRecipientFingerprint: recipient.RecipientFingerprint,
		Snapshot:                    &PurifiedContinuationSnapshot{SessionID: "sess-fail", Turns: turns},
	}

	var frames []*corev1.ContinuationSummaryFrame
	res, err := runContinuationSummary(
		ctx,
		runner,
		preview,
		"sreq-fail-1",
		recipient.RecipientFingerprint,
		func(f *corev1.ContinuationSummaryFrame) error {
			frames = append(frames, f)
			return nil
		},
		nil,
	)
	if err == nil || res != nil {
		t.Fatalf("expected failure on chunk 2 error, got res=%+v err=%v", res, err)
	}
	var sumErr *continuationSummaryError
	if !errors.As(err, &sumErr) || sumErr.Code != corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SUMMARY_FAILED {
		t.Fatalf("expected SUMMARY_FAILED error code, got %v", err)
	}
	// 严禁在错误文本或帧中泄漏任何外发正文、密钥或半截摘要。
	if strings.Contains(err.Error(), "sk-ant-") || strings.Contains(err.Error(), "PRIVATE_TRANSCRIPT_BODY") || strings.Contains(err.Error(), "阶段 1") {
		t.Fatalf("error leaked secret/content/partial summary: %q", err.Error())
	}
	lastFrame := frames[len(frames)-1]
	if !lastFrame.Done || lastFrame.FinalSummaryText != "" || lastFrame.ErrorCode != corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SUMMARY_FAILED {
		t.Fatalf("expected terminal error frame without partial summary: %+v", lastFrame)
	}
}

func TestContinuationSummary_ConfigDriftBlocked_BeforeAndMidFlight(t *testing.T) {
	ctx := context.Background()
	mgr, runner, recipient := setupDaemonSummaryRunner(t, 3200)

	turns := []PurifiedContinuationTurn{
		{
			TurnNumber: 1,
			TurnID:     "t1",
			Records: []*corev1.ContinuationPreviewRecord{
				{TurnNumber: 1, Role: corev1.MessageRole_MESSAGE_ROLE_USER, AuthorLabel: "用户", PurifiedText: strings.Repeat("第一轮讨论 ", 90)},
			},
		},
		{
			TurnNumber: 2,
			TurnID:     "t2",
			Records: []*corev1.ContinuationPreviewRecord{
				{TurnNumber: 2, Role: corev1.MessageRole_MESSAGE_ROLE_USER, AuthorLabel: "用户", PurifiedText: strings.Repeat("第二轮讨论 ", 90)},
			},
		},
	}
	preview := &continuationPreviewEntry{
		PreviewID:                   "prev-drift",
		SessionID:                   "sess-drift",
		SummaryRecipientFingerprint: recipient.RecipientFingerprint,
		Snapshot:                    &PurifiedContinuationSnapshot{SessionID: "sess-drift", Turns: turns},
	}

	// 1. 发起前确认指纹不匹配：必须零调用直接拦截返回 SUMMARY_DRIFT。
	llmCalls := 0
	runner.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockSummaryBambooClient{
			completeFn: func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				llmCalls++
				return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock("ok")}}, nil
			},
		}, nil
	})
	_, err := runContinuationSummary(ctx, runner, preview, "sreq-drift-pre", "stale-fingerprint", nil, nil)
	var sumErr *continuationSummaryError
	if !errors.As(err, &sumErr) || sumErr.Code != corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SUMMARY_DRIFT {
		t.Fatalf("expected SUMMARY_DRIFT on stale fingerprint, got %v", err)
	}
	if llmCalls != 0 {
		t.Fatalf("expected 0 LLM calls on pre-flight drift, got %d", llmCalls)
	}

	// 2. 分片执行中途更改设置（切换模型）：必须立即被 Assistance.Valid(ctx) 拦截返回 SUMMARY_DRIFT。
	runner.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockSummaryBambooClient{
			completeFn: func(c context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				llmCalls++
				_, _ = mgr.UpdateSettings(c, contracts.SettingsPatch{
					BambooCapabilities: &contracts.BambooCapabilitiesConfig{
						Enabled:       true,
						ProviderID:    "anthropic",
						ModelID:       "claude-sonnet-4-5",
						ThinkingLevel: "off",
						Features:      map[string]bool{string(platformai.FeatureContextSummary): true},
					},
				})
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("分片 1")},
					Usage:   bamboo.Usage{InputTokens: 100, OutputTokens: 30},
				}, nil
			},
		}, nil
	})
	res, err := runContinuationSummary(ctx, runner, preview, "sreq-drift-mid", recipient.RecipientFingerprint, nil, nil)
	if res != nil || !errors.As(err, &sumErr) || sumErr.Code != corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SUMMARY_DRIFT {
		t.Fatalf("expected SUMMARY_DRIFT on mid-flight config change, got res=%v err=%v", res, err)
	}
	if llmCalls != 1 {
		t.Fatalf("expected abort right after first drifted chunk, got %d calls", llmCalls)
	}
}

func TestContinuationSummary_OversizedSingleTurnSplit_And_ContextCancel(t *testing.T) {
	ctx := context.Background()
	_, runner, recipient := setupDaemonSummaryRunner(t, 2800)

	// 1. 单轮超预算按内容块切分并保留片段序号（第 1 轮 · 片段 i/N）。
	oversizedTurn := PurifiedContinuationTurn{
		TurnNumber: 1,
		TurnID:     "turn-huge",
		Records: []*corev1.ContinuationPreviewRecord{
			{
				TurnNumber:   1,
				MessageId:    "m-huge-u",
				Role:         corev1.MessageRole_MESSAGE_ROLE_USER,
				AuthorLabel:  "用户",
				PurifiedText: strings.Repeat("超长单轮需求说明段落。\n\n", 80),
			},
			{
				TurnNumber:   1,
				MessageId:    "m-huge-a",
				Role:         corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
				AuthorLabel:  "codex · gpt-5",
				PurifiedText: strings.Repeat("超长单轮方案回答段落。\n\n", 80),
			},
		},
	}
	chunks := buildSummaryChunks([]PurifiedContinuationTurn{oversizedTurn}, 600)
	if len(chunks) < 2 {
		t.Fatalf("expected oversized single turn to split into >= 2 chunks, got %d", len(chunks))
	}
	for i, ch := range chunks {
		if ch.PartIndex != i+1 || ch.PartTotal != len(chunks) {
			t.Fatalf("chunk %d missing part numbering: %+v", i, ch)
		}
		expectedHeader := fmt.Sprintf("第 1 轮（片段 %d/%d）", i+1, len(chunks))
		if !strings.Contains(ch.Text, expectedHeader) {
			t.Fatalf("chunk %d missing header %q", i, expectedHeader)
		}
	}

	// 2. 分片中途取消 context：必须立即中止且不输出半截摘要。
	cancelCtx, cancel := context.WithCancel(ctx)
	calls := 0
	runner.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockSummaryBambooClient{
			completeFn: func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				calls++
				cancel()
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("第一片")},
					Usage:   bamboo.Usage{InputTokens: 50, OutputTokens: 20},
				}, nil
			},
		}, nil
	})
	preview := &continuationPreviewEntry{
		PreviewID:                   "prev-cancel",
		SessionID:                   "sess-cancel",
		SummaryRecipientFingerprint: recipient.RecipientFingerprint,
		Snapshot: &PurifiedContinuationSnapshot{
			SessionID: "sess-cancel",
			Turns:     []PurifiedContinuationTurn{oversizedTurn},
		},
	}
	res, err := runContinuationSummary(cancelCtx, runner, preview, "sreq-cancel", recipient.RecipientFingerprint, nil, nil)
	if res != nil || err == nil {
		t.Fatalf("expected error on cancelled context, got res=%v err=%v", res, err)
	}
	if calls != 1 {
		t.Fatalf("expected summary to stop after cancellation on chunk 1, got %d calls", calls)
	}

	// 3. summaryRecipientMatchesTarget 判定同服务商与不同服务商。
	sameTarget := &contracts.ResolvedContinuationTarget{
		ProviderID:            "bamboo",
		ModelProvider:         "anthropic",
		RecipientProvider:     "Anthropic",
		RecipientAccountAlias: "API 密钥",
	}
	if !summaryRecipientMatchesTarget(recipient, sameTarget) {
		t.Fatal("expected summaryRecipientMatchesTarget=true for same provider+account")
	}
	diffTarget := &contracts.ResolvedContinuationTarget{
		ProviderID:            "codex",
		ModelProvider:         "openai",
		RecipientProvider:     "Codex",
		RecipientAccountAlias: "本机已登录账号",
	}
	if summaryRecipientMatchesTarget(recipient, diffTarget) {
		t.Fatal("expected summaryRecipientMatchesTarget=false for different provider")
	}
}
