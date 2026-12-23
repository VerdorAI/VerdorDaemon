//go:build unix

package daemon

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/grpc/metadata"
)

func withClientAndLocale(parent context.Context, kind, id, locale string) context.Context {
	return metadata.NewIncomingContext(parent, metadata.Pairs(
		contracts.MetadataClientKind, kind,
		contracts.MetadataClientID, id,
		contracts.MetadataClientLocale, locale,
	))
}

func TestActorEventsAndAutoTitle_PropagateRequestLocale(t *testing.T) {
	var (
		mu             sync.Mutex
		titleSystems   []string
		recapSystems   []string
		titleDone      bool
		recapDone      bool
	)

	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureAutoTitle):             true,
		string(platformai.FeatureSessionRecap):          true,
		string(platformai.FeatureNextActionSuggestions): true,
	}, func(_ context.Context, _ []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		mu.Lock()
		if strings.Contains(system, "title assistant") || strings.Contains(system, "标题生成助手") {
			titleSystems = append(titleSystems, system)
			titleDone = true
			mu.Unlock()
			return &bamboo.Response{
				Content: []bamboo.ContentBlock{bamboo.NewTextBlock("Fix Locale Propagation")},
				Usage:   bamboo.Usage{InputTokens: 20, OutputTokens: 6},
			}, nil
		}
		recapSystems = append(recapSystems, system)
		recapDone = true
		mu.Unlock()
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{"done":["Propagated request locale"],"next_actions":["Add regression test"]}`)},
			Usage:   bamboo.Usage{InputTokens: 40, OutputTokens: 20},
		}, nil
	})
	f.pool.recaps.quiet = 20 * time.Millisecond

	// 将节点默认语言显式设为 zh-CN，证明后台异步任务并非碰巧回落默认 en-US，而是真实透传了入站 x-verdor-locale: en-US。
	zhLocale := contracts.SettingsLocaleZhCN
	if _, err := f.cfgMgr.UpdateSettings(t.Context(), contracts.SettingsPatch{Locale: &zhLocale}); err != nil {
		t.Fatalf("UpdateSettings(zh-CN): %v", err)
	}

	ctxEn := withClientAndLocale(t.Context(), "desktop", "desk-en", i18n.LocaleEnUS)
	created, err := f.server.CreateSession(ctxEn, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "New Chat",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	st, _ := watchAndAttach(t, ctxEn, f.pool, sid)

	if _, err := f.server.SendSessionCommand(ctxEn, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-en-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "Please inspect why async recap lost locale"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	// 1. 验证 scheduleAutoSessionTitle 经 onFirstUserPrompt 收到 en-US 请求语种并采用英文提示词。
	waitPlatformAICondition(t, 3*time.Second, "auto title with en-US", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return titleDone
	})
	mu.Lock()
	gotTitleSystems := append([]string(nil), titleSystems...)
	mu.Unlock()
	if len(gotTitleSystems) == 0 || !strings.Contains(gotTitleSystems[0], "conversation title assistant") {
		t.Fatalf("expected English auto-title system prompt under x-verdor-locale: en-US, got %v", gotTitleSystems)
	}

	// 2. 回合结算经 actor_events -> enqueueWithContext 透传 lastClientLocale=en-US 至异步回顾/合并整理。
	h := f.prov.sessions[0]
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "Fixed locale propagation across async tasks."}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "turn settled")

	waitPlatformAICondition(t, 3*time.Second, "post-turn recap with en-US", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return recapDone
	})
	mu.Lock()
	gotRecapSystems := append([]string(nil), recapSystems...)
	mu.Unlock()
	if len(gotRecapSystems) == 0 || !strings.Contains(gotRecapSystems[0], "Complete all requested tasks in English") {
		t.Fatalf("expected English post-turn recap system prompt under x-verdor-locale: en-US, got %v", gotRecapSystems)
	}
}

func TestSuggestCommitMessage_RespectsRequestLocaleAndOutputLocaleOverride(t *testing.T) {
	repoDir := initCommitTestRepo(t)
	runner, cfgMgr, rec := newCommitAssistTestRunner(t, true)
	srv := NewWorkspaceServer(workspace.NewManager(), nil).WithCommitAssist(runner)

	// 将节点默认语言设为 zh-CN，验证 x-verdor-locale: en-US 优先级高于默认设置且不再硬编码 zh-CN。
	zhLocale := contracts.SettingsLocaleZhCN
	if _, err := cfgMgr.UpdateSettings(t.Context(), contracts.SettingsPatch{Locale: &zhLocale}); err != nil {
		t.Fatalf("UpdateSettings(zh-CN): %v", err)
	}

	ctxEn := metadata.NewIncomingContext(t.Context(), metadata.Pairs(contracts.MetadataClientLocale, i18n.LocaleEnUS))

	// 1. 面向用户的非 Git / 未暂存提示随 x-verdor-locale: en-US 切为英文。
	nonGitResp, err := srv.SuggestCommitMessage(ctxEn, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: t.TempDir()})
	if err != nil || nonGitResp.GetOk() || !strings.Contains(nonGitResp.GetErrorMessage(), "not a Git repository") {
		t.Fatalf("expected English non-git error under en-US, got resp=%+v err=%v", nonGitResp, err)
	}
	noStagedResp, err := srv.SuggestCommitMessage(ctxEn, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir})
	if err != nil || noStagedResp.GetOk() || !strings.Contains(noStagedResp.GetErrorMessage(), "Stage changes") {
		t.Fatalf("expected English no-staged error under en-US, got resp=%+v err=%v", noStagedResp, err)
	}

	// 2. 暂存变更且 req.Locale 为空时，默认沿 x-verdor-locale: en-US 传递 locale="en-US"。
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n\nfunc Hello() string { return \"en-locale\" }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCommitTestGit(t, repoDir, "add", "app.go")

	resp, err := srv.SuggestCommitMessage(ctxEn, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir})
	if err != nil || !resp.GetOk() {
		t.Fatalf("SuggestCommitMessage(en-US) failed: resp=%+v err=%v", resp, err)
	}
	rec.mu.Lock()
	gotLocale1 := rec.lastPayload.Locale
	rec.mu.Unlock()
	if gotLocale1 != i18n.LocaleEnUS {
		t.Fatalf("expected commit payload locale=%q under x-verdor-locale: en-US, got %q", i18n.LocaleEnUS, gotLocale1)
	}

	// 3. 显式配置 output_locale="zh-CN" 覆盖时，即使请求头为 en-US，提交说明输出语言仍遵守 output_locale="zh-CN"。
	if _, err := cfgMgr.UpdateSettings(t.Context(), contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:      true,
			ProviderID:   "openai",
			ModelID:      "deepseek-flash",
			OutputLocale: contracts.SettingsLocaleZhCN,
			Features:     map[string]bool{string(platformai.FeatureCommitAssist): true},
		},
	}); err != nil {
		t.Fatalf("UpdateSettings(output_locale=zh-CN): %v", err)
	}
	resp2, err := srv.SuggestCommitMessage(ctxEn, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir})
	if err != nil || !resp2.GetOk() {
		t.Fatalf("SuggestCommitMessage(output_locale=zh-CN) failed: resp=%+v err=%v", resp2, err)
	}
	rec.mu.Lock()
	gotLocale2 := rec.lastPayload.Locale
	rec.mu.Unlock()
	if gotLocale2 != i18n.LocaleZhCN {
		t.Fatalf("expected commit payload locale=%q under output_locale=zh-CN override, got %q", i18n.LocaleZhCN, gotLocale2)
	}

	// 4. 能力关闭时，错误引导文案仍随 UI 请求头 en-US 输出英文。
	disabledRunner, _, _ := newCommitAssistTestRunner(t, false)
	srvDisabled := NewWorkspaceServer(workspace.NewManager(), nil).WithCommitAssist(disabledRunner)
	disResp, err := srvDisabled.SuggestCommitMessage(ctxEn, &corev1.SuggestCommitMessageRequest{
		WorkspaceRoot: repoDir,
		PreferSource:  "builtin",
	})
	if err != nil || disResp.GetOk() || !strings.Contains(disResp.GetErrorMessage(), "Enable Commit Message Suggestions") {
		t.Fatalf("expected English disabled error under en-US, got resp=%+v err=%v", disResp, err)
	}
}
