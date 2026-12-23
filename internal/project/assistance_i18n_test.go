package project

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/grpc/metadata"
)

type localeCapturingRepoJob struct {
	mu          sync.Mutex
	seenLocale  string
	nameReply   string
	descReply   string
	doneSignals chan string
}

func (j *localeCapturingRepoJob) Valid(ctx context.Context) bool { return ctx.Err() == nil }

func (j *localeCapturingRepoJob) SuggestProjectName(ctx context.Context, _ string, _ []string, _ string) (string, error) {
	j.mu.Lock()
	j.seenLocale = i18n.LocaleFromContext(ctx)
	reply := j.nameReply
	j.mu.Unlock()
	return reply, nil
}

func (j *localeCapturingRepoJob) GenerateProjectDescription(ctx context.Context, _ string, _ []string, _ string) (string, error) {
	loc := i18n.LocaleFromContext(ctx)
	j.mu.Lock()
	j.seenLocale = loc
	reply := j.descReply
	j.mu.Unlock()
	if j.doneSignals != nil {
		j.doneSignals <- loc
	}
	return reply, nil
}

// TestStartDescription_PreservesIncomingHeaderLocaleAndEnglishLimits 验证异步 startDescription
// 脱离 RPC 改从 a.lifetime 派生后仍完整保留入站 x-verdor-locale，且合法 240 字符英文简介不被 160 上限误杀。
func TestStartDescription_PreservesIncomingHeaderLocaleAndEnglishLimits(t *testing.T) {
	restore := i18n.SetOSEnvLookupForTest(func(string) (string, bool) { return "", false })
	defer restore()

	enDesc240 := "VerdorDaemon is a pure Go local orchestration service providing gRPC session actors, SQLite WAL persistence, Bamboo and external harness scheduling, MCP gateway aggregation, and multi-runtime plugin hosting for developer workspaces globally"
	if utf8.RuneCountInString(enDesc240) != 240 {
		t.Fatalf("fixture length=%d, want 240", utf8.RuneCountInString(enDesc240))
	}

	for _, tc := range []struct {
		name         string
		headerLocale string
		reply        string
	}{
		{name: "zh-CN header preserved", headerLocale: "zh-CN", reply: "面向开发者的本地多智能体编排守护进程。"},
		{name: "en-US header preserved + 240-char desc accepted", headerLocale: "en-US", reply: enDesc240},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			job := &localeCapturingRepoJob{
				descReply:   tc.reply,
				doneSignals: make(chan string, 1),
			}
			published := make(chan bool, 1)
			env.mgr.assistance = &repoAssistance{
				lifetime: t.Context(),
				rename:   func(context.Context) (repoJob, error) { return job, nil },
				describe: func(context.Context) (repoJob, error) { return job, nil },
				publish:  func(_ string, updated bool) { published <- updated },
			}

			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# Verdor\nA local AI orchestration daemon for multi-repo developer workflows.\n"), 0600); err != nil {
				t.Fatal(err)
			}

			rpcCtx, cancel := context.WithCancel(metadata.NewIncomingContext(
				t.Context(),
				metadata.Pairs(contracts.MetadataClientLocale, tc.headerLocale),
			))
			rec, err := env.mgr.RegisterRepo(rpcCtx, contracts.RegisterRepoInput{
				OriginRootPath:      dir,
				GenerateDescription: true,
			})
			cancel() // 模拟 RPC 立即返回并取消入站 ctx
			if err != nil || !rec.DescriptionPending {
				t.Fatalf("RegisterRepo: rec=%+v err=%v", rec, err)
			}

			select {
			case gotLocale := <-job.doneSignals:
				if gotLocale != tc.headerLocale {
					t.Fatalf("async generateDescription lost x-verdor-locale: got %q want %q", gotLocale, tc.headerLocale)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for async description job")
			}

			select {
			case updated := <-published:
				if !updated {
					t.Fatal("expected async description fill to succeed")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for publish notification")
			}

			stored, err := env.store.GetRegisteredRepo(t.Context(), rec.RepoID)
			if err != nil || stored.Description != tc.reply {
				t.Fatalf("stored description mismatch: got=%q want=%q err=%v", stored.Description, tc.reply, err)
			}
		})
	}
}

// TestRepoAssistance_EndToEndWithPlatformAIRunner_EnglishAndOverride 验证与真实 platformai.Runner 集成：
// 1) en-US 界面 + follow_ui：65 字符英文项目名与 240 字符英文简介全部通过 Suggest/Apply；
// 2) en-US 界面 + output_locale="zh-CN" 覆盖：异步简介仍向模型发送简体中文提示词并顺利落库。
func TestRepoAssistance_EndToEndWithPlatformAIRunner_EnglishAndOverride(t *testing.T) {
	restore := i18n.SetOSEnvLookupForTest(func(string) (string, bool) { return "", false })
	defer restore()

	cfgMgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if err := cfgMgr.SetProviderAuth(t.Context(), "google", contracts.ModelProviderAuthConfig{Type: "api_key", Key: "test-key"}); err != nil {
		t.Fatal(err)
	}
	if _, err := cfgMgr.UpsertModelProvider(t.Context(), "google", contracts.ModelProviderConfig{
		API:     config.APIGoogleGenerativeAI,
		BaseURL: "https://example.invalid",
		Models:  []contracts.ModelEntryConfig{{ID: "flash"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cfgMgr.UpdateSettings(t.Context(), contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:      true,
			ProviderID:   "google",
			ModelID:      "flash",
			OutputLocale: contracts.OutputLocaleFollowUI,
			Features: map[string]bool{
				string(platformai.FeatureProjectRename):      true,
				string(platformai.FeatureProjectDescription): true,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	enName65 := "Verdor Distributed Local AI Orchestration Daemon Runtime Services"
	enDesc240 := "VerdorDaemon is a pure Go local orchestration service providing gRPC session actors, SQLite WAL persistence, Bamboo and external harness scheduling, MCP gateway aggregation, and multi-runtime plugin hosting for developer workspaces globally"

	var (
		mu         sync.Mutex
		lastSystem string
		reply      string
	)
	runner := platformai.NewRunner(cfgMgr).WithClientBuilder(func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &fakeProjectBambooClient{fn: func(system string) string {
			mu.Lock()
			defer mu.Unlock()
			lastSystem = system
			return reply
		}}, nil
	})

	env := newTestEnv(t)
	published := make(chan bool, 2)
	env.mgr.SetRepoAssistance(t.Context(), runner, func(_ string, updated bool) { published <- updated })

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# VerdorDaemon\nPure Go orchestration daemon for local AI agent workspaces.\n"), 0600); err != nil {
		t.Fatal(err)
	}

	ctxEn := metadata.NewIncomingContext(t.Context(), metadata.Pairs(contracts.MetadataClientLocale, "en-US"))
	rec, err := env.mgr.RegisterRepo(ctxEn, contracts.RegisterRepoInput{OriginRootPath: dir, DisplayName: "Verdor"})
	if err != nil {
		t.Fatal(err)
	}

	// 65-char English project name accepted by both SuggestRepoName and ApplyRepoName.
	mu.Lock()
	reply = enName65
	mu.Unlock()
	suggested, rev, err := env.mgr.SuggestRepoName(ctxEn, rec.RepoID)
	if err != nil || suggested != enName65 {
		t.Fatalf("SuggestRepoName 65-char English failed: got=%q err=%v", suggested, err)
	}
	applied, err := env.mgr.ApplyRepoName(ctxEn, rec.RepoID, rev, suggested)
	if err != nil || applied.DisplayName != enName65 {
		t.Fatalf("ApplyRepoName 65-char English failed: got=%+v err=%v", applied, err)
	}

	// 240-char English description accepted by SuggestRepoDescription.
	mu.Lock()
	reply = enDesc240
	mu.Unlock()
	desc, _, err := env.mgr.SuggestRepoDescription(ctxEn, rec.RepoID)
	if err != nil || desc != enDesc240 {
		t.Fatalf("SuggestRepoDescription 240-char English failed: got=%q err=%v", desc, err)
	}

	// Empty README returns English message under en-US.
	emptyRec, err := env.mgr.RegisterRepo(ctxEn, contracts.RegisterRepoInput{OriginRootPath: t.TempDir(), DisplayName: "Empty"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.mgr.SuggestRepoDescription(ctxEn, emptyRec.RepoID); err == nil || !strings.Contains(err.Error(), "No README or project manifest found") {
		t.Fatalf("expected English material_empty error under en-US, got: %v", err)
	}

	// Switch output_locale to zh-CN while RPC header stays en-US: async startDescription must send Chinese prompt.
	if _, err := cfgMgr.UpdateSettings(t.Context(), contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:      true,
			ProviderID:   "google",
			ModelID:      "flash",
			OutputLocale: contracts.SettingsLocaleZhCN,
			Features: map[string]bool{
				string(platformai.FeatureProjectRename):      true,
				string(platformai.FeatureProjectDescription): true,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	reply = "面向开发者的幽篁多智能体本地编排守护进程。"
	mu.Unlock()
	dir2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir2, "README.md"), []byte("# VerdorDaemon\nPure Go orchestration daemon for local AI agent workspaces.\n"), 0600); err != nil {
		t.Fatal(err)
	}
	rec2, err := env.mgr.RegisterRepo(ctxEn, contracts.RegisterRepoInput{OriginRootPath: dir2, GenerateDescription: true})
	if err != nil || !rec2.DescriptionPending {
		t.Fatalf("RegisterRepo(2): rec=%+v err=%v", rec2, err)
	}
	select {
	case ok := <-published:
		if !ok {
			t.Fatal("expected async zh-CN override description fill to succeed")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async zh-CN override description")
	}
	mu.Lock()
	gotSys := lastSystem
	mu.Unlock()
	if !strings.Contains(gotSys, "简体中文") {
		t.Fatalf("expected Chinese system prompt with output_locale=zh-CN override, got: %s", gotSys)
	}
}

type fakeProjectBambooClient struct {
	fn func(system string) string
}

func (c *fakeProjectBambooClient) Chat(_ context.Context, _ []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	ch := make(chan bamboo.StreamEvent, 4)
	ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: c.fn(system)}}
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
	close(ch)
	return ch, nil
}

func (c *fakeProjectBambooClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, nil
}
