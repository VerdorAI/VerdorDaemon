//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fakePlatformAIClient struct {
	fn func(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (*bamboo.Response, error)
}

func (c *fakePlatformAIClient) Chat(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	resp, err := c.fn(ctx, messages, system, cfg)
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

func (c *fakePlatformAIClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, status.Error(codes.Internal, "unexpected non-streaming Complete call")
}

type platformAISessionFixture struct {
	store    *storage.SQLiteStore
	cfgMgr   *config.Manager
	runner   *platformai.Runner
	pool     *DaemonCorePool
	server   *SessionServer
	prov     *subagentHarnessProvider
	bus      *NoticeBus
	complete func(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (*bamboo.Response, error)
}

func newPlatformAISessionFixture(
	t *testing.T,
	features map[string]bool,
	completeFn func(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (*bamboo.Response, error),
) *platformAISessionFixture {
	t.Helper()
	ctx := context.Background()
	sqlStore, err := storage.Open(filepath.Join(t.TempDir(), "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = sqlStore.Close() })

	cfgMgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	if err := cfgMgr.SetProviderAuth(ctx, "openai-compat", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-test-platform-ai-0001",
	}); err != nil {
		t.Fatalf("SetProviderAuth: %v", err)
	}
	if _, err := cfgMgr.UpsertModelProvider(ctx, "openai-compat", contracts.ModelProviderConfig{
		BaseURL: "https://api.example.invalid/v1",
		API:     config.APIOpenAICompletions,
		Models:  []contracts.ModelEntryConfig{{ID: "deepseek-flash", Name: "DeepSeek Flash"}},
	}); err != nil {
		t.Fatalf("UpsertModelProvider: %v", err)
	}
	if _, err := cfgMgr.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:    true,
			ProviderID: "openai-compat",
			ModelID:    "deepseek-flash",
			Features:   features,
		},
	}); err != nil {
		t.Fatalf("UpdateSettings: %v", err)
	}

	f := &platformAISessionFixture{store: sqlStore, cfgMgr: cfgMgr, complete: completeFn}
	f.runner = platformai.NewRunner(cfgMgr).WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &fakePlatformAIClient{fn: f.complete}, nil
	})
	f.bus = NewNoticeBus("ep-pai", 30*time.Second)
	t.Cleanup(f.bus.Close)
	f.prov = &subagentHarnessProvider{factory: func(opts contracts.OpenSessionOptions) *subagentTestHarness {
		ext := opts.ExternalSessionID
		if ext == "" {
			ext = "ext-" + opts.SessionID
		}
		return newSubagentTestHarness(ext, &corev1.HarnessCapabilities{SupportsStreaming: true}, nil)
	}}
	f.pool = NewDaemonCorePool(
		CorePoolConfig{
			Store:             sqlStore,
			Config:            cfgMgr,
			Harnesses:         f.prov,
			NoticeBus:         f.bus,
			DaemonEpoch:       "ep-pai",
			HeartbeatInterval: 30 * time.Second,
		},
		WithTitleSuggester(f.runner),
		WithSessionRecap(f.runner),
		WithAutoTagger(f.runner),
	)
	t.Cleanup(func() { _ = f.pool.Close(context.Background()) })
	f.server = NewSessionServer(f.pool)
	return f
}

func waitPlatformAICondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", desc)
}

func TestAutoTitle_PreviewPrecedenceAndRegenerateRPC(t *testing.T) {
	var calls atomic.Int32
	gate := make(chan struct{})
	var gateEnabled atomic.Bool

	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureAutoTitle): true,
	}, func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		n := calls.Add(1)
		if gateEnabled.Load() {
			<-gate
		}
		title := "平台智能标题"
		if n >= 4 {
			title = "手动重生成标题"
		}
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(title)},
			Usage:   bamboo.Usage{InputTokens: 20, OutputTokens: 8},
		}, nil
	})
	ctx := withClient(context.Background(), "desktop", "desk-1")

	// 1. WelcomeStage 36 字预览 + TitleIsPreview=true：自动替换标题，清零预览标记，外部晚到标题不再覆盖。
	prompt36 := strings.Repeat("重", 42)
	preview36 := strings.Repeat("重", 36) + "…"
	c1, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:  t.TempDir(),
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:          preview36,
		TitleIsPreview: true,
	})
	if err != nil {
		t.Fatalf("CreateSession(36): %v", err)
	}
	sid1 := c1.GetSession().GetSessionId()
	st1, _ := watchAndAttach(t, ctx, f.pool, sid1)
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid1, ClientCmdId: "cmd-title-36",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt36}},
	}); err != nil {
		t.Fatalf("SubmitTurn(36): %v", err)
	}
	waitPlatformAICondition(t, 3*time.Second, "auto title replaces 36-char preview", func() bool {
		rec, rErr := f.store.GetSession(ctx, sid1)
		return rErr == nil && rec.Title == "平台智能标题" && rec.TitleSource == contracts.SessionTitleSourceBamboo && !rec.TitleIsPreview
	})

	// 外部引擎晚到标题不得覆盖已落盘的平台标题。
	h1 := f.prov.sessions[0]
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: "晚到的外部标题"}
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "已完成重构分析"}
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, st1.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "turn1 settled")
	if rec, _ := f.store.GetSession(ctx, sid1); rec.Title != "平台智能标题" || rec.TitleSource != contracts.SessionTitleSourceBamboo {
		t.Fatalf("late harness title overwrote bamboo title: %+v", rec)
	}

	// 2. 旧客户端 48 UTF-16 直截断预览（TitleIsPreview=false）：兼容识别并自动替换。
	prompt48 := strings.Repeat("构", 56)
	preview48 := strings.Repeat("构", 48)
	c2, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         preview48,
	})
	if err != nil {
		t.Fatalf("CreateSession(48): %v", err)
	}
	sid2 := c2.GetSession().GetSessionId()
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid2, ClientCmdId: "cmd-title-48",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt48}},
	}); err != nil {
		t.Fatalf("SubmitTurn(48): %v", err)
	}
	waitPlatformAICondition(t, 3*time.Second, "auto title replaces legacy 48-char preview", func() bool {
		rec, rErr := f.store.GetSession(ctx, sid2)
		return rErr == nil && rec.Title == "平台智能标题" && rec.TitleSource == contracts.SessionTitleSourceBamboo
	})

	// 3. 竞态：外部标题先于平台标题落盘（title_source=1），平台标题仍可升级覆盖；随后用户手工改名永久锁死。
	gateEnabled.Store(true)
	c3, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:  t.TempDir(),
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:          "帮我排查超…",
		TitleIsPreview: true,
	})
	if err != nil {
		t.Fatalf("CreateSession(race): %v", err)
	}
	sid3 := c3.GetSession().GetSessionId()
	st3, _ := watchAndAttach(t, ctx, f.pool, sid3)
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid3, ClientCmdId: "cmd-title-race",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "帮我排查超时问题"}},
	}); err != nil {
		t.Fatalf("SubmitTurn(race): %v", err)
	}
	h3 := f.prov.sessions[len(f.prov.sessions)-1]
	h3.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: "先到的外部标题"}
	h3.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "sync"}
	waitDaemonFrame(t, st3.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTextDelta().GetDelta() == "sync" }, "race sync")
	if rec, _ := f.store.GetSession(ctx, sid3); rec.Title != "先到的外部标题" || rec.TitleSource != contracts.SessionTitleSourceHarness {
		t.Fatalf("expected harness title first, got %+v", rec)
	}
	gateEnabled.Store(false)
	close(gate)
	waitPlatformAICondition(t, 3*time.Second, "bamboo title upgrades harness title", func() bool {
		rec, rErr := f.store.GetSession(ctx, sid3)
		return rErr == nil && rec.Title == "平台智能标题" && rec.TitleSource == contracts.SessionTitleSourceBamboo
	})
	if _, err := f.server.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId: sid3,
		Title:     proto.String("用户手工锁定标题"),
	}); err != nil {
		t.Fatalf("UpdateSessionMetadata(user rename): %v", err)
	}
	f.pool.applyAutoSessionTitleIfDefault(ctx, sid3, "尝试覆盖手工标题")
	if rec, _ := f.store.GetSession(ctx, sid3); rec.Title != "用户手工锁定标题" || rec.TitleSource != contracts.SessionTitleSourceUser || !rec.UserRenamed {
		t.Fatalf("user renamed title must remain locked, got %+v", rec)
	}

	// 显式非预览自定义标题不触发 auto_title。
	callsBeforeCustom := calls.Load()
	cCustom, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "用户显式定制标题",
	})
	if err != nil {
		t.Fatalf("CreateSession(custom): %v", err)
	}
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: cCustom.GetSession().GetSessionId(), ClientCmdId: "cmd-custom",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "无关提问内容"}},
	}); err != nil {
		t.Fatalf("SubmitTurn(custom): %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if calls.Load() != callsBeforeCustom {
		t.Fatalf("explicit custom title must not invoke auto_title")
	}

	// 4. RegenerateSessionTitle RPC：返回候选不写库；拒绝子会话与空 ID。
	regenResp, err := f.server.RegenerateSessionTitle(ctx, &corev1.RegenerateSessionTitleRequest{SessionId: sid1})
	if err != nil {
		t.Fatalf("RegenerateSessionTitle: %v", err)
	}
	if regenResp.GetSuggestedTitle() != "手动重生成标题" {
		t.Fatalf("unexpected suggested title: %q", regenResp.GetSuggestedTitle())
	}
	if rec, _ := f.store.GetSession(ctx, sid1); rec.Title != "平台智能标题" {
		t.Fatalf("RegenerateSessionTitle must not write DB, got %q", rec.Title)
	}

	subID := "sess-sub-regen"
	if err := f.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: subID, ParentSessionID: sid1, SubSessionDepth: 1,
		Title: "Sub", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}); err != nil {
		t.Fatalf("CreateSession(sub): %v", err)
	}
	if _, err := f.server.RegenerateSessionTitle(ctx, &corev1.RegenerateSessionTitleRequest{SessionId: subID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for subsession, got %v", err)
	}
	if _, err := f.server.RegenerateSessionTitle(ctx, &corev1.RegenerateSessionTitleRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty session_id, got %v", err)
	}
}
