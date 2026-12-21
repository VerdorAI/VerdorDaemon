//go:build unix

package daemon

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
)

const calibrationSampleModelsDevJSON = `{
  "anthropic":{"id":"anthropic","models":{
    "claude-sonnet-4-5":{"id":"claude-sonnet-4-5","canonical_model_id":"anthropic/claude-sonnet-4-5","name":"Claude Sonnet 4.5","limit":{"context":200000,"output":16384}},
    "claude-sonnet-4-6":{"id":"claude-sonnet-4-6","canonical_model_id":"anthropic/claude-sonnet-4-6","name":"Claude Sonnet 4.6","limit":{"context":1000000,"output":64000}}
  }},
  "google":{"id":"google","models":{
    "gemini-4-neon":{"id":"gemini-4-neon","canonical_model_id":"google/gemini-4-neon","name":"Gemini 4 Neon","limit":{"context":1048576,"output":65536}}
  }},
  "deepseek":{"id":"deepseek","models":{
    "deepseek-chat":{"id":"deepseek-chat","canonical_model_id":"deepseek/deepseek-chat","name":"DeepSeek Chat","limit":{"context":131072,"output":8192}},
    "deepseek-v3":{"id":"deepseek-v3","canonical_model_id":"deepseek/deepseek-v3","name":"DeepSeek V3","limit":{"context":131072,"output":8192}}
  }},
  "xai":{"id":"xai","models":{"grok-4-fast":{"id":"grok-4-fast","canonical_model_id":"xai/grok-4-fast","name":"Grok 4 Fast","limit":{"context":2000000,"output":65536}}}},
  "openai":{"id":"openai","models":{"gpt-5":{"id":"gpt-5","canonical_model_id":"openai/gpt-5","name":"GPT-5","limit":{"context":272000,"output":32768}}}}
}`

// stubCalibrationConfigMgr 提供进程内可读写 ModelsConfig 桩，避免测试依赖磁盘配置。
type stubCalibrationConfigMgr struct {
	contracts.ConfigManager
	mu     sync.RWMutex
	models *contracts.ModelsConfig
}

func (s *stubCalibrationConfigMgr) Models(_ context.Context) (*contracts.ModelsConfig, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.models, nil
}

func (s *stubCalibrationConfigMgr) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	return &contracts.SettingsConfig{}, nil
}

func (s *stubCalibrationConfigMgr) ResolveInstruction(_ context.Context) (*contracts.InstructionSnapshot, error) {
	return &contracts.InstructionSnapshot{}, nil
}

type stubContinuationResolverProvider struct {
	*mockConfigHarnessProvider
	target *contracts.ResolvedContinuationTarget
}

func (p *stubContinuationResolverProvider) ResolveContinuationTarget(_ context.Context, spec contracts.ContinuationTargetSpec) (*contracts.ResolvedContinuationTarget, error) {
	cp := *p.target
	if cp.ModelID == "" {
		cp.ModelID = spec.ModelID
	}
	if cp.ModelProvider == "" {
		cp.ModelProvider = spec.ModelProvider
	}
	if cp.AccountID == "" {
		cp.AccountID = spec.AccountID
	}
	return &cp, nil
}

func (p *stubContinuationResolverProvider) ReconcileContinuationTurn(_ context.Context, _ contracts.ContinuationReconcileTarget) (contracts.ContinuationReconcileOutcome, error) {
	return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
}

func newCalibrationTestCatalog(t *testing.T) *modelcatalog.Catalog {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(calibrationSampleModelsDevJSON))
	}))
	t.Cleanup(srv.Close)

	cat := modelcatalog.New(modelcatalog.Options{
		StateDir:         filepath.Join(t.TempDir(), "state"),
		EndpointURL:      srv.URL,
		DisableAutoFetch: true,
	})
	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh catalog: %v", err)
	}
	t.Cleanup(cat.Close)
	return cat
}

type unmatchedRecord struct {
	providerID, accountID, modelID string
}

// TestSessionActor_CalibrateContextWindowMatrix 验证四引擎运行时上下文校准（design/0069）：
// ① Claude 非原生 grok-DeepSeekflash 假 200000 校准为 0 并回调未命中；
// ② Claude 第三方 deepseek-chat 假 200000 走 catalog_auto 校准为 131072；
// ③ 用户绑定 catalog_ref（2000000）压过 200000 生效 2000000；
// ④ 原生 claude-sonnet-4-5 上报 1000000 保持 1000000；
// ⑤ Codex 非原生过滤、原生 model_context_window 优先与原生 gpt-5 保真。
func TestSessionActor_CalibrateContextWindowMatrix(t *testing.T) {
	cat := newCalibrationTestCatalog(t)
	cases := []struct {
		name          string
		kind          corev1.HarnessKind
		providerID    string
		accountID     string
		modelID       string
		reportedMax   uint64
		modelsCfg     *contracts.ModelsConfig
		nativeLookup  modelcatalog.NativeContextLookupFunc
		wantMaxTokens uint64
		wantUnmatched bool
		wantScopeProv string
	}{
		{
			name:          "Claude非原生grok-DeepSeekflash过滤假200000并回调未命中",
			kind:          corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			providerID:    "claude-code",
			accountID:     "acct-relay",
			modelID:       "grok-DeepSeekflash",
			reportedMax:   200000,
			wantMaxTokens: 0,
			wantUnmatched: true,
			wantScopeProv: "claude-code",
		},
		{
			name:          "Claude第三方deepseek-chat走catalog_auto校准为131072",
			kind:          corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			providerID:    "claude-code",
			modelID:       "deepseek-chat",
			reportedMax:   200000,
			wantMaxTokens: 131072,
		},
		{
			name:        "用户绑定catalog_ref压过上报200000生效2000000",
			kind:        corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			providerID:  "claude-code",
			modelID:     "grok-DeepSeekflash",
			reportedMax: 200000,
			modelsCfg: &contracts.ModelsConfig{
				ModelCatalogBindings: []contracts.ModelCatalogBinding{{
					BindingID:       "bnd_grok_ref",
					ScopeProviderID: "claude-code",
					ModelID:         "grok-DeepSeekflash",
					CatalogRef:      "xai/grok-4-fast",
				}},
			},
			wantMaxTokens: 2000000,
		},
		{
			name:          "Claude原生claude-sonnet-4-5上报1000000全保真",
			kind:          corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			providerID:    "claude-code",
			modelID:       "claude-sonnet-4-5",
			reportedMax:   1000000,
			wantMaxTokens: 1000000,
		},
		{
			name:          "Codex非原生第三方无原生上限时过滤假200000",
			kind:          corev1.HarnessKind_HARNESS_KIND_CODEX,
			providerID:    "codex",
			modelID:       "grok-DeepSeekflash",
			reportedMax:   200000,
			wantMaxTokens: 0,
			wantUnmatched: true,
			wantScopeProv: "codex",
		},
		{
			name:        "Codex非原生第三方配置原生model_context_window优先采信",
			kind:        corev1.HarnessKind_HARNESS_KIND_CODEX,
			providerID:  "codex",
			modelID:     "grok-DeepSeekflash",
			reportedMax: 200000,
			nativeLookup: func(scopeProv, _, mid string) (uint64, string) {
				if scopeProv == "codex" && mid == "grok-DeepSeekflash" {
					return 512000, modelcatalog.MatchSourceNativeCodex
				}
				return 0, ""
			},
			wantMaxTokens: 512000,
		},
		{
			name:          "Codex官方原生gpt-5实报400000保真",
			kind:          corev1.HarnessKind_HARNESS_KIND_CODEX,
			providerID:    "codex",
			modelID:       "gpt-5",
			reportedMax:   400000,
			wantMaxTokens: 400000,
		},
		{
			name:          "Antigravity下Google模型gemini-4-neon实报1M约束为512K",
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			providerID:    "antigravity",
			modelID:       "gemini-4-neon",
			reportedMax:   1048576,
			wantMaxTokens: modelcatalog.AntigravityGoogleMaxContextWindow,
		},
		{
			name:          "Antigravity下Google模型gemini-4-neon未报上限走目录也约束为512K",
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			providerID:    "antigravity",
			modelID:       "gemini-4-neon",
			reportedMax:   0,
			wantMaxTokens: modelcatalog.AntigravityGoogleMaxContextWindow,
		},
		{
			name:          "Antigravity下Claude模型不受512K约束保留1M",
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			providerID:    "antigravity",
			modelID:       "claude-sonnet-4-6",
			reportedMax:   1000000,
			wantMaxTokens: 1000000,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				unmatchedMu sync.Mutex
				unmatched   []unmatchedRecord
				hSess       *mockHarnessSession
			)
			pool := NewDaemonCorePool(CorePoolConfig{
				Store:                    newMemStore(),
				Config:                   &stubCalibrationConfigMgr{models: tc.modelsCfg},
				ModelCatalog:             cat,
				LookupNativeModelContext: tc.nativeLookup,
				OnUnmatchedModel: func(scopeProviderID, accountID, modelID string) {
					unmatchedMu.Lock()
					unmatched = append(unmatched, unmatchedRecord{scopeProviderID, accountID, modelID})
					unmatchedMu.Unlock()
				},
				Harnesses: &mockConfigHarnessProvider{
					factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
						hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
						return hSess
					},
				},
				DaemonEpoch:       "epoch-cal",
				HeartbeatInterval: 30 * time.Second,
			})
			defer func() { _ = pool.Close(context.Background()) }()

			createResp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
				WorkspaceRoot: t.TempDir(),
				HarnessKind:   tc.kind,
				ProviderId:    tc.providerID,
				AccountId:     tc.accountID,
				ModelId:       tc.modelID,
				Title:         tc.name,
			})
			if err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			sid := createResp.GetSession().GetSessionId()

			ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-cal"))
			defer cancel()
			st := newFakeSessionStream(ctx, false)
			go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, st) }()
			select {
			case <-st.recvCh:
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting WatchAttached")
			}

			hSess.events <- contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventUsageUpdated,
				TurnID:        "turn-1",
				ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 12400, MaxTokens: tc.reportedMax},
			}
			select {
			case f := <-st.recvCh:
				cw := f.GetUsageUpdated().GetContextWindow()
				if cw == nil || cw.GetUsedTokens() != 12400 || cw.GetMaxTokens() != tc.wantMaxTokens {
					t.Fatalf("got UsageUpdated cw=%+v, want UsedTokens=12400 MaxTokens=%d", cw, tc.wantMaxTokens)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting UsageUpdated frame")
			}

			hSess.events <- contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventTurnSettled,
				TurnID:        "turn-1",
				TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
				ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 13200, MaxTokens: tc.reportedMax},
			}
			select {
			case f := <-st.recvCh:
				cw := f.GetTurnSettled().GetContextWindow()
				if cw == nil || cw.GetUsedTokens() != 13200 || cw.GetMaxTokens() != tc.wantMaxTokens {
					t.Fatalf("got TurnSettled cw=%+v, want UsedTokens=13200 MaxTokens=%d", cw, tc.wantMaxTokens)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timeout waiting TurnSettled frame")
			}

			unmatchedMu.Lock()
			gotUnmatched := append([]unmatchedRecord(nil), unmatched...)
			unmatchedMu.Unlock()
			if tc.wantUnmatched {
				wantAccount := contracts.NormalizeAccountID(tc.accountID)
				if len(gotUnmatched) == 0 || gotUnmatched[0].providerID != tc.wantScopeProv ||
					gotUnmatched[0].modelID != tc.modelID || gotUnmatched[0].accountID != wantAccount {
					t.Fatalf("unexpected unmatched callback records: %+v (want provider=%q account=%q model=%q)",
						gotUnmatched, tc.wantScopeProv, wantAccount, tc.modelID)
				}
			} else if len(gotUnmatched) != 0 {
				t.Fatalf("unexpected OnUnmatchedModel callbacks: %+v", gotUnmatched)
			}
		})
	}
}

// TestSessionActor_SetConfigOptionPreservesSlashModelForCodexAndClaude 验证 actor_commands.go 仅对 Pi 按 `/`
// 拆分 provider/modelID，Codex 与 Claude Code 原样保留含 `/` 的第三方模型 ID（如 relay/deepseek/DeepSeekV3）。
func TestSessionActor_SetConfigOptionPreservesSlashModelForCodexAndClaude(t *testing.T) {
	const slashModel = "relay/deepseek/DeepSeekV3"
	cases := []struct {
		name, providerID, wantModelProvider, wantModelID string
		kind                                             corev1.HarnessKind
	}{
		{"Codex保留完整斜杠模型ID", "codex", "", slashModel, corev1.HarnessKind_HARNESS_KIND_CODEX},
		{"Claude保留完整斜杠模型ID", "claude-code", "", slashModel, corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE},
		{"Pi按首个斜杠拆分provider与modelID", "pi", "relay", "deepseek/DeepSeekV3", corev1.HarnessKind_HARNESS_KIND_PI},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemStore()
			hSess := &mockConfigOptionsSession{
				mockHarnessSession: newMockHarnessSession(tc.kind, &corev1.HarnessCapabilities{SupportsStreaming: true}),
				opts: []*corev1.SessionConfigOption{{
					Id: "model", Name: "模型", Category: "model", Kind: "select", CurrentValue: "initial-model",
					Choices: []*corev1.SessionConfigChoice{
						{Value: "initial-model", Label: "Initial"},
						{Value: slashModel, Label: slashModel},
					},
				}},
			}
			rec := &contracts.SessionRecord{
				SessionID: "sess-slash-" + tc.providerID, HarnessKind: tc.kind, ProviderID: tc.providerID,
				ModelID: "initial-model", WorkspaceRoot: t.TempDir(), EffectiveCWD: t.TempDir(),
			}
			if err := store.CreateSession(context.Background(), rec); err != nil {
				t.Fatalf("CreateSession: %v", err)
			}

			actor := NewSessionActor(SessionActorConfig{
				Session: rec, Harness: hSess, Store: store, HeartbeatInterval: 30 * time.Second,
			})
			defer func() { _ = actor.Close(context.Background()) }()

			ack, err := actor.SendCommand(context.Background(), &corev1.SendSessionCommandRequest{
				SessionId: rec.SessionID, ClientCmdId: "cmd-set-model",
				Command: &corev1.SendSessionCommandRequest_SetConfigOption{
					SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "model", Value: slashModel},
				},
			}, ClientIdentity{ID: "desk-slash", Kind: "desktop"})
			if err != nil || ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
				t.Fatalf("SetConfigOption failed: ack=%+v err=%v", ack, err)
			}

			got, err := store.GetSession(context.Background(), rec.SessionID)
			if err != nil {
				t.Fatalf("GetSession: %v", err)
			}
			if got.ModelProvider != tc.wantModelProvider || got.ModelID != tc.wantModelID {
				t.Fatalf("got (%q, %q), want (%q, %q)", got.ModelProvider, got.ModelID, tc.wantModelProvider, tc.wantModelID)
			}
		})
	}
}

// TestPoolContinuation_ResolveTargetCalibratesContextWindow 验证 pool_continuation.go 的
// resolveContinuationTarget 对所有引擎均经 ResolveEffectiveSpec 统一校准 ContextWindowTokens。
func TestPoolContinuation_ResolveTargetCalibratesContextWindow(t *testing.T) {
	cat := newCalibrationTestCatalog(t)
	cfgMgr := &stubCalibrationConfigMgr{
		models: &contracts.ModelsConfig{
			ModelCatalogBindings: []contracts.ModelCatalogBinding{{
				BindingID: "bnd_cont_codex", ScopeProviderID: "codex",
				ModelID: "grok-DeepSeekflash", CatalogRef: "xai/grok-4-fast",
			}},
		},
	}
	provider := &stubContinuationResolverProvider{
		mockConfigHarnessProvider: &mockConfigHarnessProvider{},
		target: &contracts.ResolvedContinuationTarget{
			ProviderID: "codex", HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelID: "grok-DeepSeekflash", ContextWindowTokens: 0, SupportsContinuation: true,
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store: newMemStore(), Config: cfgMgr, ModelCatalog: cat, Harnesses: provider,
		DaemonEpoch: "epoch-cont-cal", HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	resolved, err := pool.resolveContinuationTarget(context.Background(), contracts.SessionRecord{
		WorkspaceRoot: t.TempDir(), EffectiveCWD: t.TempDir(),
	}, &corev1.ContinuationTargetRef{
		ProviderId: "codex", HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX, ModelId: "grok-DeepSeekflash",
	})
	if err != nil {
		t.Fatalf("resolveContinuationTarget: %v", err)
	}
	if resolved.ContextWindowTokens != 2000000 || resolved.ModelID != "grok-DeepSeekflash" {
		t.Fatalf("unexpected calibrated target: %+v", resolved)
	}

	// 验证跨渠道切换到 Antigravity Google 模型时，目标上下文预算按 512K (524,288) 校准而非 1M。
	agyProvider := &stubContinuationResolverProvider{
		mockConfigHarnessProvider: &mockConfigHarnessProvider{},
		target: &contracts.ResolvedContinuationTarget{
			ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ModelID: "gemini-4-neon", ContextWindowTokens: 1048576, SupportsContinuation: true,
		},
	}
	agyPool := NewDaemonCorePool(CorePoolConfig{
		Store: newMemStore(), Config: &stubCalibrationConfigMgr{}, ModelCatalog: cat, Harnesses: agyProvider,
		DaemonEpoch: "epoch-cont-agy", HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = agyPool.Close(context.Background()) }()

	agyResolved, err := agyPool.resolveContinuationTarget(context.Background(), contracts.SessionRecord{
		WorkspaceRoot: t.TempDir(), EffectiveCWD: t.TempDir(),
	}, &corev1.ContinuationTargetRef{
		ProviderId: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ModelId: "gemini-4-neon",
	})
	if err != nil {
		t.Fatalf("resolveContinuationTarget(antigravity): %v", err)
	}
	if agyResolved.ContextWindowTokens != modelcatalog.AntigravityGoogleMaxContextWindow {
		t.Fatalf("expected antigravity gemini-4-neon continuation budget %d, got %+v", modelcatalog.AntigravityGoogleMaxContextWindow, agyResolved)
	}
}
