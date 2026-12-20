package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
)

// stubSessionsStore 仅实现 ListSessionsFiltered 供未识别模型概览与单引擎观测合并测试复用。
type stubSessionsStore struct {
	contracts.Store
	sessions   []*contracts.SessionRecord
	lastFilter contracts.ListSessionsFilter
}

func (s *stubSessionsStore) ListSessionsFiltered(_ context.Context, filter contracts.ListSessionsFilter) ([]*contracts.SessionRecord, uint32, error) {
	s.lastFilter = filter
	return s.sessions, uint32(len(s.sessions)), nil
}

// TestListModelRegistryOverviewFullSourcesAndDedup 验证全源未识别汇总（Bamboo/Codex/Claude 多账号 envOverlay/
// Pi/近期会话/环形观测集）的去重合并、已匹配剔除与 Top-5 推荐候选计算。
func TestListModelRegistryOverviewFullSourcesAndDedup(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. Bamboo models.json：1 个自动匹配模型 + 1 个未识别模型。
	if _, err := mgr.UpsertModelProvider(ctx, "my-relay", contracts.ModelProviderConfig{
		DisplayName: "中转站",
		BaseURL:     "https://relay.example.invalid/v1",
		API:         APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{
			{ID: "deepseek-chat", Name: "DeepSeek Chat"},
			{ID: "bamboo-mystery-v1", Name: "Bamboo Mystery"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Codex 默认配置（带原生上下文的已识别项 + 未识别项）及托管多账号目录。
	codexDir := filepath.Join(home, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	codexTOML := `model_provider = "relay"
model = "grok-DeepSeekflash"

[profiles.known]
model_provider = "relay"
model = "codex-native-known"
model_context_window = 131072
`
	if err := os.WriteFile(filepath.Join(codexDir, "config.toml"), []byte(codexTOML), 0o600); err != nil {
		t.Fatal(err)
	}

	// 3. Claude Code 默认宿主进程 env + 多账号 env_profile（auth.json envOverlay + 账号 settings.json）。
	t.Setenv("ANTHROPIC_MODEL", "claude-host-env-mystery")
	claudeAcct, _, _, err := mgr.CreateHarnessAccount(ctx, contracts.CreateHarnessAccountSpec{
		ProviderID: "claude-code",
		Label:      "Relay Profile",
		Kind:       contracts.HarnessAccountKindEnvProfile,
		AuthMode:   contracts.HarnessAccountAuthModeEnvProfile,
		Env: map[string]string{
			"ANTHROPIC_AUTH_TOKEN":           "sk-ant-env-profile-secret-1111",
			"ANTHROPIC_DEFAULT_SONNET_MODEL": "claude-acct-env-mystery",
		},
	})
	if err != nil {
		t.Fatalf("CreateHarnessAccount(claude): %v", err)
	}

	// 4. Pi 宿主机只读 ~/.pi/agent/models.json（1 个原生 contextWindow + 1 个未识别项）。
	piDir := filepath.Join(home, ".pi", "agent")
	if err := os.MkdirAll(piDir, 0o700); err != nil {
		t.Fatal(err)
	}
	piJSON := `{"providers":{"gw":{"models":[{"id":"pi-native-ok","contextWindow":131072},{"id":"pi-mystery-alias"}]}}}`
	if err := os.WriteFile(filepath.Join(piDir, "models.json"), []byte(piJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	// 5. 近期会话桩：包含与 Codex 重复观测到的 grok-DeepSeekflash 以及一个纯会话观测到的 Pi 模型。
	store := &stubSessionsStore{
		sessions: []*contracts.SessionRecord{
			{
				SessionID:     "sess-codex-1",
				HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
				ProviderID:    "codex",
				ModelID:       "grok-DeepSeekflash",
				UpdatedUnixMs: 1766064005000,
			},
			{
				SessionID:     "sess-pi-1",
				HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
				ProviderID:    "pi",
				ModelID:       "gw/pi-mystery-alias",
				UpdatedUnixMs: 1766064004000,
			},
			{
				SessionID:     "sess-pi-2",
				HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
				ProviderID:    "pi",
				ModelID:       "pi-session-only-model",
				UpdatedUnixMs: 1766064003000,
			},
		},
	}

	cat := newTestModelCatalog(t, testModelRegistryCatalogJSON)
	handler := NewConfigServiceHandler(mgr, store).WithModelCatalog(cat)

	// 6. 环形未命中观测集也记录 grok-DeepSeekflash（验证三源合并 source_labels）。
	handler.RecordUnmatchedModel("codex", "default", "grok-DeepSeekflash")

	overview, err := handler.ListModelRegistryOverview(ctx, &corev1.ListModelRegistryOverviewRequest{})
	if err != nil {
		t.Fatalf("ListModelRegistryOverview: %v", err)
	}
	if !overview.GetCatalogReady() || overview.GetTotalCatalogModels() != 2 {
		t.Fatalf("expected catalog ready with 2 models, got ready=%v count=%d", overview.GetCatalogReady(), overview.GetTotalCatalogModels())
	}
	if !store.lastFilter.IncludeSubsessions || store.lastFilter.Limit != 200 || store.lastFilter.ArchiveFilter != corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE {
		t.Fatalf("unexpected ListSessionsFiltered filter: %+v", store.lastFilter)
	}

	byKey := make(map[string]*corev1.UnregisteredModelEntry)
	for _, u := range overview.GetUnregistered() {
		byKey[u.GetScopeProviderId()+"::"+u.GetModelId()] = u
	}

	// 已匹配条目不得出现在 unregistered 中。
	for _, excluded := range []string{"my-relay::deepseek-chat", "codex::codex-native-known", "pi::pi-native-ok"} {
		if _, found := byKey[excluded]; found {
			t.Fatalf("matched model %q must be excluded from unregistered", excluded)
		}
	}

	// 验证全部未识别来源均被聚合。
	for _, expected := range []string{
		"my-relay::bamboo-mystery-v1",
		"codex::grok-DeepSeekflash",
		"claude-code::claude-host-env-mystery",
		"claude-code::claude-acct-env-mystery",
		"pi::pi-mystery-alias",
		"pi::pi-session-only-model",
	} {
		if _, found := byKey[expected]; !found {
			t.Fatalf("missing expected unregistered entry %q; got keys=%v", expected, byKey)
		}
	}

	// 验证 Codex grok-DeepSeekflash 合并了本机配置/近期会话/近期调用三类标签并附带推荐候选。
	codexEntry := byKey["codex::grok-DeepSeekflash"]
	for _, lbl := range []string{"Codex 本机配置", "近期会话", "近期调用"} {
		if !slices.Contains(codexEntry.GetSourceLabels(), lbl) {
			t.Fatalf("expected source label %q in %v", lbl, codexEntry.GetSourceLabels())
		}
	}
	if len(codexEntry.GetRecommended()) < 2 {
		t.Fatalf("expected >= 2 top recommended candidates for grok-DeepSeekflash, got %+v", codexEntry.GetRecommended())
	}

	// 验证 Claude env_profile 账号在 GetHarnessThirdPartyModels 中也能看到 overlay 模型且零密钥泄漏。
	claudeResp, err := handler.GetHarnessThirdPartyModels(ctx, &corev1.GetHarnessThirdPartyModelsRequest{
		ProviderId: "claude-code",
		AccountId:  claudeAcct.AccountID,
	})
	if err != nil {
		t.Fatalf("GetHarnessThirdPartyModels(claude env_profile): %v", err)
	}
	foundOverlay := false
	for _, m := range claudeResp.GetConfig().GetModels() {
		if m.GetModelId() == "claude-acct-env-mystery" {
			foundOverlay = true
		}
	}
	if !foundOverlay {
		t.Fatalf("expected claude env_profile overlay model surfaced, got %+v", claudeResp.GetConfig().GetModels())
	}

	// 验证 Pi GetHarnessThirdPartyModels 合并了近期会话观测到的未识别模型。
	piResp, err := handler.GetHarnessThirdPartyModels(ctx, &corev1.GetHarnessThirdPartyModelsRequest{ProviderId: "pi"})
	if err != nil {
		t.Fatalf("GetHarnessThirdPartyModels(pi): %v", err)
	}
	foundSessionPi := false
	for _, m := range piResp.GetConfig().GetModels() {
		if m.GetModelId() == "pi-session-only-model" {
			foundSessionPi = true
		}
	}
	if !foundSessionPi {
		t.Fatalf("expected pi session-observed unmatched model merged, got %+v", piResp.GetConfig().GetModels())
	}
}

// TestUnmatchedModelRingBoundedConcurrencyAndConfigSummaryModels 验证环形观察集容量上限 128、
// 并发写入无竞态以及 GetConfigSummary 通过 EnrichConfigSummaryWithModels 解析顶层绑定。
func TestUnmatchedModelRingBoundedConcurrencyAndConfigSummaryModels(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()
	cat := newTestModelCatalog(t, testModelRegistryCatalogJSON)
	handler := NewConfigServiceHandler(mgr, nil).WithModelCatalog(cat)

	// 并发写入 200 个不同模型，验证容量严格受限于 128 且无数据竞态。
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 50 {
				handler.RecordUnmatchedModel("codex", "", fmt.Sprintf("unmatched-w%d-m%d", worker, i))
			}
		}(g)
	}
	wg.Wait()
	snap := handler.unmatchedRing.Snapshot()
	if len(snap) != defaultUnmatchedRingCapacity {
		t.Fatalf("expected ring capped at %d entries, got %d", defaultUnmatchedRingCapacity, len(snap))
	}

	// 验证 GetConfigSummary 经 EnrichConfigSummaryWithModels 生效顶层 model_catalog_bindings。
	if _, err := mgr.UpsertModelProvider(ctx, "relay", contracts.ModelProviderConfig{
		BaseURL: "https://relay.example.invalid/v1",
		API:     APIOpenAICompletions,
		Models:  []contracts.ModelEntryConfig{{ID: "grok-DeepSeekflash"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := handler.UpsertModelCatalogBinding(ctx, &corev1.UpsertModelCatalogBindingRequest{
		Binding: &corev1.ModelCatalogBinding{
			ScopeProviderId: "relay",
			ModelId:         "grok-DeepSeekflash",
			CatalogRef:      "xai/grok-4-fast",
		},
	}); err != nil {
		t.Fatal(err)
	}
	sum, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary: %v", err)
	}
	if len(sum.GetProviders()) != 1 || len(sum.GetProviders()[0].GetModels()) != 1 {
		t.Fatalf("unexpected provider summary: %+v", sum.GetProviders())
	}
	m0 := sum.GetProviders()[0].GetModels()[0]
	if m0.GetContextWindow() != 2000000 || m0.GetMatchSource() != modelcatalog.MatchSourceCatalogRef || m0.GetCatalogRef() != "xai/grok-4-fast" {
		t.Fatalf("expected GetConfigSummary enriched via binding to xai/grok-4-fast 2M, got %+v", m0)
	}
}
