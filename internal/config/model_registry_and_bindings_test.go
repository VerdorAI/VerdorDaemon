package config

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testModelRegistryCatalogJSON = `{
	"deepseek": {"id": "deepseek", "models": {"deepseek-chat": {
		"id": "deepseek-chat", "name": "DeepSeek Chat", "tool_call": true,
		"modalities": {"input": ["text"], "output": ["text"]}, "limit": {"context": 131072, "output": 8192}
	}}},
	"xai": {"id": "xai", "models": {"grok-4-fast": {
		"id": "grok-4-fast", "name": "Grok 4 Fast", "reasoning": true,
		"modalities": {"input": ["text", "image"], "output": ["text"]}, "limit": {"context": 2000000, "output": 32768}
	}}}
}`

// TestModelCatalogBindingsCRUDValidationAndNoRebound 验证 models.json 顶层
// model_catalog_bindings 的读写、snake_case 校验、幂等更新与删除最后一条不回弹复活。
func TestModelCatalogBindingsCRUDValidationAndNoRebound(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()

	if err := os.WriteFile(mgr.Paths().ModelsFile, []byte(`{"providers":{},"model_catalog_bindings":[{"bindingId":"bnd_bad","model_id":"x"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Models(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase in model_catalog_bindings, got %v", err)
	}
	if err := os.WriteFile(mgr.Paths().ModelsFile, []byte(`{"custom_meta":"keep-me","providers":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.UpsertModelCatalogBinding(ctx, contracts.ModelCatalogBinding{ModelID: "   "}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty model_id, got %v", err)
	}
	if _, err := mgr.UpsertModelCatalogBinding(ctx, contracts.ModelCatalogBinding{ModelID: "m1", ContextWindow: 512}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for context_window < 1024, got %v", err)
	}

	created, err := mgr.UpsertModelCatalogBinding(ctx, contracts.ModelCatalogBinding{
		ScopeProviderID: "codex", AccountID: "default", ModelID: "grok-DeepSeekflash",
		CatalogRef: "deepseek/deepseek-chat", CachedContextWindow: 131072,
	})
	if err != nil || !strings.HasPrefix(created.BindingID, "bnd_") || len(created.BindingID) != 20 || created.AccountID != "" {
		t.Fatalf("unexpected created binding: (%+v, %v)", created, err)
	}

	updated, err := mgr.UpsertModelCatalogBinding(ctx, contracts.ModelCatalogBinding{
		ScopeProviderID: "codex", AccountID: "", ModelID: "grok-DeepSeekflash", ContextWindow: 262144,
	})
	if err != nil || updated.BindingID != created.BindingID || updated.ContextWindow != 262144 {
		t.Fatalf("expected idempotent update on binding_id=%q, got (%+v, %v)", created.BindingID, updated, err)
	}

	deleted, err := mgr.DeleteModelCatalogBinding(ctx, created.BindingID)
	if err != nil || !deleted {
		t.Fatalf("DeleteModelCatalogBinding = (%v, %v), want (true, nil)", deleted, err)
	}
	reloaded, err := mgr.Models(ctx)
	if err != nil || len(reloaded.ModelCatalogBindings) != 0 {
		t.Fatalf("binding rebounded after deleting last entry: (%+v, %v)", reloaded, err)
	}
	rawDisk, err := os.ReadFile(mgr.Paths().ModelsFile)
	if err != nil {
		t.Fatal(err)
	}
	var diskMap map[string]any
	if err := json.Unmarshal(rawDisk, &diskMap); err != nil {
		t.Fatal(err)
	}
	if _, exists := diskMap["model_catalog_bindings"]; exists || diskMap["custom_meta"] != "keep-me" {
		t.Fatalf("unexpected models.json after last delete: %s", string(rawDisk))
	}
}

// TestProviderProbeExtendedContextFieldsAndBoundsFilter 验证 OpenAI 兼容 /models 扩展上下文字段提取与越界过滤。
func TestProviderProbeExtendedContextFieldsAndBoundsFilter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[
			{"id":"m-ctx-len","context_length":131072,"max_output_tokens":8192},
			{"id":"m-ctx-win","context_window":200000,"max_completion_tokens":16384},
			{"id":"m-max-ctx","max_context_length":65536},
			{"id":"m-model-len","max_model_len":32768},
			{"id":"m-input-lim","input_token_limit":1048576},
			{"id":"m-overflow","context_length":999999999999},
			{"id":"m-too-small","context_length":512},
			{"id":"m-negative","context_length":-1024}
		]}`))
	}))
	t.Cleanup(srv.Close)

	res, err := FetchProviderModelsFromUpstream(context.Background(), "relay", contracts.ModelProviderConfig{
		BaseURL: srv.URL + "/v1", API: APIOpenAICompletions, AuthOptional: true,
	}, nil, nil)
	if err != nil || !res.OK {
		t.Fatalf("FetchProviderModelsFromUpstream failed: (%+v, %v)", res, err)
	}
	byID := make(map[string]*corev1.ModelDefinition, len(res.Models))
	for _, m := range res.Models {
		byID[m.GetId()] = m
	}

	wantValid := map[string][2]uint64{
		"m-ctx-len":   {131072, 8192},
		"m-ctx-win":   {200000, 16384},
		"m-max-ctx":   {65536, 0},
		"m-model-len": {32768, 0},
		"m-input-lim": {1048576, 0},
	}
	for id, want := range wantValid {
		got := byID[id]
		if got == nil || got.GetContextWindow() != want[0] || got.GetMaxTokens() != want[1] || got.GetMatchSource() != modelcatalog.MatchSourceUpstream {
			t.Fatalf("model %s = %+v, want ctx=%d out=%d source=%q", id, got, want[0], want[1], modelcatalog.MatchSourceUpstream)
		}
	}
	for _, badID := range []string{"m-overflow", "m-too-small", "m-negative"} {
		if got := byID[badID]; got == nil || got.GetContextWindow() != 0 || got.GetMatchSource() != "" {
			t.Fatalf("out-of-range model %s must be zeroed, got %+v", badID, got)
		}
	}
}

// TestCodexPatchModelContextWindowPreservesFormatAndClearsConflict 验证 Codex 原位写回/清除
// model_context_window 保真及保存后自动清理 models.json 冲突显式绑定。
func TestCodexPatchModelContextWindowPreservesFormatAndClearsConflict(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	codexDir := filepath.Join(home, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(codexDir, "config.toml")
	initialTOML := "# Keep top comment\nmodel_provider = \"relay\"\nmodel = \"grok-DeepSeekflash\"\n\n" +
		"[mcp_servers.demo]\ncommand = \"demo-mcp\"\n\n" +
		"[model_providers.relay]\nname = \"Relay\"\nbase_url = \"https://relay.example.invalid/v1\"\n" +
		"wire_api = \"responses\"\nrequires_openai_auth = false\nexperimental_bearer_token = \"sk-keep-write-only-1234\"\n\n" +
		"[profiles.reasoner]\n# Keep profile comment\nmodel_provider = \"relay\"\nmodel = \"custom-reasoner\"\n"
	if err := os.WriteFile(cfgPath, []byte(initialTOML), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelCatalogBinding(ctx, contracts.ModelCatalogBinding{
		ScopeProviderID: "codex", ModelID: "grok-DeepSeekflash", ContextWindow: 65536,
	}); err != nil {
		t.Fatal(err)
	}

	handler := NewConfigServiceHandler(mgr, nil)
	var noticeCount atomic.Int32
	handler.WithOnConfigMutated(func() { noticeCount.Add(1) })

	if _, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{
		ProviderId: "codex", AccountId: "default", DefaultModel: "grok-DeepSeekflash",
		Models: []*corev1.HarnessThirdPartyModelEntry{{ModelId: "grok-DeepSeekflash", IsDefault: true, ContextWindow: 500}},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for out-of-range context_window, got %v", err)
	}

	saveResp, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{
		ProviderId: "codex", AccountId: "default", ActiveProviderId: "relay", DefaultModel: "grok-DeepSeekflash",
		Providers: []*corev1.HarnessThirdPartyProviderEntry{{Id: "relay", DisplayName: "Relay", BaseUrl: "https://relay.example.invalid/v1", WireApi: "responses"}},
		Models: []*corev1.HarnessThirdPartyModelEntry{
			{ModelId: "grok-DeepSeekflash", ProviderId: "relay", IsDefault: true, ContextWindow: 131072},
			{ModelId: "custom-reasoner", ProviderId: "relay", ProfileName: "reasoner", ContextWindow: 262144},
			{ModelId: "custom-fast", ProviderId: "relay", ContextWindow: 65536},
		},
	})
	if err != nil || noticeCount.Load() == 0 {
		t.Fatalf("SaveHarnessThirdPartyModels failed or missed notice: err=%v notices=%d", err, noticeCount.Load())
	}

	byID := make(map[string]*corev1.HarnessThirdPartyModelEntry)
	for _, m := range saveResp.GetConfig().GetModels() {
		byID[m.GetModelId()] = m
	}
	if byID["grok-DeepSeekflash"].GetContextWindow() != 131072 || byID["grok-DeepSeekflash"].GetEffectiveContextWindow() != 131072 || byID["grok-DeepSeekflash"].GetMatchSource() != modelcatalog.MatchSourceNativeCodex {
		t.Fatalf("unexpected default codex model enrichment: %+v", byID["grok-DeepSeekflash"])
	}
	if byID["custom-reasoner"].GetContextWindow() != 262144 || byID["custom-fast"].GetContextWindow() != 65536 {
		t.Fatalf("unexpected profile context windows: reasoner=%+v fast=%+v", byID["custom-reasoner"], byID["custom-fast"])
	}

	afterTOML, _ := os.ReadFile(cfgPath)
	for _, keep := range []string{"# Keep top comment", "# Keep profile comment", "[mcp_servers.demo]", "sk-keep-write-only-1234", "model_context_window = 131072", "model_context_window = 262144", "model_context_window = 65536"} {
		if !strings.Contains(string(afterTOML), keep) {
			t.Fatalf("patched config.toml missing %q:\n%s", keep, string(afterTOML))
		}
	}
	if modelsCfg, _ := mgr.Models(ctx); len(modelsCfg.ModelCatalogBindings) != 0 {
		t.Fatalf("expected conflicting explicit codex binding cleared, got %+v", modelsCfg.ModelCatalogBindings)
	}

	if _, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{
		ProviderId: "codex", AccountId: "default", ActiveProviderId: "relay", DefaultModel: "grok-DeepSeekflash",
		Providers: []*corev1.HarnessThirdPartyProviderEntry{{Id: "relay", BaseUrl: "https://relay.example.invalid/v1", WireApi: "responses"}},
		Models: []*corev1.HarnessThirdPartyModelEntry{
			{ModelId: "grok-DeepSeekflash", ProviderId: "relay", IsDefault: true, ContextWindow: 0},
			{ModelId: "custom-reasoner", ProviderId: "relay", ProfileName: "reasoner", ContextWindow: 0},
		},
	}); err != nil {
		t.Fatalf("clear context_window save failed: %v", err)
	}
	if clearedTOML, _ := os.ReadFile(cfgPath); strings.Contains(string(clearedTOML), "model_context_window") {
		t.Fatalf("expected model_context_window cleared, got:\n%s", string(clearedTOML))
	}
}

// TestPiReadOnlyModelsParsingSymlinkGuardAndRPC 验证 Pi camelCase models.json 只读解析、
// incidents/0007 软链拦截与 GetHarnessThirdPartyModels("pi") 富化行为。
func TestPiReadOnlyModelsParsingSymlinkGuardAndRPC(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatal(err)
	}
	piAgentDir := filepath.Join(home, ".pi", "agent")
	if err := os.MkdirAll(piAgentDir, 0o700); err != nil {
		t.Fatal(err)
	}
	piRaw := `{"providers":{"my-relay":{"baseUrl":"https://pi-relay.example.invalid/v1","api":"openai-completions","apiKey":"sk-pi-secret-token-9999","models":[{"id":"grok-DeepSeekflash","name":"Grok DS Flash"},{"id":"native-256k","name":"Native 256K","contextWindow":262144,"maxTokens":16384}]}}}`
	piPath := filepath.Join(piAgentDir, "models.json")
	if err := os.WriteFile(piPath, []byte(piRaw), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	handler := NewConfigServiceHandler(mgr, nil).WithModelCatalog(newTestModelCatalog(t, testModelRegistryCatalogJSON))

	getResp, err := handler.GetHarnessThirdPartyModels(ctx, &corev1.GetHarnessThirdPartyModelsRequest{ProviderId: "pi"})
	if err != nil {
		t.Fatalf("GetHarnessThirdPartyModels(pi): %v", err)
	}
	cfg := getResp.GetConfig()
	if !cfg.GetSupported() || !cfg.GetReadOnly() || !cfg.GetConfigExists() {
		t.Fatalf("expected pi supported+read_only+exists, got %+v", cfg)
	}
	if len(cfg.GetProviders()) != 1 || cfg.GetProviders()[0].GetInlineToken() != "" || strings.Contains(cfg.GetProviders()[0].GetInlineTokenHint(), "sk-pi-secret-token-9999") {
		t.Fatalf("pi apiKey must be strictly redacted: %+v", cfg.GetProviders())
	}
	byID := make(map[string]*corev1.HarnessThirdPartyModelEntry)
	for _, m := range cfg.GetModels() {
		byID[m.GetModelId()] = m
	}
	if byID["native-256k"].GetEffectiveContextWindow() != 262144 || byID["native-256k"].GetMatchSource() != modelcatalog.MatchSourceNativePi || byID["grok-DeepSeekflash"].GetEffectiveContextWindow() != 0 {
		t.Fatalf("unexpected pi enriched models: native=%+v unmatched=%+v", byID["native-256k"], byID["grok-DeepSeekflash"])
	}
	if cw, src := handler.LookupNativeModelContext("pi", "", "my-relay/native-256k"); cw != 262144 || src != modelcatalog.MatchSourceNativePi {
		t.Fatalf("LookupNativeModelContext(pi composite) = (%d, %q), want (262144, native_pi)", cw, src)
	}
	if _, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{ProviderId: "pi"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented when saving read-only pi config, got %v", err)
	}
	if afterRaw, _ := os.ReadFile(piPath); string(afterRaw) != piRaw {
		t.Fatalf("pi models.json must remain byte-for-byte untouched")
	}

	outside := filepath.Join(t.TempDir(), "escape.json")
	_ = os.WriteFile(outside, []byte(piRaw), 0o600)
	_ = os.Remove(piPath)
	if err := os.Symlink(outside, piPath); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadPiNativeModelConfig(home); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for symlinked pi models.json, got %v", err)
	}
}

// TestUpsertModelProviderAntiSolidificationAndNewRPCsWithOfflineFallback 验证防富化固化、
// 4 个新 RPC（Search/Overview/UpsertBinding/DeleteBinding）及清空目录离线快照兜底。
func TestUpsertModelProviderAntiSolidificationAndNewRPCsWithOfflineFallback(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()
	handler := NewConfigServiceHandler(mgr, nil).WithModelCatalog(newTestModelCatalog(t, testModelRegistryCatalogJSON))

	var notices atomic.Int32
	handler.WithOnConfigMutated(func() { notices.Add(1) })

	if _, err := handler.UpsertModelProvider(ctx, &corev1.UpsertModelProviderRequest{
		ProviderId: "relay", BaseUrl: "https://relay.example.invalid/v1", Api: APIOpenAICompletions,
		Models: []*corev1.ModelDefinition{
			{Id: "deepseek-chat", Name: "DS Auto", ContextWindow: 131072, MatchSource: modelcatalog.MatchSourceCatalogAuto},
			{Id: "grok-DeepSeekflash", Name: "DS Ref", ContextWindow: 131072, CatalogRef: "deepseek/deepseek-chat", MatchSource: modelcatalog.MatchSourceCatalogRef},
			{Id: "manual-explicit", Name: "Explicit 64K", ContextWindow: 65536, MatchSource: modelcatalog.MatchSourceExplicit},
		},
	}); err != nil {
		t.Fatalf("UpsertModelProvider: %v", err)
	}
	diskModels, err := mgr.Models(ctx)
	if err != nil {
		t.Fatal(err)
	}
	diskByID := make(map[string]contracts.ModelEntryConfig)
	for _, m := range diskModels.Providers["relay"].Models {
		diskByID[m.ID] = m
	}
	if diskByID["deepseek-chat"].ContextWindow != 0 || diskByID["manual-explicit"].ContextWindow != 65536 {
		t.Fatalf("unexpected anti-solidification result: auto=%+v explicit=%+v", diskByID["deepseek-chat"], diskByID["manual-explicit"])
	}
	if r := diskByID["grok-DeepSeekflash"]; r.ContextWindow != 0 || r.CatalogRef != "deepseek/deepseek-chat" || r.CachedContextWindow != 131072 {
		t.Fatalf("catalog_ref must persist ref+snapshot with ContextWindow=0: %+v", r)
	}

	searchResp, err := handler.SearchModelCatalog(ctx, &corev1.SearchModelCatalogRequest{HintModelId: "grok-DeepSeekflash", Limit: 10})
	if err != nil || !searchResp.GetCatalogReady() || len(searchResp.GetRecommended()) < 2 {
		t.Fatalf("unexpected SearchModelCatalog response: (%+v, %v)", searchResp, err)
	}

	beforeNotices := notices.Load()
	bindResp, err := handler.UpsertModelCatalogBinding(ctx, &corev1.UpsertModelCatalogBindingRequest{
		Binding: &corev1.ModelCatalogBinding{ScopeProviderId: "codex", ModelId: "grok-DeepSeekflash", CatalogRef: "deepseek/deepseek-chat"},
	})
	if err != nil {
		t.Fatalf("UpsertModelCatalogBinding: %v", err)
	}
	b := bindResp.GetBinding()
	if b.GetBindingId() == "" || b.GetCachedContextWindow() != 131072 || b.GetCachedMaxTokens() != 8192 || b.GetCachedDisplayName() != "DeepSeek Chat" || notices.Load() <= beforeNotices {
		t.Fatalf("expected auto-populated offline snapshot and notice, got %+v", b)
	}

	offlineCat := modelcatalog.New(modelcatalog.Options{StateDir: t.TempDir(), DisableAutoFetch: true})
	t.Cleanup(offlineCat.Close)
	offlineHandler := NewConfigServiceHandler(mgr, nil).WithModelCatalog(offlineCat)

	resolved, err := offlineHandler.ResolveModelMetadata(ctx, &corev1.ResolveModelMetadataRequest{
		Queries: []*corev1.ModelMetadataQuery{{ProviderId: "codex", ModelId: "grok-DeepSeekflash"}},
	})
	if err != nil || len(resolved.GetResults()) != 1 {
		t.Fatalf("offline ResolveModelMetadata failed: (%+v, %v)", resolved, err)
	}
	if r0 := resolved.GetResults()[0]; !r0.GetMatched() || r0.GetMatchSource() != modelcatalog.MatchSourceCatalogRefCached || r0.GetModel().GetContextWindow() != 131072 {
		t.Fatalf("expected offline catalog_ref_cached fallback 131072, got %+v", r0)
	}

	beforeNotices = notices.Load()
	delResp, err := handler.DeleteModelCatalogBinding(ctx, &corev1.DeleteModelCatalogBindingRequest{BindingId: b.GetBindingId()})
	if err != nil || !delResp.GetDeleted() || notices.Load() <= beforeNotices {
		t.Fatalf("DeleteModelCatalogBinding failed: (%+v, %v), notices=%d", delResp, err, notices.Load())
	}
}
