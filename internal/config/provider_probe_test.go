package config

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
)

func newTestModelCatalog(t *testing.T, body string) *modelcatalog.Catalog {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	cat := modelcatalog.New(modelcatalog.Options{
		StateDir:         t.TempDir(),
		EndpointURL:      srv.URL,
		DisableAutoFetch: true,
	})
	t.Cleanup(cat.Close)

	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("catalog refresh failed: %v", err)
	}
	return cat
}

func TestFormatAPIKeyHintRedaction(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"env_var", "${OPENAI_API_KEY}", "${OPENAI_API_KEY}"},
		{"short_key", "sk-short", "••••"},
		{"len_11", "12345678901", "••••"},
		{"len_12", "sk-123456789", "sk-••••6789"},
		{"standard_openai", "sk-proj-abcdef12345678904f2a", "sk-••••4f2a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := FormatAPIKeyHint(tc.in); got != tc.want {
				t.Fatalf("FormatAPIKeyHint(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestConfigHandler_ProtocolFetchModelsAndDraftProbeZeroPersistence(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()

	const catalogBody = `{
		"openai": {
			"id": "openai",
			"models": {
				"gpt-4.1-mini": {
					"id": "gpt-4.1-mini",
					"name": "GPT-4.1 mini",
					"attachment": true,
					"reasoning": false,
					"tool_call": true,
					"modalities": { "input": ["text", "image"], "output": ["text"] },
					"limit": { "context": 1047576, "output": 32768 }
				}
			}
		},
		"anthropic": {
			"id": "anthropic",
			"models": {
				"claude-sonnet-4-6": {
					"id": "claude-sonnet-4-6",
					"name": "Claude Sonnet 4.6",
					"attachment": true,
					"reasoning": true,
					"reasoning_options": [{ "type": "effort", "values": ["low", "medium", "high"] }],
					"tool_call": true,
					"structured_output": true,
					"modalities": { "input": ["text", "image"], "output": ["text"] },
					"limit": { "context": 1000000, "output": 64000 }
				}
			}
		},
		"google": {
			"id": "google",
			"models": {
				"gemini-2.5-flash": {
					"id": "gemini-2.5-flash",
					"name": "Gemini 2.5 Flash",
					"attachment": true,
					"reasoning": true,
					"modalities": { "input": ["text", "image"], "output": ["text"] },
					"limit": { "context": 1048576, "output": 65536 }
				}
			}
		}
	}`
	cat := newTestModelCatalog(t, catalogBody)
	handler := NewConfigServiceHandler(mgr, nil).WithModelCatalog(cat)

	// 1. OpenAI protocol draft fetch (ephemeral key must not persist to disk).
	const openaiSecret = "sk-ephemeral-openai-9999"
	openaiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+openaiSecret {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"gpt-4.1-mini"}]}`))
	}))
	t.Cleanup(openaiSrv.Close)

	fetchOpenAI, err := handler.FetchProviderModels(ctx, &corev1.FetchProviderModelsRequest{
		BaseUrl:         openaiSrv.URL + "/v1",
		Api:             APIOpenAICompletions,
		EphemeralApiKey: openaiSecret,
	})
	if err != nil || !fetchOpenAI.GetOk() || !fetchOpenAI.GetSupportsModelListing() {
		t.Fatalf("FetchProviderModels OpenAI failed: (%+v, %v)", fetchOpenAI, err)
	}
	if len(fetchOpenAI.GetModels()) != 1 || fetchOpenAI.GetModels()[0].GetContextWindow() != 1047576 {
		t.Fatalf("expected enriched gpt-4.1-mini model, got %+v", fetchOpenAI.GetModels())
	}
	// Ensure ephemeral key was never persisted.
	if _, statErr := os.Stat(mgr.Paths().AuthFile); !os.IsNotExist(statErr) {
		t.Fatalf("ephemeral draft probe must not write auth.json, statErr=%v", statErr)
	}

	// 2. Anthropic protocol requires x-api-key + anthropic-version.
	const anthSecret = "sk-ant-ephemeral-8888"
	anthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("x-api-key") != anthSecret || r.Header.Get("anthropic-version") == "" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-4-6","display_name":"Claude Sonnet 4.6"}]}`))
	}))
	t.Cleanup(anthSrv.Close)

	fetchAnth, err := handler.FetchProviderModels(ctx, &corev1.FetchProviderModelsRequest{
		BaseUrl:         anthSrv.URL,
		Api:             APIAnthropicMessages,
		EphemeralApiKey: anthSecret,
	})
	if err != nil || !fetchAnth.GetOk() || len(fetchAnth.GetModels()) != 1 {
		t.Fatalf("FetchProviderModels Anthropic failed: (%+v, %v)", fetchAnth, err)
	}
	if !fetchAnth.GetModels()[0].GetReasoning() || fetchAnth.GetModels()[0].GetContextWindow() != 1000000 {
		t.Fatalf("expected enriched Claude model, got %+v", fetchAnth.GetModels()[0])
	}

	// 3. Google Gemini protocol must send x-goog-api-key header and NEVER query param.
	const geminiSecret = "AIzaSy-ephemeral-7777"
	geminiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			t.Errorf("Gemini request must never include query params, got %q", r.URL.RawQuery)
		}
		if r.URL.Path != "/v1beta/models" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("x-goog-api-key") != geminiSecret {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"models":[
			{"name":"models/gemini-2.5-flash","displayName":"Gemini 2.5 Flash","inputTokenLimit":1048576,"outputTokenLimit":65536,"supportedGenerationMethods":["generateContent","countTokens"]},
			{"name":"models/text-embedding-004","displayName":"Embedding","supportedGenerationMethods":["embedContent"]}
		]}`))
	}))
	t.Cleanup(geminiSrv.Close)

	fetchGemini, err := handler.FetchProviderModels(ctx, &corev1.FetchProviderModelsRequest{
		BaseUrl:         geminiSrv.URL + "/v1beta",
		Api:             APIGoogleGenerativeAI,
		EphemeralApiKey: geminiSecret,
	})
	if err != nil || !fetchGemini.GetOk() || len(fetchGemini.GetModels()) != 1 {
		t.Fatalf("FetchProviderModels Gemini failed: (%+v, %v)", fetchGemini, err)
	}
	if fetchGemini.GetModels()[0].GetId() != "gemini-2.5-flash" {
		t.Fatalf("expected filtered gemini-2.5-flash, got %+v", fetchGemini.GetModels()[0])
	}

	// 4. Upstream 404 reports supports_model_listing=false cleanly.
	notFoundSrv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(notFoundSrv.Close)
	fetch404, err := handler.FetchProviderModels(ctx, &corev1.FetchProviderModelsRequest{
		BaseUrl:      notFoundSrv.URL + "/v1",
		Api:          APIOpenAICompletions,
		AuthOptional: true,
	})
	if err != nil || fetch404.GetOk() || fetch404.GetSupportsModelListing() {
		t.Fatalf("expected supports_model_listing=false on 404, got (%+v, %v)", fetch404, err)
	}

	// 5. Invalid credentials return ok=false without leaking secret.
	badTest, err := handler.TestProviderConnection(ctx, &corev1.TestProviderConnectionRequest{
		BaseUrl:         openaiSrv.URL + "/v1",
		Api:             APIOpenAICompletions,
		EphemeralApiKey: "sk-wrong-secret-0000",
	})
	if err != nil || badTest.GetOk() {
		t.Fatalf("expected auth failure on wrong key, got (%+v, %v)", badTest, err)
	}
	if strings.Contains(badTest.GetMessage(), "sk-wrong-secret-0000") {
		t.Fatalf("error message leaked secret: %q", badTest.GetMessage())
	}
}

func TestConfigHandler_DeleteProviderClearsReferencesAndNotifiesHook(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()

	var mutatedCount atomic.Int32
	handler := NewConfigServiceHandler(mgr, nil).WithOnConfigMutated(func() {
		mutatedCount.Add(1)
	})

	presetsResp, err := handler.ListProviderPresets(ctx, &corev1.ListProviderPresetsRequest{})
	if err != nil || len(presetsResp.GetPresets()) < 8 {
		t.Fatalf("ListProviderPresets failed: (%+v, %v)", presetsResp, err)
	}

	authResp, err := handler.SetProviderAuth(ctx, &corev1.SetProviderAuthRequest{
		ProviderId: "openai",
		Auth: &corev1.SetProviderAuthRequest_ApiKey{
			ApiKey: &corev1.ApiKeyAuthInput{ApiKey: "sk-proj-secret-value-4f2a"},
		},
	})
	if err != nil || authResp.GetAuthHint() != "sk-••••4f2a" {
		t.Fatalf("SetProviderAuth unexpected response: (%+v, %v)", authResp, err)
	}

	upsertResp, err := handler.UpsertModelProvider(ctx, &corev1.UpsertModelProviderRequest{
		ProviderId:  "openai",
		DisplayName: "OpenAI 主账号",
		PresetId:    "openai",
		BaseUrl:     "https://api.openai.com/v1",
		Api:         APIOpenAIResponses,
		Headers:     map[string]string{"X-Org-ID": "secret-org"},
		Models: []*corev1.ModelDefinition{
			{Id: "gpt-4.1", Name: "GPT-4.1"},
			{Id: "gpt-4.1-mini", Name: "GPT-4.1 mini"},
		},
	})
	if err != nil {
		t.Fatalf("UpsertModelProvider failed: %v", err)
	}
	if upsertResp.GetProvider().GetAuthHint() != "sk-••••4f2a" || upsertResp.GetProvider().GetDisplayName() != "OpenAI 主账号" {
		t.Fatalf("unexpected provider summary: %+v", upsertResp.GetProvider())
	}
	if len(upsertResp.GetProvider().GetCustomHeaderKeys()) != 1 || upsertResp.GetProvider().GetCustomHeaderKeys()[0] != "X-Org-ID" {
		t.Fatalf("expected custom_header_keys=[X-Org-ID], got %v", upsertResp.GetProvider().GetCustomHeaderKeys())
	}

	defProv := "openai"
	defModel := "gpt-4.1"
	_, err = handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DefaultProvider: &defProv,
		DefaultModel:    &defModel,
		BambooCapabilities: &corev1.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderId:    "openai",
			ModelId:       "gpt-4.1-mini",
			ThinkingLevel: "off",
			Features:      map[string]bool{"auto_title": true, "auto_tag": true},
		},
	})
	if err != nil {
		t.Fatalf("UpdateSettings failed: %v", err)
	}

	sum, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary failed: %v", err)
	}
	if !sum.GetBambooCapabilities().GetEnabled() || sum.GetBambooCapabilities().GetModelId() != "gpt-4.1-mini" {
		t.Fatalf("unexpected bamboo capabilities in summary: %+v", sum.GetBambooCapabilities())
	}

	delResp, err := handler.DeleteModelProvider(ctx, &corev1.DeleteModelProviderRequest{
		ProviderId: "openai",
		DeleteAuth: true,
	})
	if err != nil {
		t.Fatalf("DeleteModelProvider failed: %v", err)
	}
	if !delResp.GetDeleted() || !delResp.GetAuthDeleted() || !delResp.GetClearedDefaultChatModel() || !delResp.GetClearedCapabilityModel() {
		t.Fatalf("unexpected delete response: %+v", delResp)
	}

	afterSum, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary after delete failed: %v", err)
	}
	if len(afterSum.GetProviders()) != 0 || afterSum.GetDefaultProvider() != "" || afterSum.GetBambooCapabilities().GetProviderId() != "" {
		t.Fatalf("expected cleared references after delete, got %+v", afterSum)
	}
	if mutatedCount.Load() < 4 {
		t.Fatalf("expected onConfigMutated hook invoked >= 4 times, got %d", mutatedCount.Load())
	}
}

func TestConfigHandler_ResolveModelMetadataPriority(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()

	const apiPayload = `{
		"anthropic": {
			"id": "anthropic",
			"models": {
				"claude-sonnet-4-6": {
					"id": "claude-sonnet-4-6",
					"name": "Claude Sonnet 4.6",
					"attachment": true,
					"reasoning": true,
					"reasoning_options": [{ "type": "effort", "values": ["low", "medium", "high"] }],
					"modalities": { "input": ["text", "image"], "output": ["text"] },
					"limit": { "context": 1000000, "output": 64000 }
				}
			}
		},
		"google": {
			"id": "google",
			"models": {
				"gemini-2.5-pro": {
					"id": "gemini-2.5-pro",
					"name": "Gemini 2.5 Pro",
					"attachment": true,
					"reasoning": true,
					"modalities": { "input": ["text", "image"], "output": ["text"] },
					"limit": { "context": 1048576, "output": 65536 }
				}
			}
		}
	}`
	cat := newTestModelCatalog(t, apiPayload)
	if _, err := mgr.UpsertModelProvider(ctx, "anthropic", contracts.ModelProviderConfig{
		BaseURL: "https://api.anthropic.com",
		API:     APIAnthropicMessages,
		Models: []contracts.ModelEntryConfig{
			{ID: "claude-sonnet-4-6", Name: "Local Claude 512k", ContextWindow: 512000},
		},
	}); err != nil {
		t.Fatalf("UpsertModelProvider failed: %v", err)
	}

	handler := NewConfigServiceHandler(mgr, nil).WithModelCatalog(cat)
	resp, err := handler.ResolveModelMetadata(ctx, &corev1.ResolveModelMetadataRequest{
		Queries: []*corev1.ModelMetadataQuery{
			{ProviderId: "anthropic", ModelId: "claude-sonnet-4-6"},
			{ProviderId: "codex", ModelId: "gemini-2.5-pro"},
			{ProviderId: "unknown", ModelId: "does-not-exist"},
		},
	})
	if err != nil || len(resp.GetResults()) != 3 {
		t.Fatalf("ResolveModelMetadata failed: (%+v, %v)", resp, err)
	}
	if resp.Results[0].Model.ContextWindow != 512000 || resp.Results[0].Model.Name != "Local Claude 512k" || !resp.Results[0].Model.Attachment {
		t.Fatalf("unexpected local override merge: %+v", resp.Results[0])
	}
	if !resp.Results[1].Matched || resp.Results[1].MatchedProvider != "google" || resp.Results[1].Model.ContextWindow != 1048576 {
		t.Fatalf("unexpected fallback catalog match: %+v", resp.Results[1])
	}
	if resp.Results[2].Matched {
		t.Fatalf("expected unmatched result, got %+v", resp.Results[2])
	}
}
