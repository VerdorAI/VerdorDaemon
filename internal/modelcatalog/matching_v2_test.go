package modelcatalog

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

const sampleV2ModelsDevJSON = `{
  "deepseek": {
    "id": "deepseek",
    "models": {
      "deepseek-chat": {
        "id": "deepseek-chat",
        "canonical_model_id": "deepseek/deepseek-chat",
        "name": "DeepSeek Chat",
        "limit": {"context": 131072, "output": 8192}
      },
      "deepseek-v3": {
        "id": "deepseek-v3",
        "canonical_model_id": "deepseek/deepseek-v3",
        "name": "DeepSeek V3",
        "limit": {"context": 131072, "output": 8192}
      },
      "deepseek-r1-distill-llama-70b": {
        "id": "deepseek-r1-distill-llama-70b",
        "canonical_model_id": "deepseek/deepseek-r1-distill-llama-70b",
        "name": "DeepSeek R1 Distill Llama 70B",
        "reasoning": true,
        "limit": {"context": 131072, "output": 16384}
      }
    }
  },
  "xai": {
    "id": "xai",
    "models": {
      "grok-4-fast": {
        "id": "grok-4-fast",
        "canonical_model_id": "xai/grok-4-fast",
        "name": "Grok 4 Fast",
        "reasoning": true,
        "attachment": true,
        "limit": {"context": 2000000, "output": 65536}
      }
    }
  },
  "google": {
    "id": "google",
    "models": {
      "gemini-2.5-flash": {
        "id": "gemini-2.5-flash",
        "canonical_model_id": "google/gemini-2.5-flash",
        "name": "Gemini 2.5 Flash",
        "reasoning": true,
        "limit": {"context": 1048576, "output": 65536}
      }
    }
  },
  "openai": {
    "id": "openai",
    "models": {
      "gpt-4o": {
        "id": "gpt-4o",
        "canonical_model_id": "openai/gpt-4o",
        "name": "GPT-4o",
        "attachment": true,
        "limit": {"context": 128000, "output": 16384}
      },
      "gpt-4o-mini": {
        "id": "gpt-4o-mini",
        "canonical_model_id": "openai/gpt-4o-mini",
        "name": "GPT-4o mini",
        "limit": {"context": 128000, "output": 16384}
      }
    }
  },
  "zai": {
    "id": "zai",
    "models": {
      "glm-4-flash": {
        "id": "glm-4-flash",
        "canonical_model_id": "zai/glm-4-flash",
        "name": "GLM-4 Flash",
        "limit": {"context": 131072, "output": 4096}
      }
    }
  }
}`

func newV2TestCatalog(t *testing.T) *Catalog {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(sampleV2ModelsDevJSON))
	}))
	t.Cleanup(srv.Close)

	cat := New(Options{
		StateDir:         filepath.Join(t.TempDir(), "state"),
		EndpointURL:      srv.URL,
		DisableAutoFetch: true,
	})
	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	return cat
}

func TestCrossFamilyConflictAndExactPrecedence(t *testing.T) {
	cat := newV2TestCatalog(t)

	// 黄金样本 #1：跨家族复合别名 grok-DeepSeekflash 严禁自动误匹配，但推荐候选必须含 Grok、DeepSeek 与 Flash。
	if res, ok := cat.Lookup("claude-code", "grok-DeepSeekflash"); ok {
		t.Fatalf("grok-DeepSeekflash should NOT auto-match, got %+v", res)
	}
	searchRes := cat.Search("", "claude-code", "grok-DeepSeekflash", 20)
	if !searchRes.GetCatalogReady() || len(searchRes.GetRecommended()) < 3 {
		t.Fatalf("expected >= 3 recommended candidates, got %+v", searchRes.GetRecommended())
	}
	var sawGrok, sawDeepSeek, sawFlash bool
	for _, c := range searchRes.GetRecommended() {
		lower := strings.ToLower(c.GetCatalogRef() + " " + c.GetDisplayName())
		if strings.Contains(lower, "grok") {
			sawGrok = true
		}
		if strings.Contains(lower, "deepseek") {
			sawDeepSeek = true
		}
		if strings.Contains(lower, "flash") {
			sawFlash = true
		}
	}
	if !sawGrok || !sawDeepSeek || !sawFlash {
		t.Fatalf("expected grok/deepseek/flash in recommendations, got %+v", searchRes.GetRecommended())
	}

	// 黄金样本 #2：单义多层路由、驼峰、字母数字与官方跨家族蒸馏/通用档位词必须 100% 命中零误杀。
	exactCases := []struct {
		provider string
		model    string
		wantCtx  uint64
	}{
		{"codex", "relay/deepseek/DeepSeekV3", 131072},
		{"openai", "gpt4o", 128000},
		{"codex", "deepseek-r1-distill-llama-70b", 131072},
		{"zai", "glm-4-flash", 131072},
		{"openai", "gpt-4o-mini", 128000},
	}
	for _, tc := range exactCases {
		res, ok := cat.Lookup(tc.provider, tc.model)
		if !ok {
			t.Fatalf("expected match for (%q, %q)", tc.provider, tc.model)
		}
		if res.Model.ContextWindow != tc.wantCtx {
			t.Fatalf("(%q, %q) context = %d, want %d", tc.provider, tc.model, res.Model.ContextWindow, tc.wantCtx)
		}
	}
}

func TestResolveEffectiveSpecFiveTierPriorityAndOfflineFallback(t *testing.T) {
	cat := newV2TestCatalog(t)
	offlineCat := New(Options{StateDir: filepath.Join(t.TempDir(), "empty"), DisableAutoFetch: true})

	modelsCfg := &contracts.ModelsConfig{
		Providers: map[string]contracts.ModelProviderConfig{
			"my-relay": {
				Models: []contracts.ModelEntryConfig{
					{
						ID:                  "grok-DeepSeekflash",
						CatalogRef:          "xai/grok-4-fast",
						CachedContextWindow: 2000000,
					},
					{
						ID:            "explicit-model",
						ContextWindow: 65536,
						CatalogRef:    "xai/grok-4-fast",
					},
				},
			},
		},
		ModelCatalogBindings: []contracts.ModelCatalogBinding{
			{
				BindingID:           "bnd_global",
				ScopeProviderID:     "",
				ModelID:             "grok-DeepSeekflash",
				CatalogRef:          "deepseek/deepseek-chat",
				CachedContextWindow: 131072,
				CachedMaxTokens:     8192,
				CachedDisplayName:   "DeepSeek Chat",
			},
			{
				BindingID:           "bnd_pi",
				ScopeProviderID:     "pi",
				ModelID:             "pi-custom",
				CatalogRef:          "xai/grok-4-fast",
				CachedContextWindow: 2000000,
				CachedDisplayName:   "Grok 4 Fast",
			},
			{
				BindingID:       "bnd_acct",
				ScopeProviderID: "claude-code",
				AccountID:       "acct_work",
				ModelID:         "grok-DeepSeekflash",
				ContextWindow:   524288,
			},
		},
	}

	// 优先级 1：Bamboo 显式 ContextWindow > CatalogRef。
	res := ResolveEffectiveSpec(modelsCfg, cat, EffectiveSpecInput{
		ScopeProviderID: "my-relay",
		ModelID:         "explicit-model",
	})
	if !res.Matched || res.MatchSource != MatchSourceExplicit || res.ContextWindow != 65536 {
		t.Fatalf("expected explicit 65536, got %+v", res)
	}

	// 优先级 1：账号级显式绑定压过全局映射与上游假 200000。
	res = ResolveEffectiveSpec(modelsCfg, cat, EffectiveSpecInput{
		ScopeProviderID:      "claude-code",
		AccountID:            "acct_work",
		ModelID:              "grok-DeepSeekflash",
		RuntimeContextWindow: 200000,
	})
	if !res.Matched || res.MatchSource != MatchSourceExplicit || res.ContextWindow != 524288 {
		t.Fatalf("expected account explicit 524288, got %+v", res)
	}

	// 优先级 1：Codex config.toml 原生 model_context_window。
	res = ResolveEffectiveSpec(modelsCfg, cat, EffectiveSpecInput{
		ScopeProviderID:     "codex",
		ModelID:             "grok-DeepSeekflash",
		NativeContextWindow: 300000,
		NativeSource:        MatchSourceNativeCodex,
	})
	if !res.Matched || res.MatchSource != MatchSourceNativeCodex || res.ContextWindow != 300000 {
		t.Fatalf("expected native_codex 300000, got %+v", res)
	}

	// 黄金样本 #7：Pi 复合值 `<subProvider>/<bare>` 命中 `(scope="pi", model="pi-custom")`。
	res = ResolveEffectiveSpec(modelsCfg, cat, EffectiveSpecInput{
		ScopeProviderID: "pi",
		ModelID:         "local-vllm/pi-custom",
	})
	if !res.Matched || res.MatchSource != MatchSourceCatalogRef || res.ContextWindow != 2000000 {
		t.Fatalf("expected Pi composite catalog_ref 2000000, got %+v", res)
	}

	// 黄金样本 #8：目录清空且离线时，无缝回退 cached_context_window。
	res = ResolveEffectiveSpec(modelsCfg, offlineCat, EffectiveSpecInput{
		ScopeProviderID: "codex",
		ModelID:         "grok-DeepSeekflash",
	})
	if !res.Matched || res.MatchSource != MatchSourceCatalogRefCached || res.ContextWindow != 131072 {
		t.Fatalf("expected catalog_ref_cached 131072, got %+v", res)
	}

	// 验证 EnrichConfigSummaryWithModels 精确打标 match_source（防 Bamboo 保存回写误固化）。
	summary := &corev1.GetConfigSummaryResponse{
		Providers: []*corev1.ModelProviderSummary{
			{
				ProviderId: "my-relay",
				Models: []*corev1.ModelDefinition{
					{Id: "explicit-model", ContextWindow: 65536},
					{Id: "grok-DeepSeekflash", CatalogRef: "xai/grok-4-fast", CachedContextWindow: 2000000},
					{Id: "deepseek-chat"},
				},
			},
		},
	}
	cat.EnrichConfigSummaryWithModels(summary, modelsCfg)
	ms := summary.Providers[0].Models
	if ms[0].MatchSource != MatchSourceExplicit {
		t.Fatalf("expected explicit, got %q", ms[0].MatchSource)
	}
	if ms[1].MatchSource != MatchSourceCatalogRef || ms[1].ContextWindow != 2000000 {
		t.Fatalf("expected catalog_ref 2000000, got %+v", ms[1])
	}
	if ms[2].MatchSource != MatchSourceCatalogAuto || ms[2].ContextWindow != 131072 {
		t.Fatalf("expected catalog_auto 131072, got %+v", ms[2])
	}
}

func TestAntigravityGoogleContextWindowCap(t *testing.T) {
	const agyPayload = `{
		"google": {
			"id": "google",
			"models": {
				"gemini-4-neon": {
					"id": "gemini-4-neon",
					"canonical_model_id": "google/gemini-4-neon",
					"name": "Gemini 4 Neon",
					"reasoning": true,
					"limit": {"context": 1048576, "output": 65536}
				},
				"gemma-4-26b-a4b-it": {
					"id": "gemma-4-26b-a4b-it",
					"canonical_model_id": "google/gemma-4-26b-a4b-it",
					"name": "Gemma 4 26B",
					"limit": {"context": 262144, "output": 8192}
				}
			}
		},
		"anthropic": {
			"id": "anthropic",
			"models": {
				"claude-sonnet-4-6": {
					"id": "claude-sonnet-4-6",
					"canonical_model_id": "anthropic/claude-sonnet-4-6",
					"name": "Claude Sonnet 4.6",
					"reasoning": true,
					"limit": {"context": 1000000, "output": 64000}
				}
			}
		}
	}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(agyPayload))
	}))
	defer srv.Close()

	cat := New(Options{
		StateDir:         filepath.Join(t.TempDir(), "state"),
		EndpointURL:      srv.URL,
		DisableAutoFetch: true,
	})
	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}

	// 1. Antigravity 下的 Google 1M 模型（无论 catalog_auto 还是 runtime 上报 1M）均约束为 512K (524,288)
	autoRes := ResolveEffectiveSpec(nil, cat, EffectiveSpecInput{
		ScopeProviderID: "antigravity",
		ModelID:         "gemini-4-neon",
	})
	if !autoRes.Matched || autoRes.ContextWindow != AntigravityGoogleMaxContextWindow || autoRes.Model.GetContextWindow() != AntigravityGoogleMaxContextWindow {
		t.Fatalf("expected antigravity gemini-4-neon auto capped to %d, got %+v", AntigravityGoogleMaxContextWindow, autoRes)
	}

	runtimeRes := ResolveEffectiveSpec(nil, cat, EffectiveSpecInput{
		ScopeProviderID:      "antigravity",
		ModelID:              "gemini-4-neon",
		RuntimeContextWindow: 1048576,
		RuntimeSource:        MatchSourceRuntime,
	})
	if !runtimeRes.Matched || runtimeRes.ContextWindow != AntigravityGoogleMaxContextWindow {
		t.Fatalf("expected antigravity gemini-4-neon runtime 1M capped to %d, got %+v", AntigravityGoogleMaxContextWindow, runtimeRes)
	}

	orchRes := ResolveEffectiveSpec(nil, cat, EffectiveSpecInput{
		ScopeProviderID:      "antigravity",
		ModelID:              "Orchestrator (Neon)",
		RuntimeContextWindow: 1048576,
		RuntimeSource:        MatchSourceRuntime,
	})
	if !orchRes.Matched || orchRes.ContextWindow != AntigravityGoogleMaxContextWindow {
		t.Fatalf("expected antigravity Orchestrator (Neon) capped to %d, got %+v", AntigravityGoogleMaxContextWindow, orchRes)
	}

	// 2. Antigravity 下原本低于 512K 的 Google 模型保持原值，绝不虚高放大
	gemmaRes := ResolveEffectiveSpec(nil, cat, EffectiveSpecInput{
		ScopeProviderID: "antigravity",
		ModelID:         "gemma-4-26b-a4b-it",
	})
	if !gemmaRes.Matched || gemmaRes.ContextWindow != 262144 {
		t.Fatalf("expected antigravity gemma 262144 preserved, got %+v", gemmaRes)
	}

	// 3. Antigravity 下的 Claude 模型不受 512K 约束，保留 1M
	claudeRes := ResolveEffectiveSpec(nil, cat, EffectiveSpecInput{
		ScopeProviderID:      "antigravity",
		ModelID:              "claude-sonnet-4-6",
		RuntimeContextWindow: 1000000,
		RuntimeSource:        MatchSourceRuntime,
	})
	if !claudeRes.Matched || claudeRes.ContextWindow != 1000000 {
		t.Fatalf("expected antigravity claude-sonnet-4-6 to remain 1000000, got %+v", claudeRes)
	}
	claudeAutoRes := ResolveEffectiveSpec(nil, cat, EffectiveSpecInput{
		ScopeProviderID: "antigravity",
		ModelID:         "claude-sonnet-4-6",
	})
	if !claudeAutoRes.Matched || claudeAutoRes.ContextWindow != 1000000 {
		t.Fatalf("expected antigravity claude-sonnet-4-6 catalog_auto to remain 1000000, got %+v", claudeAutoRes)
	}

	// 4. 非 Antigravity 渠道（如直连 google）下的 Gemini 依然保持 1M (1,048,576)
	googleDirectRes := ResolveEffectiveSpec(nil, cat, EffectiveSpecInput{
		ScopeProviderID: "google",
		ModelID:         "gemini-4-neon",
	})
	if !googleDirectRes.Matched || googleDirectRes.ContextWindow != 1048576 {
		t.Fatalf("expected direct google gemini-4-neon to remain 1048576, got %+v", googleDirectRes)
	}

	// 5. 用户显式填写的 explicit 上限优先保留
	explicitCfg := &contracts.ModelsConfig{
		ModelCatalogBindings: []contracts.ModelCatalogBinding{{
			BindingID:       "bnd_agy_explicit",
			ScopeProviderID: "antigravity",
			ModelID:         "gemini-4-neon",
			ContextWindow:   800000,
		}},
	}
	explicitRes := ResolveEffectiveSpec(explicitCfg, cat, EffectiveSpecInput{
		ScopeProviderID: "antigravity",
		ModelID:         "gemini-4-neon",
	})
	if !explicitRes.Matched || explicitRes.MatchSource != MatchSourceExplicit || explicitRes.ContextWindow != 800000 {
		t.Fatalf("expected explicit 800000 respected, got %+v", explicitRes)
	}
}
