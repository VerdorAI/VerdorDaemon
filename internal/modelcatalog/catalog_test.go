package modelcatalog

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

const sampleModelsDevJSON = `{
  "anthropic": {
    "id": "anthropic",
    "models": {
      "claude-sonnet-4-6": {
        "id": "claude-sonnet-4-6",
        "canonical_model_id": "anthropic/claude-sonnet-4-6",
        "name": "Claude Sonnet 4.6",
        "attachment": true,
        "reasoning": true,
        "reasoning_options": [{"type": "effort", "values": ["low", "medium", "high", "max"]}],
        "tool_call": true,
        "structured_output": true,
        "modalities": {"input": ["text", "image", "pdf"], "output": ["text"]},
        "limit": {"context": 1000000, "output": 128000},
        "cost": {"input": 3, "output": 15, "cache_read": 0.3, "cache_write": 3.75}
      },
      "claude-opus-4-5-20251101": {
        "id": "claude-opus-4-5-20251101",
        "name": "Claude Opus 4.5",
        "attachment": true,
        "reasoning": true,
        "tool_call": true,
        "modalities": {"input": ["text", "image", "pdf"], "output": ["text"]},
        "limit": {"context": 200000, "output": 64000}
      }
    }
  },
  "google": {
    "id": "google",
    "models": {
      "gemini-4-hydrogen": {
        "id": "gemini-4-hydrogen",
        "canonical_model_id": "google/gemini-4-hydrogen",
        "name": "Gemini 4 Hydrogen",
        "attachment": true,
        "reasoning": true,
        "reasoning_options": [{"type": "effort", "values": ["low", "medium", "high", "xhigh"]}],
        "tool_call": true,
        "structured_output": true,
        "modalities": {"input": ["text", "image", "video", "audio", "pdf"], "output": ["text"]},
        "limit": {"context": 1048576, "output": 65536},
        "cost": {"input": 1.5, "output": 7.5, "cache_read": 0.075}
      },
      "gemini-2.5-pro": {
        "id": "gemini-2.5-pro",
        "canonical_model_id": "google/gemini-2.5-pro",
        "name": "Gemini 2.5 Pro",
        "status": "deprecated",
        "limit": {"context": 1048576, "output": 65536}
      }
    }
  },
  "vercel": {
    "id": "vercel",
    "models": {
      "anthropic/claude-sonnet-4.5": {
        "id": "anthropic/claude-sonnet-4.5",
        "name": "Claude Sonnet 4.5",
        "attachment": true,
        "reasoning": true,
        "tool_call": true,
        "modalities": {"input": ["text", "image", "pdf"], "output": ["text"]},
        "limit": {"context": 1000000, "output": 64000}
      }
    }
  }
}`

func TestCatalogRefreshETagAndDiskPersistence(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			w.Header().Set("ETag", `"v1"`)
			_, _ = w.Write([]byte(sampleModelsDevJSON))
			return
		}
		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	stateDir := filepath.Join(t.TempDir(), "state")
	now := time.Unix(1_760_000_000, 0)
	cat := New(Options{
		StateDir:         stateDir,
		EndpointURL:      srv.URL,
		DisableAutoFetch: true,
		Now:              func() time.Time { return now },
	})

	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("first Refresh failed: %v", err)
	}
	if _, count, _ := cat.Status(); count != 5 {
		t.Fatalf("expected 5 models indexed, got %d", count)
	}

	// 验证磁盘缓存文件权限为 0600 且包含精简目录。
	cachePath := filepath.Join(stateDir, cacheFilename)
	info, err := os.Lstat(cachePath)
	if err != nil {
		t.Fatalf("stat cache file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected cache perm 0600, got %o", info.Mode().Perm())
	}

	// 第二次请求携带 ETag 命中 304 并更新时间戳。
	now = now.Add(2 * time.Hour)
	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("304 Refresh failed: %v", err)
	}
	updatedMs, _, _ := cat.Status()
	if updatedMs != now.UnixMilli() {
		t.Fatalf("expected updatedMs=%d, got %d", now.UnixMilli(), updatedMs)
	}

	// 重新从磁盘加载（纯离线不依赖网络）。
	reloaded := New(Options{
		StateDir:         stateDir,
		EndpointURL:      "http://127.0.0.1:1/unreachable",
		DisableAutoFetch: true,
	})
	if _, count, _ := reloaded.Status(); count != 5 {
		t.Fatalf("expected reloaded cache count 5, got %d", count)
	}
}

func TestCatalogLookupNormalizationAndConfigEnrichment(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(sampleModelsDevJSON))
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

	cases := []struct {
		name        string
		provider    string
		model       string
		wantContext uint64
		wantMaxOut  uint64
		wantEfforts int
	}{
		{
			name:        "exact claude-code alias",
			provider:    "claude_code",
			model:       "claude-sonnet-4-6",
			wantContext: 1000000,
			wantMaxOut:  128000,
			wantEfforts: 4,
		},
		{
			name:        "hyphen vs dot version via vercel subprovider",
			provider:    "anthropic",
			model:       "claude-sonnet-4-5",
			wantContext: 1000000,
			wantMaxOut:  64000,
		},
		{
			name:        "antigravity alias to google",
			provider:    "antigravity",
			model:       "gemini-4-hydrogen",
			wantContext: 1048576,
			wantMaxOut:  65536,
			wantEfforts: 4,
		},
		{
			name:        "composite value without provider",
			provider:    "",
			model:       "anthropic::claude-opus-4-5",
			wantContext: 200000,
			wantMaxOut:  64000,
		},
		{
			name:        "modifier fast stripped fallback",
			provider:    "anthropic",
			model:       "claude-sonnet-4.6-fast",
			wantContext: 1000000,
			wantMaxOut:  128000,
			wantEfforts: 4,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, ok := cat.Lookup(tc.provider, tc.model)
			if !ok {
				t.Fatalf("expected match for (%q, %q)", tc.provider, tc.model)
			}
			if res.Model.ContextWindow != tc.wantContext {
				t.Fatalf("context = %d, want %d", res.Model.ContextWindow, tc.wantContext)
			}
			if res.Model.MaxTokens != tc.wantMaxOut {
				t.Fatalf("max_tokens = %d, want %d", res.Model.MaxTokens, tc.wantMaxOut)
			}
			if tc.wantEfforts > 0 && len(res.Model.ReasoningEfforts) != tc.wantEfforts {
				t.Fatalf("reasoning efforts = %v, want len %d", res.Model.ReasoningEfforts, tc.wantEfforts)
			}
		})
	}

	// 验证 EnrichConfigSummary 不覆盖用户在 models.json 显式设置的字段。
	summary := &corev1.GetConfigSummaryResponse{
		Providers: []*corev1.ModelProviderSummary{
			{
				ProviderId: "my-anthropic",
				Models: []*corev1.ModelDefinition{
					{
						Id:            "claude-sonnet-4-6",
						Name:          "自定义名称",
						ContextWindow: 500000,
					},
					{
						Id: "claude-sonnet-4.5",
					},
				},
			},
		},
	}
	cat.EnrichConfigSummary(summary)
	m0 := summary.Providers[0].Models[0]
	if m0.Name != "自定义名称" || m0.ContextWindow != 500000 {
		t.Fatalf("explicit fields overwritten: %+v", m0)
	}
	if m0.MaxTokens != 128000 || !m0.Attachment || !m0.ToolCall || len(m0.ReasoningEfforts) != 4 {
		t.Fatalf("missing fields not enriched: %+v", m0)
	}

	m1 := summary.Providers[0].Models[1]
	if m1.ContextWindow != 1000000 || m1.MaxTokens != 64000 || m1.Name != "Claude Sonnet 4.5" {
		t.Fatalf("blank model not enriched: %+v", m1)
	}
}
