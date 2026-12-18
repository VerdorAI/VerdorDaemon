package platformai

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestOpenAICompatibleRequestSanitizationAndFallbackRetry(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		if _, hasToolChoice := body["tool_choice"]; hasToolChoice {
			http.Error(w, `{"error":{"message":"tool_choice is only allowed when tools are specified"}}`, http.StatusBadRequest)
			return
		}
		if _, hasEffort := body["reasoning_effort"]; hasEffort {
			http.Error(w, `{"error":{"message":"reasoning_effort is not supported by deepseek-flash"}}`, http.StatusBadRequest)
			return
		}
		n := calls.Add(1)
		// 首次模拟网关拒绝 response_format，验证平台自动剥离扩展字段单次重试。
		if n == 1 {
			if _, hasRF := body["response_format"]; hasRF {
				http.Error(w, `{"error":{"message":"unsupported parameter: response_format"}}`, http.StatusBadRequest)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "chatcmpl-test",
			"model": body["model"],
			"choices": []map[string]any{
				{
					"index":         0,
					"finish_reason": "stop",
					"message": map[string]any{
						"role":    "assistant",
						"content": "```json\n{\"subject\":\"feat(ai): wire builtin commit assist\",\"body\":\"- sanitize openai params\"}\n```",
					},
				},
			},
			"usage": map[string]any{"prompt_tokens": 18, "completion_tokens": 14},
		})
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t)
	if err := mgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-secret-key-987654321"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		BaseURL: srv.URL,
		API:     config.APIOpenAICompletions,
		Models:  []contracts.ModelEntryConfig{{ID: "deepseek-flash", Name: "DeepSeek Flash", Reasoning: false}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderID:    "openai",
			ModelID:       "deepseek-flash",
			ThinkingLevel: "off",
			Features: map[string]bool{
				string(FeatureCommitAssist): true,
				string(FeatureAutoTag):      true,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	runner := NewRunner(mgr)

	// 1. 测试提交说明建议（经历 400 剥离 response_format 单次重试 + Markdown 围栏 JSON 提取）。
	grant, err := runner.PrepareCommitAssist(ctx)
	if err != nil {
		t.Fatalf("PrepareCommitAssist failed: %v", err)
	}
	draft, err := grant.SuggestCommitMessage(ctx, "main", "VerdorDaemon", "zh-CN", []string{"internal/platformai/service.go"}, "+fix")
	if err != nil {
		t.Fatalf("SuggestCommitMessage failed: %v", err)
	}
	if draft.Subject != "feat(ai): wire builtin commit assist" || draft.Body != "- sanitize openai params" {
		t.Fatalf("unexpected commit draft: %+v", draft)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 HTTP calls (1 retry on response_format), got %d", calls.Load())
	}

	// 2. 验证 TestCapabilityModel 真实端到端测通并记录脱敏台账。
	testResp := runner.TestCapabilityModel(ctx, "", "")
	if !testResp.GetOk() || testResp.GetModelId() != "deepseek-flash" {
		t.Fatalf("TestCapabilityModel failed: %+v", testResp)
	}
	status := runner.CapabilityStatus(ctx)
	if !status.GetEnabled() || !status.GetModelReady() || len(status.GetRecentActivities()) < 2 {
		t.Fatalf("unexpected capability status: %+v", status)
	}
	for _, entry := range status.GetRecentActivities() {
		if strings.Contains(entry.GetMessage(), "sk-secret-key") {
			t.Fatalf("secret leaked in activity log: %+v", entry)
		}
	}
}

func TestParseTagSuggestionsWhitelistAndReuse(t *testing.T) {
	byLower := map[string]ExistingTagHint{
		"排障": {TagID: "tag-debug", Name: "排障", Icon: "bug", ColorToken: "vermilion"},
	}
	raw := "```json\n{\"suggestions\":[{\"name\":\"排障\",\"icon\":\"invalid-icon\",\"color\":\"rainbow\",\"reason\":\"排查高阶能力断点\"},{\"name\":\"架构设计\",\"icon\":\"compass\",\"color\":\"lapis\",\"reason\":\"新增统一架构\"},{\"name\":\"第二个新标签\",\"icon\":\"tag\",\"color\":\"neutral\",\"reason\":\"应被限流拦截\"}]}\n```"
	got, err := parseTagSuggestions(raw, byLower)
	if err != nil {
		t.Fatalf("parseTagSuggestions failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 suggestions (1 existing + at most 1 new), got %d: %+v", len(got), got)
	}
	if got[0].ExistingTagID != "tag-debug" || got[0].Icon != "bug" || got[0].ColorToken != "vermilion" {
		t.Fatalf("existing tag metadata not preserved: %+v", got[0])
	}
	if got[1].ExistingTagID != "" || got[1].Name != "架构设计" || got[1].Icon != "compass" || got[1].ColorToken != "lapis" {
		t.Fatalf("new tag suggestion invalid: %+v", got[1])
	}
}
