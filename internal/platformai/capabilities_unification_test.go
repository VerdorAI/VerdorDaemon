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
		if streamFlag, ok := body["stream"].(bool); !ok || !streamFlag {
			http.Error(w, `{"error":{"message":"stream=true is required for platformai requests"}}`, http.StatusBadRequest)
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
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		writeChunk := func(payload map[string]any) {
			raw, _ := json.Marshal(payload)
			_, _ = w.Write([]byte("data: "))
			_, _ = w.Write(raw)
			_, _ = w.Write([]byte("\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
		}
		writeChunk(map[string]any{
			"id":    "chatcmpl-test",
			"model": body["model"],
			"choices": []map[string]any{
				{
					"index": 0,
					"delta": map[string]any{
						"role":    "assistant",
						"content": "```json\n{\"subject\":\"feat(ai): wire builtin commit assist\",",
					},
				},
			},
		})
		writeChunk(map[string]any{
			"id":    "chatcmpl-test",
			"model": body["model"],
			"choices": []map[string]any{
				{
					"index": 0,
					"delta": map[string]any{
						"content": "\"body\":\"- sanitize openai params\"}\n```",
					},
					"finish_reason": "stop",
				},
			},
			"usage": map[string]any{"prompt_tokens": 18, "completion_tokens": 14},
		})
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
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

func TestOpenAIResponsesStreamingAndReasoningTokenFloor(t *testing.T) {
	ctx := context.Background()
	var gotStream bool
	var gotMaxOut float64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		gotStream, _ = body["stream"].(bool)
		gotMaxOut, _ = body["max_output_tokens"].(float64)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\"}}\n\n"))
		_, _ = w.Write([]byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"{\\\"done\\\":[\\\"确认用户身份并完成问候\\\"],\"}\n\n"))
		_, _ = w.Write([]byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"\\\"next\\\":[\\\"等待用户提出需求\\\"],\\\"blockers\\\":[]}\"}\n\n"))
		_, _ = w.Write([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":120,\"output_tokens\":48}}}\n\n"))
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t)
	if err := mgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-resp-stream-test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		BaseURL: srv.URL,
		API:     config.APIOpenAIResponses,
		Models:  []contracts.ModelEntryConfig{{ID: "deepseek-flash", Name: "DeepSeek Flash", Reasoning: true}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:    true,
			ProviderID: "openai",
			ModelID:    "deepseek-flash",
			Features:   map[string]bool{string(FeatureSessionRecap): true},
		},
	}); err != nil {
		t.Fatal(err)
	}

	runner := NewRunner(mgr)
	grant, err := runner.PrepareSessionRecap(ctx)
	if err != nil {
		t.Fatalf("PrepareSessionRecap failed: %v", err)
	}
	recap, err := grant.GenerateSessionRecapWithTrigger(ctx, nil, []VisibleTurn{
		{User: "你好世界，我是谁", Assistant: "你好呀，筱锋！今天有什么想一起折腾的项目吗？"},
	}, "manual")
	if err != nil {
		t.Fatalf("GenerateSessionRecapWithTrigger failed: %v", err)
	}
	if !gotStream {
		t.Fatal("expected stream=true on openai-responses request")
	}
	if gotMaxOut < 1024 {
		t.Fatalf("expected reasoning model max_output_tokens floor >= 1024, got %.0f", gotMaxOut)
	}
	if len(recap.Done) != 1 || recap.Done[0] != "确认用户身份并完成问候" || len(recap.Next) != 1 {
		t.Fatalf("unexpected streamed recap: %+v", recap)
	}
}
