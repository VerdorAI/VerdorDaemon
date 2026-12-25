package external

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestClaudePromptSuggestionsFlagAndFrameHandling(t *testing.T) {
	// 1. CLI 参数门控：仅在非 Warmup 且探测支持 --prompt-suggestions 时附带标志。
	withFlag := buildClaudeStreamArgs(claudeLaunchConfig{
		IsoProbe: ClaudeIsolationProbe{
			Probed:                    true,
			SupportsPromptSuggestions: true,
		},
	})
	if !slices.Contains(withFlag, "--prompt-suggestions") {
		t.Fatalf("expected --prompt-suggestions in args when supported, got %v", withFlag)
	}

	withoutFlag := buildClaudeStreamArgs(claudeLaunchConfig{
		IsoProbe: ClaudeIsolationProbe{
			Probed:                    true,
			SupportsPromptSuggestions: false,
		},
	})
	if slices.Contains(withoutFlag, "--prompt-suggestions") {
		t.Fatalf("did not expect --prompt-suggestions when unsupported, got %v", withoutFlag)
	}

	warmupArgs := buildClaudeStreamArgs(claudeLaunchConfig{
		WarmupNoPersist: true,
		IsoProbe: ClaudeIsolationProbe{
			Probed:                    true,
			SupportsPromptSuggestions: true,
		},
	})
	if slices.Contains(warmupArgs, "--prompt-suggestions") {
		t.Fatalf("did not expect --prompt-suggestions in warmup mode, got %v", warmupArgs)
	}

	// 2. 入站帧解析：主会话接收、子代理与跨会话串扰静默忽略。
	s := &claudeSession{
		emitter:           harness.NewEventEmitter(8),
		externalSessionID: "ext-claude-1",
	}
	s.emitter.SetExternalSessionID("ext-claude-1")

	// 子代理预测帧应忽略
	s.handleInboundLine([]byte(`{"type":"prompt_suggestion","session_id":"ext-claude-1","parent_tool_use_id":"toolu_sub","suggestion":"子任务建议"}`))
	// 跨会话串扰帧应忽略
	s.handleInboundLine([]byte(`{"type":"prompt_suggestion","session_id":"ext-claude-other","suggestion":"别的会话建议"}`))

	select {
	case ev := <-s.emitter.Events():
		t.Fatalf("expected subagent and cross-session prompt_suggestion frames to be ignored, got %+v", ev)
	default:
	}

	// 合法主会话预测帧应发出 CanonicalEventPromptSuggestionUpdated
	s.handleInboundLine([]byte(`{"type":"prompt_suggestion","session_id":"ext-claude-1","suggestion":"  运行单元测试并检查构建  "}`))
	select {
	case ev := <-s.emitter.Events():
		if ev.Kind != contracts.CanonicalEventPromptSuggestionUpdated {
			t.Fatalf("kind=%q, want %q", ev.Kind, contracts.CanonicalEventPromptSuggestionUpdated)
		}
		if ev.PromptSuggestion != "运行单元测试并检查构建" {
			t.Fatalf("promptSuggestion=%q, want trimmed suggestion", ev.PromptSuggestion)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for claude CanonicalEventPromptSuggestionUpdated")
	}
}

func TestCodexThreadPredictionNotificationHandling(t *testing.T) {
	s := &codexSession{
		emitter:  harness.NewEventEmitter(8),
		threadID: "thr-main",
	}
	s.emitter.SetExternalSessionID("thr-main")

	// 1. 跨线程通知应忽略
	s.handleServerNotification("thread/prediction/updated", json.RawMessage(`{
		"threadId": "thr-other",
		"sourceTurnId": "turn-1",
		"result": {"type": "completed", "text": "忽略我"}
	}`))
	select {
	case ev := <-s.emitter.Events():
		t.Fatalf("expected cross-thread prediction to be ignored, got %+v", ev)
	default:
	}

	// 2. completed + 非空文本 -> 下发规范事件
	s.handleServerNotification("thread/prediction/updated", json.RawMessage(`{
		"threadId": "thr-main",
		"sourceTurnId": "turn-1",
		"result": {"type": "completed", "text": "  提交并推送到远端分支  "}
	}`))
	select {
	case ev := <-s.emitter.Events():
		if ev.Kind != contracts.CanonicalEventPromptSuggestionUpdated {
			t.Fatalf("kind=%q, want %q", ev.Kind, contracts.CanonicalEventPromptSuggestionUpdated)
		}
		if ev.PromptSuggestion != "提交并推送到远端分支" {
			t.Fatalf("promptSuggestion=%q, want trimmed suggestion", ev.PromptSuggestion)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for codex completed prediction")
	}

	// 3. completed + null text -> 清空事件
	s.handleServerNotification("thread/prediction/updated", json.RawMessage(`{
		"threadId": "thr-main",
		"sourceTurnId": "turn-2",
		"result": {"type": "completed", "text": null}
	}`))
	select {
	case ev := <-s.emitter.Events():
		if ev.Kind != contracts.CanonicalEventPromptSuggestionUpdated || ev.PromptSuggestion != "" {
			t.Fatalf("expected clear event on null text, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for codex null-text clear event")
	}

	// 4. failed -> 清空事件
	s.handleServerNotification("thread/prediction/updated", json.RawMessage(`{
		"threadId": "thr-main",
		"sourceTurnId": "turn-3",
		"result": {"type": "failed"}
	}`))
	select {
	case ev := <-s.emitter.Events():
		if ev.Kind != contracts.CanonicalEventPromptSuggestionUpdated || ev.PromptSuggestion != "" {
			t.Fatalf("expected clear event on failed prediction, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for codex failed clear event")
	}
}

func TestACPPromptSuggestionsUpdateHandling(t *testing.T) {
	sess := &acpSession{
		events:   make(chan contracts.CanonicalEvent, 8),
		closedCh: make(chan struct{}),
	}
	handler := &acpClientHandler{sess: sess}

	// 1. 主会话接收多条候选，自动跳过空白并提取首条有效预测文本
	err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			PromptSuggestionsUpdate: &acp.SessionPromptSuggestionsUpdate{
				Suggestions: []acp.PromptSuggestion{
					{Prompt: []acp.ContentBlock{acp.TextBlock("   ")}},
					{Prompt: []acp.ContentBlock{acp.TextBlock("检查构建结果"), acp.TextBlock("并补全单测")}},
					{Prompt: []acp.ContentBlock{acp.TextBlock("第二条候选")}},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("SessionUpdate(PromptSuggestionsUpdate) failed: %v", err)
	}
	select {
	case ev := <-sess.events:
		if ev.Kind != contracts.CanonicalEventPromptSuggestionUpdated {
			t.Fatalf("kind=%q, want %q", ev.Kind, contracts.CanonicalEventPromptSuggestionUpdated)
		}
		if ev.PromptSuggestion != "检查构建结果 并补全单测" {
			t.Fatalf("promptSuggestion=%q, want joined first non-empty suggestion", ev.PromptSuggestion)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for ACP prompt suggestion event")
	}

	// 2. 空列表表示撤回/清空旧预测
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			PromptSuggestionsUpdate: &acp.SessionPromptSuggestionsUpdate{
				Suggestions: nil,
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(empty PromptSuggestionsUpdate) failed: %v", err)
	}
	select {
	case ev := <-sess.events:
		if ev.Kind != contracts.CanonicalEventPromptSuggestionUpdated || ev.PromptSuggestion != "" {
			t.Fatalf("expected clear event on empty ACP suggestions, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for ACP clear event")
	}

	// 3. 子代理路由上的 PromptSuggestionsUpdate 绝不污染主会话
	sub := &acpSubagentBinding{ChildSessionID: acp.SessionId("child-sub-1")}
	if err := handleACPSessionUpdate(sess, sub, acp.SessionNotification{
		Update: acp.SessionUpdate{
			PromptSuggestionsUpdate: &acp.SessionPromptSuggestionsUpdate{
				Suggestions: []acp.PromptSuggestion{
					{Prompt: []acp.ContentBlock{acp.TextBlock("子代理预测")}},
				},
			},
		},
	}); err != nil {
		t.Fatalf("handleACPSessionUpdate(subagent) failed: %v", err)
	}
	select {
	case ev := <-sess.events:
		t.Fatalf("expected subagent prompt suggestions to be ignored, got %+v", ev)
	default:
	}
}
