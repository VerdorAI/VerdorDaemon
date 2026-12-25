package external

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestCodexCrossProviderMidTurnModelSwitchRequiresRestartWithoutMutatingState(t *testing.T) {
	sess := newCodexSession(codexSessionConfig{
		SessionID:       "sess-codex-1",
		ThreadID:        "thr-1",
		CurrentModel:    "gpt-5",
		CurrentProvider: "openai",
		CurrentEffort:   "medium",
		CurrentMode:     "default",
		NativeConfig: &config.CodexNativeModelConfig{
			DefaultModel:     "gpt-5",
			ActiveProviderID: "openai",
			Providers: map[string]*config.CodexNativeProvider{
				"openai":     {ID: "openai"},
				"openrouter": {ID: "openrouter"},
			},
			Profiles: map[string]*config.CodexNativeProfile{
				"or": {Model: "anthropic/claude-sonnet", ModelProvider: "openrouter"},
			},
			ProfileOrder: []string{"or"},
		},
	})
	sess.stateMu.Lock()
	sess.activeTurnID = "host-turn-1"
	sess.stateMu.Unlock()

	_, err := sess.SetConfigOption(context.Background(), "model", "anthropic/claude-sonnet", false, false)
	if !errors.Is(err, contracts.ErrModelSwitchRequiresRestart) {
		t.Fatalf("expected ErrModelSwitchRequiresRestart, got %v", err)
	}

	sess.stateMu.Lock()
	gotModel := sess.currentModel
	gotProv := sess.currentProvider
	sess.stateMu.Unlock()
	if gotModel != "gpt-5" || gotProv != "openai" {
		t.Fatalf("expected state unchanged (gpt-5/openai), got %q/%q", gotModel, gotProv)
	}
}

func TestCodexPredictionFiltersStaleSourceTurnAndMapsHostTurnID(t *testing.T) {
	sess := newCodexSession(codexSessionConfig{
		SessionID: "sess-codex-pred",
		ThreadID:  "thr-pred-1",
	})
	sess.stateMu.Lock()
	sess.activeTurnID = "host-turn-2"
	sess.serverTurnID = "srv-turn-2"
	sess.serverTurnToHost["srv-turn-1"] = "host-turn-1"
	sess.serverTurnToHost["srv-turn-2"] = "host-turn-2"
	sess.stateMu.Unlock()

	// 来源回合为旧轮 srv-turn-1 的迟到预测必须被静默丢弃
	staleText := "旧轮次预测"
	staleRaw, _ := json.Marshal(codexThreadPredictionNotification{
		ThreadID:     "thr-pred-1",
		SourceTurnID: "srv-turn-1",
		Result:       codexThreadPredictionResult{Type: "completed", Text: &staleText},
	})
	sess.handleServerNotification("thread/prediction/updated", staleRaw)

	select {
	case ev := <-sess.Events():
		t.Fatalf("expected stale prediction to be dropped, got %+v", ev)
	case <-time.After(40 * time.Millisecond):
	}

	// 当前轮 srv-turn-2 的有效预测应正确映射为宿主 TurnID host-turn-2
	freshText := "检查构建结果"
	freshRaw, _ := json.Marshal(codexThreadPredictionNotification{
		ThreadID:     "thr-pred-1",
		SourceTurnID: "srv-turn-2",
		Result:       codexThreadPredictionResult{Type: "completed", Text: &freshText},
	})
	sess.handleServerNotification("thread/prediction/updated", freshRaw)

	select {
	case ev := <-sess.Events():
		if ev.Kind != contracts.CanonicalEventPromptSuggestionUpdated {
			t.Fatalf("unexpected event kind: %v", ev.Kind)
		}
		if ev.TurnID != "host-turn-2" || ev.PromptSuggestion != "检查构建结果" {
			t.Fatalf("unexpected prediction event: turnID=%q suggestion=%q", ev.TurnID, ev.PromptSuggestion)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for mapped prediction event")
	}
}

func TestIsInvalidConfigParamErrorClassification(t *testing.T) {
	cases := []struct {
		msg  string
		want bool
	}{
		{"rpc error -32602: invalid params", true},
		{"unknown model foo-bar", true},
		{"model not found in catalog", true},
		{"unsupported value for thought_level", true},
		{"method not supported while turn is active", false},
		{"session does not allow live switch", false},
	}
	for _, tc := range cases {
		if got := isInvalidConfigParamError(errors.New(tc.msg)); got != tc.want {
			t.Errorf("isInvalidConfigParamError(%q) = %v, want %v", tc.msg, got, tc.want)
		}
	}
}
