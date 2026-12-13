package bamboo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// TestBambooWireModel 在本机捕获 SDK 发出的请求，覆盖工具续答、跨服务商热切与拒绝后不回退。
func TestBambooWireModel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mgr := newTestManager(t)
	var mu sync.Mutex
	var requests []string
	for _, id := range []string{"first", "second"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Model string `json:"model"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode request: %v", err)
			}
			mu.Lock()
			requests = append(requests, id+"::"+body.Model)
			n := len(requests)
			mu.Unlock()
			if n >= 4 {
				http.Error(w, `{"error":{"message":"model rejected"}}`, http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			if n == 1 {
				fmt.Fprint(w, `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"list_workspace_dir","arguments":"{}"}}]}}]}`+"\n\n")
				fmt.Fprint(w, `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`+"\n\n")
			} else {
				fmt.Fprint(w, `data: {"id":"chatcmpl-2","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"}}]}`+"\n\n")
				fmt.Fprint(w, `data: {"id":"chatcmpl-2","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\n")
			}
			fmt.Fprint(w, "data: [DONE]\n\n")
		}))
		defer server.Close()
		if err := mgr.SetProviderAuth(ctx, id, contracts.ModelProviderAuthConfig{Type: "api_key", Key: "test-local-only"}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.UpsertModelProvider(ctx, id, contracts.ModelProviderConfig{
			DisplayName: id, API: config.APIOpenAICompletions, BaseURL: server.URL + "/v1",
			Models: []contracts.ModelEntryConfig{{ID: "default"}, {ID: "vendor/selected"}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	sess, err := NewDriver(mgr).Open(ctx, contracts.OpenSessionOptions{
		SessionID: "wire", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "first", ModelID: "vendor/selected", WorkspaceRoot: t.TempDir(),
		HarnessOptions: map[string]string{"permission_mode": "yolo"},
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close(context.Background())
	turn := func(id string, want corev1.TurnStatus) {
		t.Helper()
		if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: id, Prompt: "test"}); err != nil {
			t.Fatal(err)
		}
		for {
			select {
			case ev := <-sess.Events():
				if ev.Kind == contracts.CanonicalEventTurnSettled {
					if ev.TurnStatus != want {
						t.Fatalf("%s: got %s, want %s: %s", id, ev.TurnStatus, want, ev.ErrorMessage)
					}
					return
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	turn("initial", corev1.TurnStatus_TURN_STATUS_COMPLETED)
	if _, err := sess.(contracts.ConfigOptionsSession).SetConfigOption(ctx, "model", "second::vendor/selected", false, false); err != nil {
		t.Fatal(err)
	}
	turn("resumed", corev1.TurnStatus_TURN_STATUS_COMPLETED)
	turn("rejected", corev1.TurnStatus_TURN_STATUS_FAILED)
	mu.Lock()
	defer mu.Unlock()
	if got := fmt.Sprint(requests); got != "[first::vendor/selected first::vendor/selected second::vendor/selected second::vendor/selected]" {
		t.Fatalf("unexpected provider/model sequence: %s", got)
	}
}
