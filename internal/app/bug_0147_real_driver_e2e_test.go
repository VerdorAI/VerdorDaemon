//go:build unix

package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

func resolveLocalBinary(name string) string {
	if resolved, err := exec.LookPath(name); err == nil {
		return resolved
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		cand := filepath.Join(home, ".local", "bin", name)
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	return ""
}

func waitFileExists(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for file %s", path)
}

func waitActorEventCount(t *testing.T, store *storage.SQLiteStore, sessionID string, pred func(*contracts.StoredEvent) bool, want int, timeout time.Duration) []*contracts.StoredEvent {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		evs, err := store.ListEventsAfter(t.Context(), sessionID, 0, 500)
		if err == nil {
			count := 0
			for _, ev := range evs {
				if pred(ev) {
					count++
				}
			}
			if count >= want {
				return evs
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	evs, _ := store.ListEventsAfter(t.Context(), sessionID, 0, 500)
	t.Fatalf("timed out waiting for %d matching events; got %d total events", want, len(evs))
	return nil
}

func TestBug0147RealCodexAndPiReActBoundaryE2E(t *testing.T) {
	t.Run("real_codex_direct_insert_and_interrupt_before_consume", func(t *testing.T) {
		binPath := resolveLocalBinary("codex")
		if binPath == "" {
			t.Skip("local codex binary not installed")
		}

		workDir := t.TempDir()
		codexHome := t.TempDir()
		r1Done := filepath.Join(workDir, "r1.done")
		r2Started := filepath.Join(workDir, "r2.started")
		r2Gate := filepath.Join(workDir, "r2.gate")

		var (
			reqMu        sync.Mutex
			capturedReqs []string
		)

		sseEvent := func(w http.ResponseWriter, event string, data any) {
			raw, _ := json.Marshal(data)
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, raw)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawBytes, _ := io.ReadAll(r.Body)
			rawBody := string(rawBytes)
			reqMu.Lock()
			capturedReqs = append(capturedReqs, rawBody)
			idx := len(capturedReqs)
			reqMu.Unlock()

			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)

			if idx == 1 {
				var parsed struct {
					Tools []struct {
						Name string `json:"name"`
					} `json:"tools"`
				}
				_ = json.Unmarshal(rawBytes, &parsed)
				toolName := "exec_command"
				for _, tl := range parsed.Tools {
					if tl.Name == "exec_command" || tl.Name == "shell_command" {
						toolName = tl.Name
						break
					}
				}
				makeArgs := func(cmd string) string {
					if toolName == "exec_command" {
						b, _ := json.Marshal(map[string]string{"cmd": cmd})
						return string(b)
					}
					b, _ := json.Marshal(map[string]string{"command": cmd})
					return string(b)
				}
				calls := []map[string]any{
					{"id": "fc_1", "type": "function_call", "call_id": "call_R1", "name": toolName, "arguments": makeArgs(fmt.Sprintf("echo MARKER_R1 && touch %q", r1Done)), "status": "completed"},
					{"id": "fc_2", "type": "function_call", "call_id": "call_R2", "name": toolName, "arguments": makeArgs(fmt.Sprintf("touch %q; while [ ! -f %q ]; do sleep 0.05; done; echo MARKER_R2", r2Started, r2Gate)), "status": "completed"},
					{"id": "fc_3", "type": "function_call", "call_id": "call_R3", "name": toolName, "arguments": makeArgs("echo MARKER_R3"), "status": "completed"},
				}
				sseEvent(w, "response.created", map[string]any{"type": "response.created", "response": map[string]any{"id": "resp_1", "status": "in_progress"}})
				for i, c := range calls {
					sseEvent(w, "response.output_item.added", map[string]any{"type": "response.output_item.added", "output_index": i, "item": map[string]any{"id": c["id"], "type": "function_call", "call_id": c["call_id"], "name": c["name"], "arguments": "", "status": "in_progress"}})
					sseEvent(w, "response.function_call_arguments.delta", map[string]any{"type": "response.function_call_arguments.delta", "item_id": c["id"], "output_index": i, "delta": c["arguments"]})
					sseEvent(w, "response.function_call_arguments.done", map[string]any{"type": "response.function_call_arguments.done", "item_id": c["id"], "output_index": i, "arguments": c["arguments"]})
					sseEvent(w, "response.output_item.done", map[string]any{"type": "response.output_item.done", "output_index": i, "item": c})
				}
				sseEvent(w, "response.completed", map[string]any{
					"type": "response.completed",
					"response": map[string]any{
						"id": "resp_1", "status": "completed", "output": calls,
						"usage": map[string]any{"input_tokens": 100, "output_tokens": 50, "total_tokens": 150},
					},
				})
				return
			}

			msgText := fmt.Sprintf("FINAL_CODEX_M%d", idx)
			item := map[string]any{
				"id": fmt.Sprintf("msg_%d", idx), "type": "message", "role": "assistant", "status": "completed",
				"content": []map[string]any{{"type": "output_text", "text": msgText}},
			}
			sseEvent(w, "response.created", map[string]any{"type": "response.created", "response": map[string]any{"id": fmt.Sprintf("resp_%d", idx), "status": "in_progress"}})
			sseEvent(w, "response.output_item.added", map[string]any{"type": "response.output_item.added", "output_index": 0, "item": map[string]any{"id": item["id"], "type": "message", "role": "assistant", "status": "in_progress", "content": []any{}}})
			sseEvent(w, "response.output_text.delta", map[string]any{"type": "response.output_text.delta", "item_id": item["id"], "output_index": 0, "content_index": 0, "delta": msgText})
			sseEvent(w, "response.output_item.done", map[string]any{"type": "response.output_item.done", "output_index": 0, "item": item})
			sseEvent(w, "response.completed", map[string]any{
				"type": "response.completed",
				"response": map[string]any{
					"id": fmt.Sprintf("resp_%d", idx), "status": "completed", "output": []any{item},
					"usage": map[string]any{"input_tokens": 200, "output_tokens": 20, "total_tokens": 220},
				},
			})
		}))
		defer srv.Close()

		cfgToml := fmt.Sprintf("model = \"gpt-5.4\"\nmodel_provider = \"mock\"\n\n[model_providers.mock]\nname = \"Mock\"\nbase_url = \"%s/v1\"\nwire_api = \"responses\"\nenv_key = \"OPENAI_API_KEY\"\n", srv.URL)
		if err := os.WriteFile(filepath.Join(codexHome, "config.toml"), []byte(cfgToml), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CODEX_HOME", codexHome)
		t.Setenv("OPENAI_API_KEY", "sk-mock-codex")

		drv := external.NewCodexDriver()
		defer func() { _ = drv.ClosePool(context.Background()) }()
		stateDir := t.TempDir()
		sup, err := supervisor.NewProcessSupervisor(stateDir, "test-epoch")
		if err != nil {
			t.Fatal(err)
		}
		deps := harness.DriverDeps{Supervisor: sup}
		sess, err := drv.Open(t.Context(), contracts.OpenSessionOptions{
			SessionID:     "sess-codex-0147",
			WorkspaceRoot: workDir,
			EffectiveCWD:  workDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			IsolationMode: contracts.HarnessIsolationModePassthrough,
			HarnessOptions: map[string]string{
				"permission_mode": "yolo",
			},
		}, &contracts.HarnessConfigEntry{
			Enabled:       true,
			BinaryPath:    binPath,
			IsolationMode: contracts.HarnessIsolationModePassthrough,
		}, deps)
		if err != nil {
			t.Fatalf("open real codex session: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		store, err := storage.Open(filepath.Join(t.TempDir(), "codex-e2e.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()
		rec := &contracts.SessionRecord{
			SessionID:     "sess-codex-0147",
			WorkspaceRoot: workDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		}
		if err := store.CreateSession(t.Context(), rec); err != nil {
			t.Fatal(err)
		}
		actor := daemon.NewSessionActor(daemon.SessionActorConfig{
			Session: rec,
			Store:   store,
			Harness: sess,
		})
		defer func() { _ = actor.Close(context.Background()) }()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		client := daemon.ClientIdentity{Kind: "desktop", ID: "desk-0147"}

		ackA, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: "cmd-codex-A",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
					Content: &corev1.SubmitTurnCommand{Prompt: "Task A: compare 3 files"},
				},
			},
		}, client)
		if err != nil {
			t.Fatalf("start A on real codex: %v", err)
		}
		turnT := ackA.GetTurnId()

		waitFileExists(t, r1Done, 15*time.Second)
		waitFileExists(t, r2Started, 15*time.Second)

		// 先排队 C，再直接插入 B。
		if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: "cmd-codex-C",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE,
					Content: &corev1.SubmitTurnCommand{Prompt: "[QUEUE-C] summarize duration"},
				},
			},
		}, client); err != nil {
			t.Fatalf("enqueue C on real codex: %v", err)
		}
		insAck, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: "cmd-codex-B",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent:         corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
					ExpectedTurnId: &turnT,
					Content:        &corev1.SubmitTurnCommand{Prompt: "[INSERT-B] list diffs only"},
				},
			},
		}, client)
		if err != nil || insAck.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING {
			t.Fatalf("insert B on real codex failed: ack=%+v err=%v", insAck, err)
		}

		// 等待 350ms 核实：R2 阻塞期间 M2 未发出且 steer_committed 尚未提前落盘！
		time.Sleep(350 * time.Millisecond)
		reqMu.Lock()
		reqsBeforeRelease := len(capturedReqs)
		reqMu.Unlock()
		if reqsBeforeRelease != 1 {
			t.Fatalf("real codex fired M2 early while R2 was blocked: reqs=%d", reqsBeforeRelease)
		}
		evsPre, _ := store.ListEventsAfter(t.Context(), rec.SessionID, 0, 200)
		for _, ev := range evsPre {
			if ev.EventType == "steer_committed" {
				t.Fatalf("real codex emitted steer_committed before R2 finished (seq=%d)", ev.Seq)
			}
		}

		// 放行 R2，等待整轮 T 及排队轮 T2 均结算。
		if err := os.WriteFile(r2Gate, []byte("go"), 0o600); err != nil {
			t.Fatal(err)
		}
		evs := waitActorEventCount(t, store, rec.SessionID, func(ev *contracts.StoredEvent) bool {
			return ev.EventType == "turn_settled"
		}, 2, 20*time.Second)

		reqMu.Lock()
		reqs := append([]string(nil), capturedReqs...)
		reqMu.Unlock()
		if len(reqs) != 3 {
			t.Fatalf("expected 3 HTTP model calls (M1, M2 in T; M1 in T2), got %d", len(reqs))
		}
		m2 := reqs[1]
		for _, want := range []string{"MARKER_R1", "MARKER_R2", "MARKER_R3", "[INSERT-B] list diffs only"} {
			if !strings.Contains(m2, want) {
				t.Fatalf("real codex M2 missing %q", want)
			}
		}
		if strings.Contains(m2, "[QUEUE-C]") {
			t.Fatalf("real codex M2 leaked queued C")
		}
		if !strings.Contains(reqs[2], "[QUEUE-C] summarize duration") {
			t.Fatalf("real codex T2 missing queued C")
		}

		var lastToolEndSeq, steerSeq, settledTSeq, turnCSeq uint64
		for _, ev := range evs {
			switch ev.EventType {
			case "tool_call_completed":
				if ev.TurnID == turnT {
					lastToolEndSeq = ev.Seq
				}
			case "steer_committed":
				steerSeq = ev.Seq
			case "turn_settled":
				if ev.TurnID == turnT {
					settledTSeq = ev.Seq
				}
			case "user_turn_committed":
				if ev.TurnID != turnT {
					turnCSeq = ev.Seq
				}
			}
		}
		if !(lastToolEndSeq > 0 && lastToolEndSeq < steerSeq && steerSeq < settledTSeq && settledTSeq < turnCSeq) {
			t.Fatalf("real codex event sequence invalid: lastToolEnd=%d steer=%d settledT=%d turnC=%d",
				lastToolEndSeq, steerSeq, settledTSeq, turnCSeq)
		}
		t.Logf("REAL CODEX E2E TRACE OK: turnT=%s lastToolEndSeq=%d steerSeq=%d settledTSeq=%d turnCSeq=%d httpReqs=%d",
			turnT, lastToolEndSeq, steerSeq, settledTSeq, turnCSeq, len(reqs))
	})

	t.Run("real_pi_queue_to_insert_and_interrupt_before_consume", func(t *testing.T) {
		binPath := resolveLocalBinary("pi")
		if binPath == "" {
			t.Skip("local pi binary not installed")
		}

		workDir := t.TempDir()
		agentDir := t.TempDir()
		r1Done := filepath.Join(workDir, "r1.done")
		r2Started := filepath.Join(workDir, "r2.started")
		r2Gate := filepath.Join(workDir, "r2.gate")

		var (
			reqMu        sync.Mutex
			capturedReqs []string
		)
		sseData := func(w http.ResponseWriter, obj any) {
			raw, _ := json.Marshal(obj)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawBytes, _ := io.ReadAll(r.Body)
			reqMu.Lock()
			capturedReqs = append(capturedReqs, string(rawBytes))
			idx := len(capturedReqs)
			reqMu.Unlock()

			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)

			if idx == 1 {
				toolCalls := []map[string]any{
					{"index": 0, "id": "call_R1", "type": "function", "function": map[string]any{"name": "bash", "arguments": fmt.Sprintf(`{"command":"echo MARKER_R1 && touch %s"}`, r1Done)}},
					{"index": 1, "id": "call_R2", "type": "function", "function": map[string]any{"name": "bash", "arguments": fmt.Sprintf(`{"command":"touch %s; while [ ! -f %s ]; do sleep 0.05; done; echo MARKER_R2"}`, r2Started, r2Gate)}},
					{"index": 2, "id": "call_R3", "type": "function", "function": map[string]any{"name": "bash", "arguments": `{"command":"echo MARKER_R3"}`}},
				}
				sseData(w, map[string]any{
					"id": "chatcmpl-1", "object": "chat.completion.chunk", "created": 1700000000, "model": "mock-model",
					"choices": []map[string]any{{"index": 0, "delta": map[string]any{"role": "assistant", "tool_calls": toolCalls}, "finish_reason": nil}},
				})
				sseData(w, map[string]any{
					"id": "chatcmpl-1", "object": "chat.completion.chunk", "created": 1700000000, "model": "mock-model",
					"choices": []map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": "tool_calls"}},
					"usage":   map[string]any{"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150},
				})
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				return
			}

			sseData(w, map[string]any{
				"id": fmt.Sprintf("chatcmpl-%d", idx), "object": "chat.completion.chunk", "created": 1700000000, "model": "mock-model",
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{"role": "assistant", "content": fmt.Sprintf("FINAL_PI_M%d", idx)}, "finish_reason": nil}},
			})
			sseData(w, map[string]any{
				"id": fmt.Sprintf("chatcmpl-%d", idx), "object": "chat.completion.chunk", "created": 1700000000, "model": "mock-model",
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}},
				"usage":   map[string]any{"prompt_tokens": 200, "completion_tokens": 20, "total_tokens": 220},
			})
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
		}))
		defer srv.Close()

		modelsJSON := fmt.Sprintf(`{"providers":{"mock":{"baseUrl":"%s/v1","apiKey":"sk-mock","api":"openai-completions","models":[{"id":"mock-model","name":"Mock Model","contextWindow":128000,"maxTokens":4096}]}}}`, srv.URL)
		if err := os.WriteFile(filepath.Join(agentDir, "models.json"), []byte(modelsJSON), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(agentDir, "settings.json"), []byte(`{"defaultProvider":"mock","defaultModel":"mock-model"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PI_CODING_AGENT_DIR", agentDir)

		drv := external.NewPiDriver()
		stateDir := t.TempDir()
		sup, err := supervisor.NewProcessSupervisor(stateDir, "test-epoch")
		if err != nil {
			t.Fatal(err)
		}
		deps := harness.DriverDeps{Supervisor: sup}
		sess, err := drv.Open(t.Context(), contracts.OpenSessionOptions{
			SessionID:     "sess-pi-0147",
			WorkspaceRoot: workDir,
			EffectiveCWD:  workDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
			ModelProvider: "mock",
			ModelID:       "mock-model",
			IsolationMode: contracts.HarnessIsolationModePassthrough,
			HarnessOptions: map[string]string{
				"permission_mode": "yolo",
			},
		}, &contracts.HarnessConfigEntry{
			Enabled:       true,
			BinaryPath:    binPath,
			IsolationMode: contracts.HarnessIsolationModePassthrough,
		}, deps)
		if err != nil {
			t.Fatalf("open real pi session: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		store, err := storage.Open(filepath.Join(t.TempDir(), "pi-e2e.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()
		rec := &contracts.SessionRecord{
			SessionID:     "sess-pi-0147",
			WorkspaceRoot: workDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		}
		if err := store.CreateSession(t.Context(), rec); err != nil {
			t.Fatal(err)
		}
		actor := daemon.NewSessionActor(daemon.SessionActorConfig{
			Session: rec,
			Store:   store,
			Harness: sess,
		})
		defer func() { _ = actor.Close(context.Background()) }()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		client := daemon.ClientIdentity{Kind: "desktop", ID: "desk-0147"}

		ackA, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: "cmd-pi-A",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
					Content: &corev1.SubmitTurnCommand{Prompt: "Task A: compare 3 files"},
				},
			},
		}, client)
		if err != nil {
			t.Fatalf("start A on real pi: %v", err)
		}
		turnT := ackA.GetTurnId()

		waitFileExists(t, r1Done, 15*time.Second)
		waitFileExists(t, r2Started, 15*time.Second)

		// 先排队 C、再排队 B，随后点击「插入当前轮」(insert_now_delivery_id) 把 B 转为同轮插入！
		if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: "cmd-pi-C",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE,
					Content: &corev1.SubmitTurnCommand{Prompt: "[QUEUE-C] summarize duration"},
				},
			},
		}, client); err != nil {
			t.Fatalf("enqueue C on real pi: %v", err)
		}
		if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: "cmd-pi-B",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE,
					Content: &corev1.SubmitTurnCommand{Prompt: "[INSERT-B] list diffs only"},
				},
			},
		}, client); err != nil {
			t.Fatalf("enqueue B on real pi: %v", err)
		}
		insAck, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: "mgr-pi-insert-B",
			Command: &corev1.SendSessionCommandRequest_ManageDelivery{
				ManageDelivery: &corev1.ManageDeliveryCommand{
					InsertNowDeliveryId: "cmd-pi-B",
				},
			},
		}, client)
		if err != nil || insAck.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING {
			t.Fatalf("queue-to-insert B on real pi failed: ack=%+v err=%v", insAck, err)
		}

		// R2 阻塞期间：M2 不得提前触发，且不得提前落盘 steer_committed。
		time.Sleep(350 * time.Millisecond)
		reqMu.Lock()
		reqsBeforeRelease := len(capturedReqs)
		reqMu.Unlock()
		if reqsBeforeRelease != 1 {
			t.Fatalf("real pi fired M2 early while R2 was blocked: reqs=%d", reqsBeforeRelease)
		}
		evsPre, _ := store.ListEventsAfter(t.Context(), rec.SessionID, 0, 200)
		for _, ev := range evsPre {
			if ev.EventType == "steer_committed" {
				t.Fatalf("real pi emitted steer_committed before R2 finished (seq=%d)", ev.Seq)
			}
		}

		// 放行 R2，等待 T 和 T2 均结算。
		if err := os.WriteFile(r2Gate, []byte("go"), 0o600); err != nil {
			t.Fatal(err)
		}
		evs := waitActorEventCount(t, store, rec.SessionID, func(ev *contracts.StoredEvent) bool {
			return ev.EventType == "turn_settled"
		}, 2, 20*time.Second)

		reqMu.Lock()
		reqs := append([]string(nil), capturedReqs...)
		reqMu.Unlock()
		if len(reqs) != 3 {
			t.Fatalf("expected 3 HTTP model calls (M1, M2 in T; M1 in T2), got %d", len(reqs))
		}
		m2 := reqs[1]
		for _, want := range []string{"MARKER_R1", "MARKER_R2", "MARKER_R3", "[INSERT-B] list diffs only"} {
			if !strings.Contains(m2, want) {
				t.Fatalf("real pi M2 missing %q", want)
			}
		}
		if strings.Contains(m2, "[QUEUE-C]") {
			t.Fatalf("real pi M2 leaked queued C")
		}
		if !strings.Contains(reqs[2], "[QUEUE-C] summarize duration") {
			t.Fatalf("real pi T2 missing queued C")
		}

		var lastToolEndSeq, steerSeq, settledTSeq, turnCSeq uint64
		for _, ev := range evs {
			switch ev.EventType {
			case "tool_call_completed":
				if ev.TurnID == turnT {
					lastToolEndSeq = ev.Seq
				}
			case "steer_committed":
				steerSeq = ev.Seq
			case "turn_settled":
				if ev.TurnID == turnT {
					settledTSeq = ev.Seq
				}
			case "user_turn_committed":
				if ev.TurnID != turnT {
					turnCSeq = ev.Seq
				}
			}
		}
		if !(lastToolEndSeq > 0 && lastToolEndSeq < steerSeq && steerSeq < settledTSeq && settledTSeq < turnCSeq) {
			t.Fatalf("real pi event sequence invalid: lastToolEnd=%d steer=%d settledT=%d turnC=%d",
				lastToolEndSeq, steerSeq, settledTSeq, turnCSeq)
		}
		t.Logf("REAL PI E2E TRACE OK: turnT=%s lastToolEndSeq=%d steerSeq=%d settledTSeq=%d turnCSeq=%d httpReqs=%d",
			turnT, lastToolEndSeq, steerSeq, settledTSeq, turnCSeq, len(reqs))
	})
}
