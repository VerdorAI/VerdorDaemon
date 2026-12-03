package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/app"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestMCPBridgeShimMissingEnvAndRejectsTokenFlag(t *testing.T) {
	t.Setenv(contracts.EnvMCPBridgeEndpoint, "")
	t.Setenv(contracts.EnvMCPBridgeToken, "")

	var stdout, stderr bytes.Buffer
	err := app.RunCLI(context.Background(), []string{"mcp-bridge", "--session", "sess-1"}, app.DependencyFactory{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err == nil {
		t.Fatalf("expected error when env vars missing")
	}
	if !strings.Contains(stderr.String(), contracts.EnvMCPBridgeEndpoint) || !strings.Contains(stderr.String(), contracts.EnvMCPBridgeToken) {
		t.Fatalf("expected clear stderr message mentioning env vars, got %q", stderr.String())
	}

	// 严禁接受 --token 命令行参数防止 ps 泄露。
	stderr.Reset()
	err = app.RunCLI(context.Background(), []string{"mcp-bridge", "--token", "secret"}, app.DependencyFactory{
		Stdin:  strings.NewReader(""),
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err == nil {
		t.Fatalf("expected unknown --token flag to be rejected")
	}
}

func TestMCPBridgeShimForwarding401NotificationAndLargePayload(t *testing.T) {
	const validToken = "tok_shim_valid_xyz"
	var seenNotifications int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+validToken {
			http.Error(w, "unauthorized session token", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Content-Type") != "application/json" {
			http.Error(w, "missing content-type", http.StatusBadRequest)
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(bytes.TrimSpace(req.ID)) == 0 {
			seenNotifications++
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "verdor_list_skills"},
						{"name": "request_project_mount"},
					},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{
						{"type": "text", "text": string(req.Params)},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("unexpected method"))
		}
	}))
	defer srv.Close()

	// 1. 正常转发 tools/list、notification、以及 > 256 KiB 大 payload tools/call。
	t.Run("normal_notification_and_large_payload", func(t *testing.T) {
		t.Setenv(contracts.EnvMCPBridgeEndpoint, srv.URL)
		t.Setenv(contracts.EnvMCPBridgeToken, validToken)

		largeArg := strings.Repeat("A", 300*1024)
		callFrame, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "verdor_read_skill",
				"arguments": map[string]any{"blob": largeArg},
			},
		})
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
			string(callFrame),
		}, "\n") + "\n"

		var stdout, stderr bytes.Buffer
		err := app.RunCLI(context.Background(), []string{"mcp-bridge", "--session", "sess-ok"}, app.DependencyFactory{
			Stdin:  strings.NewReader(input),
			Stdout: &stdout,
			Stderr: &stderr,
		})
		if err != nil {
			t.Fatalf("mcp-bridge failed: %v (stderr=%s)", err, stderr.String())
		}
		if seenNotifications != 1 {
			t.Fatalf("expected 1 forwarded notification, got %d", seenNotifications)
		}

		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected exactly 2 stdout frames (notification must produce no stdout), got %d: %q", len(lines), stdout.String())
		}

		var listResp struct {
			ID     int `json:"id"`
			Result struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &listResp); err != nil {
			t.Fatalf("unmarshal tools/list response failed: %v", err)
		}
		if listResp.ID != 1 || len(listResp.Result.Tools) != 2 {
			t.Fatalf("unexpected tools/list response: %+v", listResp)
		}

		var callResp struct {
			ID     int `json:"id"`
			Result struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(lines[1]), &callResp); err != nil {
			t.Fatalf("unmarshal large tools/call response failed: %v", err)
		}
		if callResp.ID != 2 || len(callResp.Result.Content) != 1 || !strings.Contains(callResp.Result.Content[0].Text, largeArg) {
			t.Fatalf("large payload was truncated or corrupted")
		}
	})

	// 2. 401 未授权响应：必须返回合法 JSON-RPC error 帧并保留原请求 id。
	t.Run("http_401_returns_jsonrpc_error", func(t *testing.T) {
		t.Setenv(contracts.EnvMCPBridgeEndpoint, srv.URL)
		t.Setenv(contracts.EnvMCPBridgeToken, "wrong-token")

		var stdout, stderr bytes.Buffer
		err := app.RunCLI(context.Background(), []string{"mcp-bridge", "--session", "sess-bad"}, app.DependencyFactory{
			Stdin:  strings.NewReader(`{"jsonrpc":"2.0","id":"req-401","method":"tools/list"}` + "\n"),
			Stdout: &stdout,
			Stderr: &stderr,
		})
		if err != nil {
			t.Fatalf("expected graceful EOF exit even after 401 JSON-RPC error, got %v", err)
		}

		var errFrame struct {
			JSONRPC string `json:"jsonrpc"`
			ID      string `json:"id"`
			Error   *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &errFrame); err != nil {
			t.Fatalf("unmarshal 401 JSON-RPC error frame failed: %v (raw=%q)", err, stdout.String())
		}
		if errFrame.JSONRPC != "2.0" || errFrame.ID != "req-401" || errFrame.Error == nil || errFrame.Error.Code != -32001 || !strings.Contains(errFrame.Error.Message, "401") {
			t.Fatalf("unexpected 401 JSON-RPC error frame: %+v", errFrame)
		}
	})
}
