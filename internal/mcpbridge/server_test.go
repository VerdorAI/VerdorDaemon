package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestServerHasSeenTokenLifecycle(t *testing.T) {
	ctx := context.Background()
	router := NewRouter()
	if err := router.RegisterTool(contracts.MCPToolDefinition{
		Name:            "ping_probe",
		Description:     "Probe tool",
		InputSchemaJSON: `{"type":"object","properties":{}}`,
		Source:          "builtin",
	}, func(_ context.Context, _ contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{Content: "pong"}, nil
	}); err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(ServerOptions{Router: router})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	spec1, err := srv.IssueSession("sess-probe-1")
	if err != nil {
		t.Fatalf("IssueSession 1: %v", err)
	}
	if srv.HasSeenToken(spec1.Token) || spec1.HasSeenToken() {
		t.Fatalf("newly issued token must not be marked seen before HTTP handshake")
	}

	// 401 鉴权失败绝不能置位。
	resp, _ := postMCPRequest(t, spec1.EndpointURL, "Bearer invalid-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
	})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	if srv.HasSeenToken("invalid-token") || srv.HasSeenToken(spec1.Token) {
		t.Fatalf("401 request must not mark any token seen")
	}

	// notification 与 ping 不应误触 seen。
	resp, _ = postMCPRequest(t, spec1.EndpointURL, "Bearer "+spec1.Token, map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/initialized",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 for notification, got %d", resp.StatusCode)
	}
	resp, _ = postMCPRequest(t, spec1.EndpointURL, "Bearer "+spec1.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "ping",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for ping, got %d", resp.StatusCode)
	}
	if srv.HasSeenToken(spec1.Token) {
		t.Fatalf("notification/ping must not mark token seen")
	}

	// 合法 initialize 握手置位 seen。
	resp, _ = postMCPRequest(t, spec1.EndpointURL, "Bearer "+spec1.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for initialize, got %d", resp.StatusCode)
	}
	if !srv.HasSeenToken(spec1.Token) || !spec1.HasSeenToken() {
		t.Fatalf("expected token marked seen after initialize")
	}

	// RevokeSessionIfMatch 不匹配时不清除，匹配时立即清除。
	if srv.RevokeSessionIfMatch("sess-probe-1", "wrong-token") {
		t.Fatalf("mismatched token must not revoke")
	}
	if !srv.HasSeenToken(spec1.Token) {
		t.Fatalf("token must remain seen after mismatched revoke")
	}
	if !srv.RevokeSessionIfMatch("sess-probe-1", spec1.Token) {
		t.Fatalf("expected matching revoke to succeed")
	}
	if srv.HasSeenToken(spec1.Token) || spec1.HasSeenToken() {
		t.Fatalf("revoked token must no longer report seen")
	}

	// tools/list 与 tools/call 各自独立也能标记 seen，且 RevokeSession 清除。
	spec2, err := srv.IssueSession("sess-probe-2")
	if err != nil {
		t.Fatalf("IssueSession 2: %v", err)
	}
	resp, _ = postMCPRequest(t, spec2.EndpointURL, "Bearer "+spec2.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/list",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for tools/list, got %d", resp.StatusCode)
	}
	if !srv.HasSeenToken(spec2.Token) {
		t.Fatalf("expected token 2 marked seen after tools/list")
	}
	srv.RevokeSession("sess-probe-2")
	if srv.HasSeenToken(spec2.Token) {
		t.Fatalf("expected token 2 cleared after RevokeSession")
	}

	spec3, err := srv.IssueSession("sess-probe-3")
	if err != nil {
		t.Fatalf("IssueSession 3: %v", err)
	}
	resp, _ = postMCPRequest(t, spec3.EndpointURL, "Bearer "+spec3.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ping_probe", "arguments": map[string]any{}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for tools/call, got %d", resp.StatusCode)
	}
	if !srv.HasSeenToken(spec3.Token) {
		t.Fatalf("expected token 3 marked seen after tools/call")
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if srv.HasSeenToken(spec3.Token) {
		t.Fatalf("expected token 3 cleared after Close/revokeAll")
	}
}

func TestServerInvalidInitializeParamsDoesNotMarkTokenSeen(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ServerOptions{Router: NewRouter()})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	spec, err := srv.IssueSession("sess-invalid-init")
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	// 鉴权成功但 initialize.params 类型非法（protocolVersion 为数字），必须返回 -32602 且严禁置位 HasSeenToken。
	resp, body := postMCPRequest(t, spec.EndpointURL, "Bearer "+spec.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": 12345},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 JSON-RPC error response, got %d", resp.StatusCode)
	}
	var rpcResp struct {
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &rpcResp); err != nil {
		t.Fatalf("decode rpc response: %v (%s)", err, string(body))
	}
	if rpcResp.Error == nil || rpcResp.Error.Code != rpcErrInvalidParams {
		t.Fatalf("expected JSON-RPC invalid params (%d), got %s", rpcErrInvalidParams, string(body))
	}
	if srv.HasSeenToken(spec.Token) || spec.HasSeenToken() {
		t.Fatalf("invalid initialize params must NOT mark token as seen")
	}

	// 合法 initialize 后才应置位 HasSeenToken。
	resp, _ = postMCPRequest(t, spec.EndpointURL, "Bearer "+spec.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for valid initialize, got %d", resp.StatusCode)
	}
	if !srv.HasSeenToken(spec.Token) || !spec.HasSeenToken() {
		t.Fatalf("expected token marked seen after valid initialize")
	}
}
