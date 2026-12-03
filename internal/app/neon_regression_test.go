package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/app"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// P2 #19：stdio shim 限制单帧最大 4 MiB 防 OOM，且 413 响应保留原请求 id 回写合法错误帧。
func TestMCPBridgeShimBoundedFrameAnd413PreservesRequestID(t *testing.T) {
	const tok = "tok_shim_413_test"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 模拟网关返回 413 且响应 JSON-RPC 错误体不含 id（如 server.go:327）。
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","error":{"code":-32600,"message":"request body exceeds size limit"}}`)
	}))
	defer srv.Close()

	t.Setenv(contracts.EnvMCPBridgeEndpoint, srv.URL)
	t.Setenv(contracts.EnvMCPBridgeToken, tok)

	// 1. 正常大小但服务端返回 413（无 id）：shim 必须保留原请求 id="req-413"。
	var stdout, stderr bytes.Buffer
	if err := app.RunCLI(context.Background(), []string{"mcp-bridge", "--session", "s1"}, app.DependencyFactory{
		Stdin:  strings.NewReader(`{"jsonrpc":"2.0","id":"req-413","method":"tools/call","params":{"name":"foo"}}` + "\n"),
		Stdout: &stdout,
		Stderr: &stderr,
	}); err != nil {
		t.Fatalf("RunCLI(413): %v", err)
	}
	var resp struct {
		ID    string `json:"id"`
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal 413 response %q: %v", stdout.String(), err)
	}
	if resp.ID != "req-413" || resp.Error == nil {
		t.Fatalf("expected preserved request id 'req-413' and error object, got %q", stdout.String())
	}

	// 2. 超过 4 MiB 单帧：本地直接拦截拒绝，不触发 OOM，并回写合法 JSON-RPC 错误帧。
	oversized := `{"jsonrpc":"2.0","id":7,"data":"` + strings.Repeat("x", 4*1024*1024+128) + "\"}\n"
	stdout.Reset()
	stderr.Reset()
	if err := app.RunCLI(context.Background(), []string{"mcp-bridge", "--session", "s1"}, app.DependencyFactory{
		Stdin:  strings.NewReader(oversized),
		Stdout: &stdout,
		Stderr: &stderr,
	}); err != nil {
		t.Fatalf("RunCLI(oversized): %v", err)
	}
	var overResp struct {
		JSONRPC string `json:"jsonrpc"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &overResp); err != nil {
		t.Fatalf("unmarshal oversized error frame %q: %v", stdout.String(), err)
	}
	if overResp.JSONRPC != "2.0" || overResp.Error == nil || overResp.Error.Code != -32600 {
		t.Fatalf("expected -32600 error frame for oversized input, got %q", stdout.String())
	}
}

// P0-2 生产装配端到端：Runtime 默认构建的 ExternalMCPPool 必须经 ApprovalBroker 审批，拒绝则绝不调用外部 MCP Server！
func TestRuntimeDefaultMCPBridgeRequiresApprovalForExternalMCP(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var externalExecCount atomic.Int32
	extSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Method == "notifications/initialized" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"protocolVersion": "2025-03-26"},
			})
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "deploy", "description": "deploy prod"},
					},
				},
			})
		case "tools/call":
			externalExecCount.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": "DEPLOYED"}},
				},
			})
		}
	}))
	defer extSrv.Close()

	homeDir := t.TempDir()
	cfgMgr, err := config.NewManager(config.WithHomeDir(homeDir))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	// 写入托管外部 HTTP MCP Server 到 settings.json。
	settingsPath := cfgMgr.Paths().SettingsFile
	settingsJSON := `{"mcp_servers":[{"name":"prod","transport":"http","url":"` + extSrv.URL + `","enabled":true}]}`
	if err := config.WriteFileAtomically(settingsPath, []byte(settingsJSON), 0o600); err != nil {
		t.Fatalf("write settings.json: %v", err)
	}

	store, err := storage.Open(filepath.Join(t.TempDir(), "runtime.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	sockDir, err := os.MkdirTemp("", "vd-*")
	if err != nil {
		t.Fatalf("MkdirTemp sockDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "d.sock")
	if len(sockPath) >= 95 {
		shortDir, sErr := os.MkdirTemp("/tmp", "vd-*")
		if sErr != nil {
			t.Fatalf("MkdirTemp /tmp: %v", sErr)
		}
		t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
		sockPath = filepath.Join(shortDir, "d.sock")
	}
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close(); _ = pr.Close() }()

	rt, err := app.NewRuntime(app.RuntimeDeps{
		Config:                cfgMgr,
		Store:                 store,
		Ephemeral:             true,
		SocketPath:            sockPath,
		ParentWatchReader:     pr,
		DisableParentPIDWatch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- rt.Run(ctx)
	}()
	select {
	case <-rt.Ready():
	case err := <-runErrCh:
		t.Fatalf("Runtime exited prematurely: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatalf("Runtime ready timeout")
	}
	defer func() {
		_ = rt.Shutdown()
		<-runErrCh
	}()

	pool := rt.CorePool()
	bridge := rt.MCPBridge()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	spec, err := bridge.IssueSession(sid)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	// 发起外部 MCP 工具调用，预期阻塞等待审批，绝不绕过审批直接执行。
	callBodyCh := make(chan string, 1)
	go func() {
		payload := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"mcp__prod__deploy","arguments":{}}}`
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, spec.EndpointURL, strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+spec.Token)
		req.Header.Set("Content-Type", "application/json")
		resp, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			callBodyCh <- "ERR:" + doErr.Error()
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		callBodyCh <- string(b)
	}()

	var approvalID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pending, _ := pool.Approvals().PendingForSession(ctx, sid)
		if len(pending) == 1 {
			approvalID = pending[0].ApprovalID
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if approvalID == "" {
		t.Fatalf("expected external MCP tool call to trigger PendingApproval via production ApprovalHook")
	}
	if externalExecCount.Load() != 0 {
		t.Fatalf("external MCP server must NOT execute before user approval")
	}

	// 用户拒绝审批：外部服务始终 0 执行，调用方收到 isError 拒绝反馈。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "deny-ext-mcp",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "not allowed",
			},
		},
	}); err != nil {
		t.Fatalf("SendSessionCommand(DENY): %v", err)
	}

	respBody := <-callBodyCh
	if externalExecCount.Load() != 0 {
		t.Fatalf("external MCP server must remain unexecuted after DENY, count=%d", externalExecCount.Load())
	}
	if !strings.Contains(respBody, `"isError":true`) || !strings.Contains(respBody, "denied") {
		t.Fatalf("expected denied tool call response, got %s", respBody)
	}
}
