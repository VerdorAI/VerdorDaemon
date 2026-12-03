package mcpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type hungExternalClient struct{}

func (hungExternalClient) ListTools(ctx context.Context) ([]ExternalToolSchema, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (hungExternalClient) CallTool(ctx context.Context, _, _ string) (contracts.MCPToolCallResult, error) {
	<-ctx.Done()
	return contracts.MCPToolCallResult{}, ctx.Err()
}
func (hungExternalClient) Close(context.Context) error { return nil }

func TestToolsCallBuiltinNotBlockedByHungExternalMCP(t *testing.T) {
	ctx := context.Background()
	router := NewRouter()

	if err := router.RegisterTool(contracts.MCPToolDefinition{
		Name:   "verdor_read_skill",
		Source: "builtin",
	}, func(_ context.Context, _ contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{Content: "skill-body-ok"}, nil
	}); err != nil {
		t.Fatalf("RegisterTool: %v", err)
	}

	extPool := NewExternalMCPPool(ExternalPoolOptions{
		Configs: []contracts.McpServerConfig{
			{Name: "hung_srv", Transport: "stdio", Command: "noop", Enabled: true},
		},
		ClientFactory: func(_ context.Context, _ contracts.McpServerConfig) (ExternalMCPClient, error) {
			return hungExternalClient{}, nil
		},
		ListTimeout: 3 * time.Second,
	})
	defer func() { _ = extPool.Close(ctx) }()

	if err := router.RegisterProvider(ToolProviderEntry{
		Name:     "external_mcp",
		Prefix:   ExternalMCPToolPrefix,
		Provider: extPool,
		Executor: extPool,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}

	srv, err := NewServer(ServerOptions{Router: router})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	spec, err := srv.IssueSession("sess-fast")
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	start := time.Now()
	reqBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"verdor_read_skill","arguments":{}}}`
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, spec.EndpointURL, strings.NewReader(reqBody))
	httpReq.Header.Set("Authorization", "Bearer "+spec.Token)
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("POST tools/call: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	elapsed := time.Since(start)
	if elapsed > 1*time.Second {
		t.Fatalf("builtin tools/call was blocked by hung external MCP (elapsed=%v)", elapsed)
	}
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(raw), "skill-body-ok") {
		t.Fatalf("unexpected tools/call response: %s", string(raw))
	}
}

type flakyExternalClient struct {
	failOnce atomic.Bool
	blockCh  chan struct{}
	entered  chan struct{}
	closed   atomic.Bool
}

func (c *flakyExternalClient) ListTools(_ context.Context) ([]ExternalToolSchema, error) {
	if c.failOnce.CompareAndSwap(true, false) {
		return nil, errors.New("external stdio mcp stdout closed")
	}
	return []ExternalToolSchema{{Name: "ping", Description: "pong"}}, nil
}

func (c *flakyExternalClient) CallTool(_ context.Context, _, _ string) (contracts.MCPToolCallResult, error) {
	if c.entered != nil {
		select {
		case c.entered <- struct{}{}:
		default:
		}
	}
	if c.blockCh != nil {
		<-c.blockCh
	}
	if c.failOnce.CompareAndSwap(true, false) {
		return contracts.MCPToolCallResult{}, errors.New("broken pipe: external stdio mcp client closed")
	}
	return contracts.MCPToolCallResult{Content: "pong"}, nil
}

func (c *flakyExternalClient) Close(_ context.Context) error {
	c.closed.Store(true)
	return nil
}

func TestExternalMCPPoolEvictsDeadClientAndReapSkipsInFlight(t *testing.T) {
	ctx := context.Background()
	var (
		mu          sync.Mutex
		now         = time.Now()
		createCount atomic.Int32
		firstClient = &flakyExternalClient{
			blockCh: make(chan struct{}),
			entered: make(chan struct{}, 1),
		}
	)

	pool := NewExternalMCPPool(ExternalPoolOptions{
		Configs: []contracts.McpServerConfig{
			{Name: "srv1", Transport: "stdio", Command: "noop", Enabled: true},
		},
		IdleTTL: time.Minute,
		NowFunc: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
		ClientFactory: func(_ context.Context, _ contracts.McpServerConfig) (ExternalMCPClient, error) {
			if createCount.Add(1) == 1 {
				return firstClient, nil
			}
			return &flakyExternalClient{}, nil
		},
	})
	defer func() { _ = pool.Close(ctx) }()

	// 1. 发起一个阻塞中的在途调用，推进时钟超过 IdleTTL 后调用 ReapIdle，不得回收在途客户端。
	callDone := make(chan error, 1)
	go func() {
		_, err := pool.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: "sess-1",
			ToolName:  "mcp__srv1__ping",
		})
		callDone <- err
	}()

	<-firstClient.entered
	mu.Lock()
	now = now.Add(5 * time.Minute)
	mu.Unlock()

	if reaped := pool.ReapIdle(ctx); reaped != 0 {
		t.Fatalf("ReapIdle must skip clients with inFlight > 0, reaped=%d", reaped)
	}
	if firstClient.closed.Load() {
		t.Fatalf("in-flight client must not be closed by ReapIdle")
	}
	close(firstClient.blockCh)
	if err := <-callDone; err != nil {
		t.Fatalf("in-flight CallTool failed: %v", err)
	}

	// 2. 模拟底层断连错误：CallTool 失败后应自动淘汰坏客户端，下次调用重新创建新实例并成功。
	firstClient.failOnce.Store(true)
	if _, err := pool.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: "sess-1",
		ToolName:  "mcp__srv1__ping",
	}); err == nil {
		t.Fatalf("expected terminal error from flaky client")
	}
	if !firstClient.closed.Load() {
		t.Fatalf("dead client must be evicted and closed")
	}

	res, err := pool.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: "sess-1",
		ToolName:  "mcp__srv1__ping",
	})
	if err != nil || res.Content != "pong" {
		t.Fatalf("expected reconnect on next call, got res=%+v err=%v", res, err)
	}
	if createCount.Load() != 2 {
		t.Fatalf("expected client factory invoked twice (initial + reconnect), got %d", createCount.Load())
	}
}

func TestHTTPMCPClientSSEMatchesRequestIDAndPaginatesTools(t *testing.T) {
	ctx := context.Background()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params map[string]any  `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Method == "notifications/initialized" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		// 先输出一个无 id 的进度通知帧和一个不同 id 的干扰帧，再输出匹配请求 id 的真正响应帧。
		_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progress\":50}}\n\n")
		_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":9999,\"result\":{\"wrong\":true}}\n\n")
		switch req.Method {
		case "initialize":
			_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"protocolVersion\":\"2025-03-26\"}}\n\n", string(req.ID))
		case "tools/list":
			cursor, _ := req.Params["cursor"].(string)
			if cursor == "" {
				_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"tools\":[{\"name\":\"t1\"}],\"nextCursor\":\"p2\"}}\n\n", string(req.ID))
			} else {
				_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"tools\":[{\"name\":\"t2\"}]}}\n\n", string(req.ID))
			}
		}
	}))
	defer ts.Close()

	client, err := NewHTTPMCPClient(ctx, contracts.McpServerConfig{
		Name:      "sse_paged",
		Transport: "http",
		URL:       ts.URL,
		Enabled:   true,
	})
	if err != nil {
		t.Fatalf("NewHTTPMCPClient: %v", err)
	}
	defer func() { _ = client.Close(ctx) }()

	tools, err := client.ListTools(ctx)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(tools) != 2 || tools[0].Name != "t1" || tools[1].Name != "t2" {
		t.Fatalf("expected paginated tools [t1, t2], got %+v", tools)
	}
}

type blockingWriteCloser struct {
	started chan struct{}
	unblock chan struct{}
	once    sync.Once
}

func (b *blockingWriteCloser) Write(p []byte) (int, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	<-b.unblock
	return 0, io.ErrClosedPipe
}

func (b *blockingWriteCloser) Close() error {
	b.once.Do(func() { close(b.unblock) })
	return nil
}

func TestStdioMCPClientCloseUnblocksStuckWrite(t *testing.T) {
	bw := &blockingWriteCloser{
		started: make(chan struct{}, 1),
		unblock: make(chan struct{}),
	}
	pr, pw := io.Pipe()
	c := &stdioMCPClient{
		cmd:      &exec.Cmd{},
		stdin:    bw,
		stdout:   pr,
		pending:  make(map[int64]chan jsonRPCResponse),
		readDone: make(chan struct{}),
		waitDone: make(chan struct{}),
	}
	close(c.waitDone)
	go c.readLoop()

	writeErrCh := make(chan error, 1)
	go func() {
		writeErrCh <- c.writeMessage(map[string]any{"big": bytes.Repeat([]byte("a"), 16)})
	}()
	<-bw.started

	closeDone := make(chan struct{})
	go func() {
		_ = pw.Close()
		_ = c.Close(context.Background())
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("stdioMCPClient.Close deadlocked while writeMessage held writeMu")
	}
	if err := <-writeErrCh; err == nil {
		t.Fatalf("expected stuck writeMessage to fail after Close")
	}
}
