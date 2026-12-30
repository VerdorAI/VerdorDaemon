package mcpbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 外部 MCP 客户端接口与协议数据结构
// ==============================

// ExternalToolSchema 描述从单个托管外部 MCP Server 发现的原始工具定义。
type ExternalToolSchema struct {
	Name            string
	Description     string
	InputSchemaJSON string
}

// ExternalMCPClient 抽象单个常驻外部 MCP Server 的协议客户端（支持 stdio 与 http/sse）。
type ExternalMCPClient interface {
	// ListTools 枚举该外部 MCP Server 当前暴露的全部工具定义。
	ListTools(ctx context.Context) ([]ExternalToolSchema, error)
	// CallTool 向外部 MCP Server 转发指定工具调用并返回标准文本结果。
	CallTool(ctx context.Context, toolName string, argumentsJSON string) (contracts.MCPToolCallResult, error)
	// Close 优雅关闭底层子进程或 HTTP 连接资源。
	Close(ctx context.Context) error
}

// ExternalClientFactory 根据外部 MCP 配置构造并完成协议握手的常驻客户端实例。
type ExternalClientFactory func(ctx context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, error)

// DefaultExternalClientFactory 根据 cfg.Transport 创建标准的 stdio 或 http/sse 外部 MCP 客户端。
func DefaultExternalClientFactory(ctx context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, error) {
	return newDefaultExternalClientWithProxy(ctx, cfg, nil, nil)
}

// NewExternalClientFactoryWithProxy 返回绑定统一网络代理管理器的外部 MCP 客户端工厂（nil-safe）。
// 工厂内部复用单份 ProfileApp 动态传输层，避免每次重连向 netproxy.Manager 重复注册变更监听。
func NewExternalClientFactoryWithProxy(proxyMgr *netproxy.Manager) ExternalClientFactory {
	var sharedTr http.RoundTripper
	if proxyMgr != nil {
		sharedTr = proxyMgr.Transport(netproxy.ProfileApp, 0)
	}
	return func(ctx context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, error) {
		return newDefaultExternalClientWithProxy(ctx, cfg, proxyMgr, sharedTr)
	}
}

func newDefaultExternalClientWithProxy(
	ctx context.Context,
	cfg contracts.McpServerConfig,
	proxyMgr *netproxy.Manager,
	sharedTransport http.RoundTripper,
) (ExternalMCPClient, error) {
	transport := strings.ToLower(strings.TrimSpace(cfg.Transport))
	switch transport {
	case "", "stdio":
		return NewStdioMCPClientWithProxy(ctx, cfg, proxyMgr)
	case "http", "sse", "streamable_http":
		return newHTTPMCPClientWithTransport(ctx, cfg, proxyMgr, sharedTransport)
	default:
		return nil, fmt.Errorf("%w: unsupported external mcp transport %q for server %q", contracts.ErrInvalidArgument, cfg.Transport, cfg.Name)
	}
}

// ==============================
// stdio 外部 MCP 客户端实现
// ==============================

type stdioMCPClient struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	stdout    io.ReadCloser
	startedAt time.Time

	writeMu sync.Mutex
	nextID  atomic.Int64
	closing atomic.Bool

	pendingMu sync.Mutex
	pending   map[int64]chan jsonRPCResponse
	closed    bool
	readDone  chan struct{}
	waitDone  chan struct{}
	closeOnce sync.Once
}

// NewStdioMCPClient 启动外部 stdio MCP 子进程并完成 JSON-RPC 2.0 initialize 握手。
func NewStdioMCPClient(ctx context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, error) {
	return NewStdioMCPClientWithProxy(ctx, cfg, nil)
}

// NewStdioMCPClientWithProxy 按 ScopeApp 网络代理策略启动外部 stdio MCP 子进程并完成 JSON-RPC 2.0 握手（nil-safe）。
// 无论 cfg.Env 是否为空，均强制经 ApplyProcessEnv(ScopeApp) -> cfg.Env -> FinalizeChildEnv 构造子进程环境。
func NewStdioMCPClientWithProxy(ctx context.Context, cfg contracts.McpServerConfig, proxyMgr *netproxy.Manager) (ExternalMCPClient, error) {
	command := strings.TrimSpace(cfg.Command)
	if command == "" {
		return nil, fmt.Errorf("%w: stdio mcp server %q requires non-empty command", contracts.ErrInvalidArgument, cfg.Name)
	}

	// 注意：子进程生命周期归属池化客户端而非单次调用 ctx，因此不传 exec.CommandContext，
	// 统一由 Close(ctx) 优雅停止并回收，避免首轮请求取消误杀共享常驻进程。
	cmd := utility.NewHiddenCommand(command, cfg.Args...)
	if cwd := strings.TrimSpace(cfg.Cwd); cwd != "" {
		st, statErr := os.Stat(cwd)
		if statErr != nil || !st.IsDir() {
			return nil, fmt.Errorf("%w: stdio mcp server %q invalid cwd %q", contracts.ErrInvalidArgument, cfg.Name, cwd)
		}
		cmd.Dir = cwd
	}
	cmd.Env = buildStdioMCPEnv(proxyMgr, cfg.Env)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("create stdin pipe for mcp server %q: %w", cfg.Name, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("create stdout pipe for mcp server %q: %w", cfg.Name, err)
	}

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("start stdio mcp server %q: %w", cfg.Name, err)
	}

	c := &stdioMCPClient{
		cmd:       cmd,
		stdin:     stdin,
		stdout:    stdout,
		startedAt: time.Now(),
		pending:   make(map[int64]chan jsonRPCResponse),
		readDone:  make(chan struct{}),
		waitDone:  make(chan struct{}),
	}

	go c.readLoop()
	go func() {
		_ = cmd.Wait()
		close(c.waitDone)
	}()

	if err := c.initialize(ctx); err != nil {
		_ = c.Close(context.Background())
		return nil, fmt.Errorf("initialize stdio mcp server %q: %w", cfg.Name, err)
	}
	return c, nil
}

func (c *stdioMCPClient) processInfo() (pid int, startedUnixMs int64, ok bool) {
	if c == nil || c.closing.Load() || c.cmd == nil || c.cmd.Process == nil || c.cmd.Process.Pid <= 0 {
		return 0, 0, false
	}
	if c.waitDone != nil {
		select {
		case <-c.waitDone:
			return 0, 0, false
		default:
		}
	}
	if !c.startedAt.IsZero() {
		startedUnixMs = c.startedAt.UnixMilli()
	}
	return c.cmd.Process.Pid, startedUnixMs, true
}

func (c *stdioMCPClient) initialize(ctx context.Context) error {
	initParams := map[string]any{
		"protocolVersion": defaultProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "verdor-daemon",
			"version": defaultServerVersion,
		},
	}
	if _, err := c.call(ctx, "initialize", initParams); err != nil {
		return err
	}
	return c.notify("notifications/initialized", map[string]any{})
}

// ListTools 实现 [ExternalMCPClient]，分页拉取外部 stdio MCP 进程暴露的全部工具定义。
func (c *stdioMCPClient) ListTools(ctx context.Context) ([]ExternalToolSchema, error) {
	return listExternalToolsPaginated(ctx, func(callCtx context.Context, params map[string]any) (json.RawMessage, error) {
		return c.call(callCtx, "tools/list", params)
	})
}

// CallTool 实现 [ExternalMCPClient]，向外部 stdio MCP 进程发起一次 tools/call 调用并解析返回结果。
func (c *stdioMCPClient) CallTool(ctx context.Context, toolName string, argumentsJSON string) (contracts.MCPToolCallResult, error) {
	argsPayload, err := decodeArgsObject(argumentsJSON)
	if err != nil {
		return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, nil
	}
	raw, err := c.call(ctx, "tools/call", map[string]any{
		"name":      toolName,
		"arguments": argsPayload,
	})
	if err != nil {
		return contracts.MCPToolCallResult{}, err
	}
	return parseExternalToolCallResult(raw)
}

// Close 实现 [ExternalMCPClient]，幂等关闭外部 stdio MCP 子进程管道并带超时等待进程退出。
func (c *stdioMCPClient) Close(ctx context.Context) error {
	c.closeOnce.Do(func() {
		c.closing.Store(true)
		c.failAllPending(errors.New("external stdio mcp client closed"))
		// 不等待 writeMu 直接关闭 stdin 管道，解除可能因大帧阻塞在 Write 的写协程，避免关闭死锁。
		_ = c.stdin.Close()

		waitTimeout := 2 * time.Second
		if ctx != nil {
			if dl, ok := ctx.Deadline(); ok {
				if rem := time.Until(dl); rem > 0 && rem < waitTimeout {
					waitTimeout = rem
				}
			}
		}

		timer := time.NewTimer(waitTimeout)
		defer timer.Stop()

		select {
		case <-c.waitDone:
		case <-timer.C:
			if c.cmd.Process != nil {
				_ = c.cmd.Process.Kill()
			}
			<-c.waitDone
		}
		<-c.readDone
	})
	return nil
}

func (c *stdioMCPClient) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := c.nextID.Add(1)
	respCh := make(chan jsonRPCResponse, 1)

	c.pendingMu.Lock()
	if c.closed {
		c.pendingMu.Unlock()
		return nil, errors.New("external stdio mcp client is closed")
	}
	c.pending[id] = respCh
	c.pendingMu.Unlock()

	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
	}()

	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	if err := c.writeMessage(payload); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case resp, ok := <-respCh:
		if !ok {
			return nil, errors.New("external stdio mcp server closed before responding")
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("external mcp rpc error (%d): %s", resp.Error.Code, resp.Error.Message)
		}
		raw, err := json.Marshal(resp.Result)
		if err != nil {
			return nil, err
		}
		return raw, nil
	}
}

func (c *stdioMCPClient) notify(method string, params any) error {
	return c.writeMessage(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func (c *stdioMCPClient) writeMessage(payload any) error {
	if c.closing.Load() {
		return errors.New("external stdio mcp client is closed")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closing.Load() {
		return errors.New("external stdio mcp client is closed")
	}
	_, err = c.stdin.Write(raw)
	return err
}

func (c *stdioMCPClient) readLoop() {
	defer close(c.readDone)
	defer c.failAllPending(errors.New("external stdio mcp stdout closed"))

	reader := bufio.NewReaderSize(c.stdout, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var msg struct {
					JSONRPC string          `json:"jsonrpc"`
					ID      json.RawMessage `json:"id,omitempty"`
					Result  any             `json:"result,omitempty"`
					Error   *jsonRPCError   `json:"error,omitempty"`
				}
				if uErr := json.Unmarshal(trimmed, &msg); uErr == nil && len(msg.ID) > 0 {
					var numID int64
					if json.Unmarshal(msg.ID, &numID) == nil {
						c.pendingMu.Lock()
						ch, ok := c.pending[numID]
						if ok {
							delete(c.pending, numID)
						}
						c.pendingMu.Unlock()
						if ok {
							ch <- jsonRPCResponse{
								JSONRPC: msg.JSONRPC,
								ID:      msg.ID,
								Result:  msg.Result,
								Error:   msg.Error,
							}
						}
					}
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func (c *stdioMCPClient) failAllPending(err error) {
	c.pendingMu.Lock()
	if c.closed {
		c.pendingMu.Unlock()
		return
	}
	c.closed = true
	for id, ch := range c.pending {
		ch <- jsonRPCResponse{
			JSONRPC: "2.0",
			Error:   &jsonRPCError{Code: rpcErrInternalError, Message: err.Error()},
		}
		delete(c.pending, id)
	}
	c.pendingMu.Unlock()
}

// ==============================
// HTTP / Streamable SSE 外部 MCP 客户端实现
// ==============================

type httpMCPClient struct {
	endpoint   string
	headers    map[string]string
	httpClient *http.Client
	nextID     atomic.Int64

	mu           sync.RWMutex
	mcpSessionID string
}

// NewHTTPMCPClient 构造指向远端或本地 Streamable HTTP / SSE MCP Server 的常驻客户端并完成握手。
func NewHTTPMCPClient(ctx context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, error) {
	return newHTTPMCPClientWithTransport(ctx, cfg, nil, nil)
}

// NewHTTPMCPClientWithProxy 使用 ProfileApp 动态代理 HTTP 客户端构造外部 HTTP / SSE MCP 客户端（nil-safe）。
func NewHTTPMCPClientWithProxy(ctx context.Context, cfg contracts.McpServerConfig, proxyMgr *netproxy.Manager) (ExternalMCPClient, error) {
	return newHTTPMCPClientWithTransport(ctx, cfg, proxyMgr, nil)
}

func newHTTPMCPClientWithTransport(
	ctx context.Context,
	cfg contracts.McpServerConfig,
	proxyMgr *netproxy.Manager,
	sharedTransport http.RoundTripper,
) (ExternalMCPClient, error) {
	endpoint := strings.TrimSpace(cfg.URL)
	if endpoint == "" {
		return nil, fmt.Errorf("%w: http mcp server %q requires non-empty url", contracts.ErrInvalidArgument, cfg.Name)
	}

	timeout := 30 * time.Second
	if cfg.ToolTimeoutSec > 0 {
		timeout = time.Duration(cfg.ToolTimeoutSec) * time.Second
	}
	var customHeaders map[string]string
	if len(cfg.Headers) > 0 {
		customHeaders = make(map[string]string, len(cfg.Headers))
		for k, v := range cfg.Headers {
			key := strings.TrimSpace(k)
			val := strings.TrimSpace(v)
			if key == "" || val == "" {
				continue
			}
			lower := strings.ToLower(key)
			if lower == "host" || lower == "content-length" || lower == "connection" || lower == "transfer-encoding" {
				continue
			}
			customHeaders[key] = val
		}
	}

	var httpClient *http.Client
	switch {
	case sharedTransport != nil:
		httpClient = &http.Client{
			Timeout:   timeout,
			Transport: sharedTransport,
		}
	case proxyMgr != nil:
		httpClient = proxyMgr.HTTPClient(netproxy.ProfileApp, timeout)
	default:
		httpClient = &http.Client{
			Timeout: timeout,
		}
	}

	c := &httpMCPClient{
		endpoint:   endpoint,
		headers:    customHeaders,
		httpClient: httpClient,
	}

	initParams := map[string]any{
		"protocolVersion": defaultProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "verdor-daemon",
			"version": defaultServerVersion,
		},
	}
	if _, err := c.call(ctx, "initialize", initParams); err != nil {
		return nil, fmt.Errorf("initialize http mcp server %q: %w", cfg.Name, err)
	}
	// 发送标准 notifications/initialized（容错不支持通知的旧端点）。
	_ = c.notify(ctx, "notifications/initialized", map[string]any{})
	return c, nil
}

// ListTools 实现 [ExternalMCPClient]，分页拉取远端 HTTP MCP 服务暴露的全部工具定义。
func (c *httpMCPClient) ListTools(ctx context.Context) ([]ExternalToolSchema, error) {
	return listExternalToolsPaginated(ctx, func(callCtx context.Context, params map[string]any) (json.RawMessage, error) {
		return c.call(callCtx, "tools/list", params)
	})
}

// CallTool 实现 [ExternalMCPClient]，向远端 HTTP MCP 服务发起一次 tools/call 调用并解析返回结果。
func (c *httpMCPClient) CallTool(ctx context.Context, toolName string, argumentsJSON string) (contracts.MCPToolCallResult, error) {
	argsPayload, err := decodeArgsObject(argumentsJSON)
	if err != nil {
		return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, nil
	}
	raw, err := c.call(ctx, "tools/call", map[string]any{
		"name":      toolName,
		"arguments": argsPayload,
	})
	if err != nil {
		return contracts.MCPToolCallResult{}, err
	}
	return parseExternalToolCallResult(raw)
}

// Close 实现 [ExternalMCPClient]，关闭底层 HTTP 客户端的空闲长连接。
func (c *httpMCPClient) Close(_ context.Context) error {
	c.httpClient.CloseIdleConnections()
	return nil
}

func (c *httpMCPClient) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := c.nextID.Add(1)
	bodyBytes, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")

	c.mu.RLock()
	sid := c.mcpSessionID
	c.mu.RUnlock()
	if sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if newSID := strings.TrimSpace(resp.Header.Get("Mcp-Session-Id")); newSID != "" {
		c.mu.Lock()
		c.mcpSessionID = newSID
		c.mu.Unlock()
	}

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxRPCRequestBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("external http mcp status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	rpcPayload := respBody
	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		extracted, ok := extractSSEJSONForID(respBody, id)
		if !ok {
			return nil, fmt.Errorf("external sse mcp response contained no matching JSON-RPC frame for id %d", id)
		}
		rpcPayload = extracted
	}

	var rpcResp struct {
		Result json.RawMessage `json:"result,omitempty"`
		Error  *jsonRPCError   `json:"error,omitempty"`
	}
	if err := json.Unmarshal(rpcPayload, &rpcResp); err != nil {
		return nil, fmt.Errorf("decode external http mcp response: %w", err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("external mcp rpc error (%d): %s", rpcResp.Error.Code, rpcResp.Error.Message)
	}
	return rpcResp.Result, nil
}

func (c *httpMCPClient) notify(ctx context.Context, method string, params any) error {
	bodyBytes, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	c.mu.RLock()
	sid := c.mcpSessionID
	c.mu.RUnlock()
	if sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

// ==============================
// 私有响应解码、子进程代理环境与工具结果规整助手
// ==============================

func isMCPProxyEnvKeyFold(k string) bool {
	return strings.EqualFold(k, "HTTP_PROXY") ||
		strings.EqualFold(k, "HTTPS_PROXY") ||
		strings.EqualFold(k, "ALL_PROXY") ||
		strings.EqualFold(k, "NO_PROXY")
}

// buildStdioMCPEnv 按 design/0089 §4.1 构造外置 stdio MCP 子进程环境变量：
// os.Environ() -> proxyMgr.ApplyProcessEnv(ScopeApp) -> cfg.Env 覆写 -> FinalizeChildEnv。
func buildStdioMCPEnv(proxyMgr *netproxy.Manager, cfgEnv map[string]string) []string {
	env := os.Environ()
	if proxyMgr != nil {
		env = proxyMgr.ApplyProcessEnv(env, netproxy.ScopeApp)
	}
	if len(cfgEnv) > 0 {
		keys := make([]string, 0, len(cfgEnv))
		for k := range cfgEnv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			trimmed := strings.TrimSpace(k)
			if trimmed == "" {
				continue
			}
			fold := runtime.GOOS == "windows" || isMCPProxyEnvKeyFold(trimmed)
			filtered := make([]string, 0, len(env)+1)
			for _, kv := range env {
				ek, _, ok := strings.Cut(kv, "=")
				if !ok {
					continue
				}
				if ek == trimmed || (fold && strings.EqualFold(ek, trimmed)) {
					continue
				}
				filtered = append(filtered, kv)
			}
			env = append(filtered, trimmed+"="+cfgEnv[k])
		}
	}
	return netproxy.FinalizeChildEnv(env)
}

const maxToolsListPages = 20

func listExternalToolsPaginated(
	ctx context.Context,
	callFn func(ctx context.Context, params map[string]any) (json.RawMessage, error),
) ([]ExternalToolSchema, error) {
	var (
		all         []ExternalToolSchema
		cursor      string
		seenCursors = make(map[string]struct{})
	)
	for page := 0; page < maxToolsListPages; page++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		raw, err := callFn(ctx, params)
		if err != nil {
			return nil, err
		}
		items, nextCursor, err := parseExternalToolsListPage(raw)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
		nextCursor = strings.TrimSpace(nextCursor)
		if nextCursor == "" {
			break
		}
		if _, dup := seenCursors[nextCursor]; dup {
			break
		}
		seenCursors[nextCursor] = struct{}{}
		cursor = nextCursor
	}
	return all, nil
}

func parseExternalToolsListPage(raw json.RawMessage) ([]ExternalToolSchema, string, error) {
	var parsed struct {
		Tools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"inputSchema"`
		} `json:"tools"`
		NextCursor string `json:"nextCursor"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, "", fmt.Errorf("decode external tools/list result: %w", err)
	}

	out := make([]ExternalToolSchema, 0, len(parsed.Tools))
	for _, t := range parsed.Tools {
		schemaStr := strings.TrimSpace(string(t.InputSchema))
		if schemaStr == "" || schemaStr == "null" {
			schemaStr = defaultEmptyObjectSchema
		}
		out = append(out, ExternalToolSchema{
			Name:            strings.TrimSpace(t.Name),
			Description:     t.Description,
			InputSchemaJSON: schemaStr,
		})
	}
	return out, parsed.NextCursor, nil
}

func parseExternalToolCallResult(raw json.RawMessage) (contracts.MCPToolCallResult, error) {
	var parsed struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return contracts.MCPToolCallResult{
			Content: string(raw),
			IsError: false,
		}, nil
	}

	parts := make([]string, 0, len(parsed.Content))
	for _, block := range parsed.Content {
		if block.Text != "" {
			parts = append(parts, block.Text)
		}
	}
	return contracts.MCPToolCallResult{
		Content: strings.Join(parts, "\n"),
		IsError: parsed.IsError,
	}, nil
}

func decodeArgsObject(argumentsJSON string) (map[string]any, error) {
	trimmed := strings.TrimSpace(argumentsJSON)
	if trimmed == "" || trimmed == "null" {
		return map[string]any{}, nil
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return nil, fmt.Errorf("invalid arguments JSON: %w", err)
	}
	if obj == nil {
		obj = map[string]any{}
	}
	return obj, nil
}

func extractSSEJSONForID(body []byte, expectedID int64) ([]byte, bool) {
	for candidate := range SSEDataFrames(body, maxRPCRequestBytes) {
		var env struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(candidate, &env); err != nil || len(bytes.TrimSpace(env.ID)) == 0 {
			continue
		}
		if jsonRPCIDMatchesInt64(env.ID, expectedID) {
			return candidate, true
		}
	}
	return nil, false
}

func jsonRPCIDMatchesInt64(raw json.RawMessage, expected int64) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var num int64
	if err := json.Unmarshal(trimmed, &num); err == nil {
		return num == expected
	}
	var str string
	if err := json.Unmarshal(trimmed, &str); err == nil {
		return str == fmt.Sprintf("%d", expected)
	}
	return false
}
