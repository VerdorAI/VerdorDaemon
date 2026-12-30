package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPBridge                     = (*Server)(nil)
	_ contracts.MCPBridgeTokenObserver        = (*Server)(nil)
	_ contracts.MCPTurnTokenIssuer            = (*Server)(nil)
	_ contracts.MCPTokenAuthenticator         = (*Server)(nil)
	_ contracts.SessionToolInventoryInspector = (*Server)(nil)
	_ contracts.SubsystemGoroutineCounter     = (*Server)(nil)
)

// ==============================
// 网关配置选项与协议常量
// ==============================

const (
	defaultProtocolVersion = "2025-03-26"
	defaultServerVersion   = "1.0.0"
	maxRPCRequestBytes     = 4 * 1024 * 1024 // 4 MiB 单次 JSON-RPC 请求硬上限
	httpReadHeaderTimeout  = 10 * time.Second
)

// ServerOptions 配置 [NewServer] 所需的路由器、身份元信息与可选工具过滤器。
type ServerOptions struct {
	Router        contracts.MCPToolRouter     // 必填：统一业务工具路由器
	ServerName    string                      // 可选：逻辑服务名（默认 "verdor-core"）
	ServerVersion string                      // 可选：服务版本号（默认 "1.0.0"）
	ShimCommand   string                      // 可选：兼容旧版仅 stdio ACP 客户端的 shim 可执行文件路径
	ToolFilter    contracts.MCPToolFilterFunc // 可选：会话级动态工具过滤钩子
}

// ==============================
// Loopback Streamable HTTP / SSE MCP 网关实现
// ==============================

// Server 实现 [contracts.MCPBridge]，在 127.0.0.1 随机本地端口提供带会话高熵 Token
// 强鉴权的 Streamable HTTP / SSE MCP 网关服务。
type Server struct {
	router        contracts.MCPToolRouter
	serverName    string
	serverVersion string
	shimCommand   string
	tokens        *tokenStore

	mu               sync.RWMutex
	toolFilter       contracts.MCPToolFilterFunc
	endpointURL      string
	listener         net.Listener
	httpServer       *http.Server
	closingCh        chan struct{}
	started          bool
	closed           bool
	activeSSEStreams atomic.Int32
}

// NewServer 构造未启动的 Loopback MCP 网关实例。
func NewServer(opts ServerOptions) (*Server, error) {
	if opts.Router == nil {
		return nil, fmt.Errorf("%w: mcp bridge router cannot be nil", contracts.ErrInvalidArgument)
	}
	serverName := strings.TrimSpace(opts.ServerName)
	if serverName == "" {
		serverName = contracts.DefaultMCPBridgeServerName
	}
	serverVersion := strings.TrimSpace(opts.ServerVersion)
	if serverVersion == "" {
		serverVersion = defaultServerVersion
	}

	return &Server{
		router:        opts.Router,
		serverName:    serverName,
		serverVersion: serverVersion,
		shimCommand:   strings.TrimSpace(opts.ShimCommand),
		tokens:        newTokenStore(),
		toolFilter:    opts.ToolFilter,
	}, nil
}

// EndpointURL 返回网关当前实际监听的 Loopback HTTP/SSE 端点 URL；尚未启动或已关闭时返回空串。
func (s *Server) EndpointURL() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.started || s.closed {
		return ""
	}
	return s.endpointURL
}

// IssueSession 为指定 sessionID 签发 32 字节高熵一次性 Bearer Token 并返回完整连接规格。
// Token 仅写入 MCPBridgeSpec.Token 与 ShimEnv，严禁出现在 ShimArgs 命令行参数中。
func (s *Server) IssueSession(sessionID string) (contracts.MCPBridgeSpec, error) {
	s.mu.RLock()
	closed := s.closed
	endpoint := s.endpointURL
	s.mu.RUnlock()

	if closed {
		return contracts.MCPBridgeSpec{}, fmt.Errorf("%w: mcp bridge server is closed", contracts.ErrPreconditionFailed)
	}

	issued, err := s.tokens.issue(sessionID)
	if err != nil {
		return contracts.MCPBridgeSpec{}, err
	}

	shimEnv := map[string]string{
		contracts.EnvMCPBridgeToken:     issued.Token,
		contracts.EnvMCPBridgeSessionID: issued.SessionID,
	}
	if endpoint != "" {
		shimEnv[contracts.EnvMCPBridgeEndpoint] = endpoint
	}

	return contracts.MCPBridgeSpec{
		EndpointURL:      endpoint,
		Token:            issued.Token,
		SessionID:        issued.SessionID,
		ServerName:       s.serverName,
		ShimCommand:      s.shimCommand,
		ShimArgs:         []string{"mcp-bridge", "--session", issued.SessionID},
		ShimEnv:          shimEnv,
		ObserveTokenSeen: s.HasSeenToken,
	}, nil
}

// RevokeSession 立即吊销指定 sessionID 的会话令牌；重复调用幂等安全。
func (s *Server) RevokeSession(sessionID string) {
	s.tokens.revoke(sessionID)
}

// RevokeSessionIfMatch 仅当 sessionID 当前生效令牌与 token 匹配时执行吊销。
func (s *Server) RevokeSessionIfMatch(sessionID, token string) bool {
	return s.tokens.revokeIfMatch(sessionID, token)
}

// HasSeenToken 返回指定 token 是否已通过 Bearer 鉴权并成功处理过至少一次 HTTP POST JSON-RPC
// 握手或调用（initialize / tools/list / tools/call）。令牌吊销或未回连时返回 false。
func (s *Server) HasSeenToken(token string) bool {
	return s.tokens.hasSeen(token)
}

// Authenticate 校验 Bearer Token 有效性，成功时返回唯一绑定的真实 sessionID 与 true。
func (s *Server) Authenticate(token string) (string, bool) {
	return s.tokens.authenticate(token)
}

// AuthenticateContext 校验 Bearer Token 并解析出包含作用域与轮次绑定信息的完整上下文。
func (s *Server) AuthenticateContext(token string) (contracts.MCPCallAuthContext, bool) {
	return s.tokens.authenticateContext(token)
}

// IssueComputerTurnToken 为指定顶层 Computer Use 回合签发一次性逐轮令牌，绝不影响会话常规令牌（C2）。
func (s *Server) IssueComputerTurnToken(binding contracts.ComputerTurnTokenBinding) (contracts.ComputerTurnCredential, error) {
	s.mu.RLock()
	closed := s.closed
	endpoint := s.endpointURL
	s.mu.RUnlock()

	if closed {
		return contracts.ComputerTurnCredential{}, fmt.Errorf("%w: mcp bridge server is closed", contracts.ErrPreconditionFailed)
	}

	tok, err := s.tokens.issueComputerTurn(binding)
	if err != nil {
		return contracts.ComputerTurnCredential{}, err
	}
	return contracts.ComputerTurnCredential{
		Token:       tok,
		EndpointURL: endpoint,
		Binding:     binding,
	}, nil
}

// RevokeComputerTurnToken 立即吊销指定 (sessionID, turnID) 的逐轮桌面控制令牌。
func (s *Server) RevokeComputerTurnToken(sessionID, turnID string) {
	s.tokens.revokeComputerTurn(sessionID, turnID)
}

// RevokeSessionComputerTurnTokens 立即吊销指定会话名下全部逐轮桌面控制令牌，保留常规会话令牌。
func (s *Server) RevokeSessionComputerTurnTokens(sessionID string) {
	s.tokens.revokeSessionComputerTurns(sessionID)
}

// SetToolFilter 线程安全地注册或替换会话级动态工具过滤函数（nil 表示不做额外过滤）。
func (s *Server) SetToolFilter(fn contracts.MCPToolFilterFunc) {
	s.mu.Lock()
	s.toolFilter = fn
	s.mu.Unlock()
}

// InspectSessionToolInventory 实现 [contracts.SessionToolInventoryInspector]，
// 构造只读会话作用域鉴权上下文，通过路由器的零阻塞缓存路径读取工具定义并统一套用 s.toolFilter，
// 返回供上下文窗口构成计量器使用的工具盘点清单（design/0095）。
func (s *Server) InspectSessionToolInventory(ctx context.Context, sessionID string) ([]contracts.SessionToolInventoryItem, error) {
	if s == nil || s.router == nil {
		return nil, nil
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	authCtx := contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: sid,
	}
	listCtx := contracts.WithMCPCallAuth(ctx, authCtx)

	type cachedToolsLister interface {
		ListToolsCached(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error)
	}
	var (
		tools []contracts.MCPToolDefinition
		err   error
	)
	if cached, ok := s.router.(cachedToolsLister); ok {
		tools, err = cached.ListToolsCached(listCtx, sid)
	} else {
		tools, err = s.router.ListTools(listCtx, sid)
	}
	if err != nil {
		return nil, err
	}

	s.mu.RLock()
	filter := s.toolFilter
	s.mu.RUnlock()
	if filter != nil {
		tools = filter(listCtx, sid, tools)
	}

	out := make([]contracts.SessionToolInventoryItem, 0, len(tools))
	for _, t := range tools {
		sourceKind, sourceID, displayName := classifyToolInventorySource(t)
		schemaJSON := strings.TrimSpace(t.InputSchemaJSON)
		if schemaJSON == "" {
			schemaJSON = defaultEmptyObjectSchema
		}
		out = append(out, contracts.SessionToolInventoryItem{
			Name:            t.Name,
			SourceKind:      sourceKind,
			SourceID:        sourceID,
			DisplayName:     displayName,
			Description:     t.Description,
			InputSchemaJSON: schemaJSON,
			AlwaysLoaded:    isAlwaysLoadedMCPTool(t.Name),
		})
	}
	return out, nil
}

// Start 在 127.0.0.1:0 随机本地端口启动内嵌 HTTP/SSE 网关服务，绝不监听 0.0.0.0。
func (s *Server) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("%w: mcp bridge server is closed", contracts.ErrPreconditionFailed)
	}
	if s.started {
		s.mu.Unlock()
		return nil
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("listen loopback mcp bridge: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", s.handleMCP)

	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: httpReadHeaderTimeout,
	}
	closingCh := make(chan struct{})

	s.listener = ln
	s.httpServer = httpSrv
	s.closingCh = closingCh
	s.endpointURL = fmt.Sprintf("http://%s/mcp", ln.Addr().String())
	s.started = true
	s.mu.Unlock()

	go func() {
		if serveErr := httpSrv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			// 监听异常退出时仅静默终止服务协程；上层可通过健康状态与关闭流程回收。
			_ = serveErr
		}
	}()
	return nil
}

// Close 立即吊销全部会话令牌，通知活跃 SSE 连接退出并优雅关闭本地 HTTP 服务。
func (s *Server) Close(ctx context.Context) error {
	s.tokens.revokeAll()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	httpSrv := s.httpServer
	closingCh := s.closingCh
	s.mu.Unlock()

	if closingCh != nil {
		close(closingCh)
	}
	if httpSrv == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return httpSrv.Shutdown(ctx)
}

// ==============================
// 私有 HTTP / SSE 与 JSON-RPC 2.0 协议处理
// ==============================

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

const (
	rpcErrParseError     = -32700
	rpcErrInvalidRequest = -32600
	rpcErrMethodNotFound = -32601
	rpcErrInvalidParams  = -32602
	rpcErrInternalError  = -32603
)

func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	// 红线：鉴权必须早于任何请求体读取；缺失、非法或已吊销 Token 一律立即返回 401。
	token, ok := extractBearerToken(r.Header.Get("Authorization"))
	if !ok {
		writeUnauthorized(w)
		return
	}
	authCtx, authed := s.AuthenticateContext(token)
	if !authed {
		writeUnauthorized(w)
		return
	}
	authedReq := r.WithContext(contracts.WithMCPCallAuth(r.Context(), authCtx))

	switch authedReq.Method {
	case http.MethodGet:
		s.handleSSEStream(w, authedReq)
	case http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
	case http.MethodPost:
		s.handleJSONRPCPost(w, authedReq, authCtx, token)
	default:
		w.Header().Set("Allow", "GET, POST, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，
// 统计本机 Loopback MCP 网关的监听协程与当前活跃 SSE 长连接协程数（design/0101）。
func (s *Server) EstimatedGoroutineCount() uint32 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	running := s.started && !s.closed
	s.mu.RUnlock()
	var count uint32
	if running {
		count++
	}
	if active := s.activeSSEStreams.Load(); active > 0 {
		count += uint32(active)
	}
	return count
}

func (s *Server) handleSSEStream(w http.ResponseWriter, r *http.Request) {
	s.activeSSEStreams.Add(1)
	defer s.activeSSEStreams.Add(-1)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	flusher, canFlush := w.(http.Flusher)
	_, _ = io.WriteString(w, ": verdor-mcp-bridge connected\n\n")
	if canFlush {
		flusher.Flush()
	}

	s.mu.RLock()
	closingCh := s.closingCh
	s.mu.RUnlock()

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-closingCh:
			return
		case <-ticker.C:
			_, _ = io.WriteString(w, ": heartbeat\n\n")
			if canFlush {
				flusher.Flush()
			}
		}
	}
}

func (s *Server) handleJSONRPCPost(w http.ResponseWriter, r *http.Request, authCtx contracts.MCPCallAuthContext, token string) {
	limited := io.LimitReader(r.Body, maxRPCRequestBytes+1)
	rawBody, err := io.ReadAll(limited)
	if err != nil {
		writeJSONRPC(w, http.StatusBadRequest, jsonRPCResponse{
			JSONRPC: "2.0",
			Error:   &jsonRPCError{Code: rpcErrParseError, Message: "failed to read request body"},
		})
		return
	}
	if len(rawBody) > maxRPCRequestBytes {
		writeJSONRPC(w, http.StatusRequestEntityTooLarge, jsonRPCResponse{
			JSONRPC: "2.0",
			Error:   &jsonRPCError{Code: rpcErrInvalidRequest, Message: "request body exceeds size limit"},
		})
		return
	}

	var req jsonRPCRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSONRPC(w, http.StatusBadRequest, jsonRPCResponse{
			JSONRPC: "2.0",
			Error:   &jsonRPCError{Code: rpcErrParseError, Message: "invalid JSON-RPC payload"},
		})
		return
	}
	if req.JSONRPC != "" && req.JSONRPC != "2.0" {
		writeJSONRPC(w, http.StatusBadRequest, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: rpcErrInvalidRequest, Message: "unsupported jsonrpc version"},
		})
		return
	}

	// JSON-RPC 通知消息（如 notifications/initialized）按 Streamable HTTP 规范返回 202 Accepted。
	if isNotificationRequest(req) {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	switch req.Method {
	case "initialize":
		s.handleInitialize(w, req, token)
	case "ping":
		writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{},
		})
	case "tools/list":
		s.handleToolsList(w, r.Context(), req, authCtx, token)
	case "tools/call":
		s.handleToolsCall(w, r.Context(), req, authCtx, token)
	default:
		writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: rpcErrMethodNotFound, Message: fmt.Sprintf("method %q not found", req.Method)},
		})
	}
}

func (s *Server) handleInitialize(w http.ResponseWriter, req jsonRPCRequest, token string) {
	var params struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	if trimmed := strings.TrimSpace(string(req.Params)); trimmed != "" && trimmed != "null" {
		if err := json.Unmarshal(req.Params, &params); err != nil {
			writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &jsonRPCError{Code: rpcErrInvalidParams, Message: "invalid initialize params"},
			})
			return
		}
	}

	protocolVersion := defaultProtocolVersion
	switch strings.TrimSpace(params.ProtocolVersion) {
	case "2024-11-05", "2025-03-26", "2025-06-18":
		protocolVersion = strings.TrimSpace(params.ProtocolVersion)
	}

	s.tokens.markSeen(token)

	result := map[string]any{
		"protocolVersion": protocolVersion,
		"capabilities": map[string]any{
			"tools": map[string]any{
				"listChanged": true,
			},
		},
		"serverInfo": map[string]any{
			"name":    s.serverName,
			"version": s.serverVersion,
		},
	}
	writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result:  result,
	})
}

type mcpToolWireItem struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema"`
	Meta        map[string]any  `json:"_meta,omitempty"`
}

func isAlwaysLoadedMCPTool(name string) bool {
	return name == ToolNameListSkills || name == ToolNameReadSkill
}

func classifyToolInventorySource(t contracts.MCPToolDefinition) (sourceKind, sourceID, displayName string) {
	src := strings.ToLower(strings.TrimSpace(t.Source))
	name := strings.TrimSpace(t.Name)
	switch {
	case src == "plugin" || strings.HasPrefix(name, "plugin__"):
		pid := strings.TrimSpace(t.SourceID)
		if pid == "" {
			if rest, ok := strings.CutPrefix(name, "plugin__"); ok {
				if p, _, hasTool := strings.Cut(rest, "__"); hasTool && p != "" {
					pid = p
				}
			}
		}
		disp := strings.TrimSpace(t.DisplayName)
		if disp == "" {
			disp = pid
		}
		return "plugin", pid, disp
	case src == "external_mcp" || strings.HasPrefix(name, ExternalMCPToolPrefix):
		srvID := strings.TrimSpace(t.SourceID)
		if srvID == "" {
			if parsedSrv, _, ok := ParseExternalToolName(name); ok {
				srvID = parsedSrv
			}
		}
		disp := strings.TrimSpace(t.DisplayName)
		if disp == "" {
			disp = srvID
		}
		return "external_mcp", srvID, disp
	default:
		sid := strings.TrimSpace(t.SourceID)
		if sid == "" {
			sid = "verdor"
		}
		return "builtin", sid, ""
	}
}

func (s *Server) handleToolsList(w http.ResponseWriter, ctx context.Context, req jsonRPCRequest, authCtx contracts.MCPCallAuthContext, token string) {
	tools, err := s.filteredToolsForSession(ctx, authCtx)
	if err != nil {
		writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: rpcErrInternalError, Message: fmt.Sprintf("list tools failed: %v", err)},
		})
		return
	}

	s.tokens.markSeen(token)

	wire := make([]mcpToolWireItem, 0, len(tools))
	for _, t := range tools {
		schemaRaw := strings.TrimSpace(t.InputSchemaJSON)
		if schemaRaw == "" || !json.Valid([]byte(schemaRaw)) {
			schemaRaw = defaultEmptyObjectSchema
		}
		var meta map[string]any
		if isAlwaysLoadedMCPTool(t.Name) {
			meta = map[string]any{
				"antigravity/alwaysLoad": true,
			}
		}
		wire = append(wire, mcpToolWireItem{
			Name:        t.Name,
			Description: t.Description,
			InputSchema: json.RawMessage(schemaRaw),
			Meta:        meta,
		})
	}

	writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result: map[string]any{
			"tools": wire,
		},
	})
}

func (s *Server) handleToolsCall(w http.ResponseWriter, ctx context.Context, req jsonRPCRequest, authCtx contracts.MCPCallAuthContext, token string) {
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments,omitempty"`
	}
	if len(req.Params) == 0 || json.Unmarshal(req.Params, &params) != nil {
		writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: rpcErrInvalidParams, Message: "invalid tools/call params"},
		})
		return
	}
	params.Name = strings.TrimSpace(params.Name)
	if params.Name == "" {
		writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: rpcErrInvalidParams, Message: "tool name is required"},
		})
		return
	}

	// 双重过滤防绕过：校验目标工具存在且通过当前会话与作用域过滤，防止模型绕过 tools/list 盲调越权工具。
	permitted, err := s.isToolAllowedForSession(ctx, authCtx, params.Name)
	if err != nil {
		writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: rpcErrInternalError, Message: fmt.Sprintf("resolve allowed tools failed: %v", err)},
		})
		return
	}
	if !permitted {
		writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("tool %q is not available for this session", params.Name)},
		})
		return
	}

	s.tokens.markSeen(token)

	argsJSON := "{}"
	if trimmed := strings.TrimSpace(string(params.Arguments)); trimmed != "" && trimmed != "null" {
		argsJSON = trimmed
	}

	// 红线：仅使用经 Bearer Token 鉴权解析出的 sessionID 与 authCtx，完全忽略入参中任何自报字段。
	callRes, callErr := s.router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     authCtx.SessionID,
		ToolName:      params.Name,
		ArgumentsJSON: argsJSON,
		Auth:          &authCtx,
	})
	if callErr != nil {
		if strings.TrimSpace(callRes.Content) == "" && len(callRes.Contents) == 0 {
			callRes = contracts.MCPToolCallResult{
				Content: callErr.Error(),
				IsError: true,
			}
		} else {
			callRes.IsError = true
		}
	}

	contentBlocks := serializeMCPContentBlocks(callRes)
	writeJSONRPC(w, http.StatusOK, jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result: map[string]any{
			"content": contentBlocks,
			"isError": callRes.IsError,
		},
	})
}

func serializeMCPContentBlocks(res contracts.MCPToolCallResult) []map[string]any {
	if len(res.Contents) == 0 {
		return []map[string]any{
			{
				"type": "text",
				"text": res.Content,
			},
		}
	}
	out := make([]map[string]any, 0, len(res.Contents))
	for _, blk := range res.Contents {
		switch blk.Type {
		case "image":
			data := strings.TrimSpace(blk.Data)
			if data == "" || len(data) > maxBrowserBase64PNGBytes {
				continue
			}
			mimeType := strings.TrimSpace(blk.MimeType)
			if mimeType == "" {
				mimeType = "image/png"
			}
			if mimeType != "image/png" && mimeType != "image/jpeg" && mimeType != "image/webp" {
				continue
			}
			out = append(out, map[string]any{
				"type":     "image",
				"mimeType": mimeType,
				"data":     data,
			})
		default:
			out = append(out, map[string]any{
				"type": "text",
				"text": blk.Text,
			})
		}
	}
	if len(out) == 0 {
		return []map[string]any{{"type": "text", "text": res.Content}}
	}
	return out
}

func (s *Server) filteredToolsForSession(ctx context.Context, authCtx contracts.MCPCallAuthContext) ([]contracts.MCPToolDefinition, error) {
	tools, err := s.router.ListTools(ctx, authCtx.SessionID)
	if err != nil {
		return nil, err
	}

	s.mu.RLock()
	filter := s.toolFilter
	s.mu.RUnlock()

	if filter != nil {
		tools = filter(ctx, authCtx.SessionID, tools)
	}
	if authCtx.Scope == contracts.MCPTokenScopeComputerTurn {
		scoped := make([]contracts.MCPToolDefinition, 0, len(tools))
		for _, t := range tools {
			if strings.HasPrefix(t.Name, ComputerToolPrefix) {
				scoped = append(scoped, t)
			}
		}
		return scoped, nil
	}
	return tools, nil
}

func (s *Server) isToolAllowedForSession(ctx context.Context, authCtx contracts.MCPCallAuthContext, toolName string) (bool, error) {
	if authCtx.Scope == contracts.MCPTokenScopeComputerTurn && !strings.HasPrefix(toolName, ComputerToolPrefix) {
		return false, nil
	}
	type singleToolResolver interface {
		ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error)
	}
	if resolver, ok := s.router.(singleToolResolver); ok {
		def, found, err := resolver.ResolveTool(ctx, authCtx.SessionID, toolName)
		if err != nil {
			return false, err
		}
		if !found {
			return false, nil
		}
		s.mu.RLock()
		filter := s.toolFilter
		s.mu.RUnlock()
		if filter == nil {
			return true, nil
		}
		kept := filter(ctx, authCtx.SessionID, []contracts.MCPToolDefinition{def})
		for _, k := range kept {
			if k.Name == toolName {
				return true, nil
			}
		}
		return false, nil
	}

	allowedTools, err := s.filteredToolsForSession(ctx, authCtx)
	if err != nil {
		return false, err
	}
	for _, tool := range allowedTools {
		if tool.Name == toolName {
			return true, nil
		}
	}
	return false, nil
}

func extractBearerToken(header string) (string, bool) {
	header = strings.TrimSpace(header)
	if len(header) < len("Bearer ")+1 {
		return "", false
	}
	if !strings.EqualFold(header[:7], "Bearer ") {
		return "", false
	}
	token := strings.TrimSpace(header[7:])
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return "", false
	}
	return token, true
}

func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="verdor-mcp-bridge"`)
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}

func writeJSONRPC(w http.ResponseWriter, statusCode int, resp jsonRPCResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(resp)
}

func isNotificationRequest(req jsonRPCRequest) bool {
	if strings.HasPrefix(req.Method, "notifications/") {
		return true
	}
	trimmedID := strings.TrimSpace(string(req.ID))
	return trimmedID == "" || trimmedID == "null"
}
