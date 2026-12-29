package contracts

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// verdor-mcp-bridge 网关标识与环境变量常量
// ==============================

// 网关默认服务名称与 stdio shim 环境变量键名（Token 严禁暴露在进程命令行参数中）。
const (
	// DefaultMCPBridgeServerName 注入外部 ACP McpServers 列表时的唯一托管服务名称。
	DefaultMCPBridgeServerName = "verdor-core"
	// EnvMCPBridgeEndpoint 向 `verdor mcp-bridge` stdio shim 传递网关本地 HTTP 端点的环境变量键名。
	EnvMCPBridgeEndpoint = "VERDOR_MCP_ENDPOINT"
	// EnvMCPBridgeToken 向 `verdor mcp-bridge` stdio shim 传递会话一次性 Bearer Token 的环境变量键名。
	EnvMCPBridgeToken = "VERDOR_MCP_TOKEN"
	// EnvMCPBridgeSessionID 向 `verdor mcp-bridge` stdio shim 传递只读诊断会话标识的环境变量键名。
	EnvMCPBridgeSessionID = "VERDOR_MCP_SESSION_ID"
)

// ==============================
// 会话网关规格、Token 与工具路由数据结构
// ==============================

// MCPBridgeSpec 描述注入到单个外部 Harness 会话的 `verdor-mcp-bridge` 连接规格与 shim 启动参数。
type MCPBridgeSpec struct {
	EndpointURL      string                  // 仅绑定 127.0.0.1 的网关 Streamable HTTP/SSE 端点 URL
	Token            string                  // 绑定至 SessionID 的高熵一次性 Bearer Token（会话关闭即吊销）
	SessionID        string                  // 网关侧签发并不可伪造绑定的受管会话 ID
	ServerName       string                  // 注入 ACP McpServers 时使用的逻辑名称（默认 "verdor-core"）
	ShimCommand      string                  // 兼容旧版仅支持 stdio MCP 客户端的 shim 可执行文件路径
	ShimArgs         []string                // 启动 stdio shim 的参数切片（严禁包含明文 Token）
	ShimEnv          map[string]string       // 启动 stdio shim 时注入的环境变量（含端点与 Token）
	ObserveTokenSeen func(token string) bool `json:"-"` // 可选只读回连观测回调：判断网关是否已观测到该 Token 的合法 HTTP JSON-RPC 握手
}

// HasSeenToken 查询关联的 `verdor-mcp-bridge` 网关是否已观测到当前规格 Token 的合法 HTTP JSON-RPC 回连。
// 当 spec 为 nil、Token 为空或未注入观测回调时安全返回 false。
func (s *MCPBridgeSpec) HasSeenToken() bool {
	if s == nil || s.Token == "" || s.ObserveTokenSeen == nil {
		return false
	}
	return s.ObserveTokenSeen(s.Token)
}

// MCPBridgeTokenObserver 为 [MCPBridge] 提供可选的 HTTP 握手回连只读观测扩展接口，
// 供通用 ACP 连接池门禁核验对端是否真实通过 Streamable HTTP 接入 `verdor-mcp-bridge` 网关。
type MCPBridgeTokenObserver interface {
	// HasSeenToken 返回指定 token 是否已通过 Bearer 鉴权并成功完成至少一次 HTTP JSON-RPC 请求（initialize/tools/list/tools/call）。
	// 令牌被吊销、覆盖或尚未回连时返回 false。
	HasSeenToken(token string) bool
}

// SessionMCPToken 记录由网关签发的会话级一次性高熵令牌及其关联会话标识。
type SessionMCPToken struct {
	SessionID    string // 绑定的真实受管会话 ID
	Token        string // 高熵 Bearer Token 明文（仅驻留内存并在会话关闭时吊销）
	IssuedUnixMs int64  // 签发时的 Unix 毫秒时间戳
}

// MCPToolDefinition 描述经过聚合路由层暴露给外部 Harness 的单个标准 MCP 工具元信息。
type MCPToolDefinition struct {
	Name             string // 工具名称（如 verdor_read_skill、request_project_mount、plugin__<id>__<tool>、mcp__<srv>__<tool>）
	Description      string // 提供给模型理解的工具功能描述
	InputSchemaJSON  string // 工具入参的 JSON Schema 字符串
	RequiresApproval bool   // 标识调用前是否必须经 ApprovalBroker 触发人工审批
	Source           string // 工具来源分类："builtin" | "plugin" | "external_mcp"
	SourceID         string // 可选来源唯一标识（如 pluginID 或 external serverID，design/0095）
	DisplayName      string // 可选语言无关来源专有名词（如 "GitHub" / "stitch"，design/0095）
	TimelineDefaultTitle string // 可选时间线预投影默认标题（已按 locale 本地化，design/0097）
	TimelineIcon         string // 可选时间线预投影语义图标键（design/0097）
	OriginEcosystem  string // 外部自动发现工具归属生态（供 passthrough 会话级同生态抑制，design/0087）
	OriginScope      string // "global" | "workspace"（design/0087）
	ReadonlyExternal bool   // 标记来自外部标准目录的只读自动发现工具（design/0087）
}

// MCPTokenScope 区分会话级常规 MCP Token 与单轮顶层 Computer Use 专用凭据（C2）。
type MCPTokenScope string

const (
	// MCPTokenScopeSession 为标准会话作用域 MCP 令牌（不可调用 Computer Use 工具）。
	MCPTokenScopeSession MCPTokenScope = "session"
	// MCPTokenScopeComputerTurn 为单轮顶层执行通道专用 MCP 令牌。
	MCPTokenScopeComputerTurn MCPTokenScope = "computer_turn"
)

// MCPCallAuthContext 保存经 Loopback MCP 网关校验后解析出的调用归属上下文。
type MCPCallAuthContext struct {
	SessionID            string        // 真实受管会话 ID
	Scope                MCPTokenScope // 令牌作用域（session 或 computer_turn）
	TurnID               string        // 仅 Scope == computer_turn 时绑定真实轮次 ID
	LeaseID              string        // 仅 Scope == computer_turn 时绑定真实桌面占用 ID
	ConnectionGeneration uint64        // 绑定的 Desktop 本地连接代际
	ControlEpoch         uint64        // 绑定的本机控制代次
	Caller               string        // 授权调用通道标识
}

type mcpCallAuthContextKey struct{}

// WithMCPCallAuth 将网关鉴权后的 [MCPCallAuthContext] 写入上下文。
func WithMCPCallAuth(ctx context.Context, auth MCPCallAuthContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(string(auth.Scope)) == "" {
		auth.Scope = MCPTokenScopeSession
	}
	return context.WithValue(ctx, mcpCallAuthContextKey{}, auth)
}

// MCPCallAuthFromContext 从上下文读取网关鉴权上下文；未注入时返回零值与 false。
func MCPCallAuthFromContext(ctx context.Context) (MCPCallAuthContext, bool) {
	if ctx == nil {
		return MCPCallAuthContext{}, false
	}
	v, ok := ctx.Value(mcpCallAuthContextKey{}).(MCPCallAuthContext)
	if !ok || strings.TrimSpace(v.SessionID) == "" {
		return MCPCallAuthContext{}, false
	}
	return v, true
}

// MCPToolCallRequest 封装经网关鉴权后转发至路由器的单次工具调用请求。
// SessionID 与 Auth 必须来自 Token 查表结果，绝不信任模型入参自报。
type MCPToolCallRequest struct {
	SessionID     string              // 经网关 Token 鉴权解析出的真实会话 ID
	ToolName      string              // 目标工具限定名
	ArgumentsJSON string              // 模型传入的 JSON 对象参数字符串
	Auth          *MCPCallAuthContext // 可选：经网关查表填充的调用归属详情（nil 时回退 session 级）
	ToolCallID    string              // 可选：可信进程内直通方（如 Bamboo）透传的 L0 精确 tool_call_id，绝不取自模型入参
}

// MCPContentBlock 表示单条结构化 MCP 工具返回内容块（文本或图像，design/0061）。
type MCPContentBlock struct {
	Type     string // "text" | "image"
	Text     string // Type == "text" 时的文本正文
	MimeType string // Type == "image" 时的 MIME 类型（如 "image/png"）
	Data     string // Type == "image" 时的标准 Base64 图像载荷
}

// MCPToolCallResult 表示路由器执行单次 MCP 工具调用后返回的标准文本或多模态载荷。
type MCPToolCallResult struct {
	Content          string                     // 工具返回文本或 JSON 序列化结果（向后兼容全部纯文本工具）
	Contents         []MCPContentBlock          // 非空时由网关序列化为多模态 MCP content 数组（支持 text + image）
	IsError          bool                       // 工具执行失败或被拒绝时为 true
	NativeProjection *corev1.ToolInvocationMeta `json:"-"` // 可选：面向北向专用通道的权威强类型投影，不序列化进 MCP content[] 给模型看
}

// MCPToolFilterFunc 为会话级动态工具过滤钩子（依据 design/0020 按 SubSession 派生深度裁剪工具清单）。
type MCPToolFilterFunc func(ctx context.Context, sessionID string, tools []MCPToolDefinition) []MCPToolDefinition

// ==============================
// 聚合网关与工具路由契约接口
// ==============================

// MCPToolProvider 按会话作用域列举当前允许暴露的工具定义集合。
type MCPToolProvider interface {
	// ListTools 返回指定 sessionID 可见且经筛选的工具定义列表。
	ListTools(ctx context.Context, sessionID string) ([]MCPToolDefinition, error)
}

// MCPToolExecutor 按会话作用域执行具体的工具调用（含内置工具、插件工具与托管外部 MCP）。
type MCPToolExecutor interface {
	// CallTool 在已鉴权的 req.SessionID 作用域内路由执行 req.ToolName 并返回标准结果。
	CallTool(ctx context.Context, req MCPToolCallRequest) (MCPToolCallResult, error)
}

// MCPToolRouter 组合工具发现与工具执行能力，作为 [MCPBridge] 背后的统一业务路由器。
type MCPToolRouter interface {
	MCPToolProvider
	MCPToolExecutor
}

// MCPBridge 定义单进程内嵌 Loopback `verdor-mcp-bridge` 聚合网关的生命周期与会话 Token 契约。
type MCPBridge interface {
	// EndpointURL 返回网关当前实际监听的 Loopback HTTP/SSE 端点 URL；尚未启动时返回空字符串。
	EndpointURL() string

	// IssueSession 为指定 sessionID 签发一次性高熵会话令牌并返回完整连接规格。
	IssueSession(sessionID string) (MCPBridgeSpec, error)

	// RevokeSession 立即吊销指定 sessionID 的会话令牌；重复调用应安全幂等。
	RevokeSession(sessionID string)

	// Authenticate 校验请求携带的 Bearer Token 是否有效，成功时返回其唯一绑定的 sessionID 与 true。
	Authenticate(token string) (sessionID string, ok bool)

	// SetToolFilter 注册或替换会话级动态工具过滤函数（nil 表示不做额外过滤）。
	SetToolFilter(fn MCPToolFilterFunc)

	// Start 在 127.0.0.1 随机端口启动内嵌 HTTP/SSE 网关服务。
	Start(ctx context.Context) error

	// Close 优雅关闭网关监听并吊销所有活动会话令牌。
	Close(ctx context.Context) error
}

// MCPTurnTokenIssuer 为 [MCPBridge] 提供可选的逐轮 Computer Use 专用高熵凭据签发与吊销接口（C2）。
// 签发或吊销单轮凭据绝不覆盖同一会话现有的常规会话 MCP Token。
type MCPTurnTokenIssuer interface {
	// IssueComputerTurnToken 为已绑定的单轮顶层执行通道签发独立高熵 Bearer Token。
	IssueComputerTurnToken(binding ComputerTurnTokenBinding) (ComputerTurnCredential, error)
	// RevokeComputerTurnToken 立即吊销指定会话与轮次的专用桌面控制令牌。
	RevokeComputerTurnToken(sessionID, turnID string)
	// RevokeSessionComputerTurnTokens 立即吊销指定会话名下所有单轮桌面控制令牌。
	RevokeSessionComputerTurnTokens(sessionID string)
}

// SessionToolInventoryItem 描述单个暴露给会话模型的工具 Schema 盘点条目，
// 供上下文窗口构成计量器计算 TOOLS_AND_MCP 分类与二级明细（design/0095）。
type SessionToolInventoryItem struct {
	Name            string // 暴露给模型的工具完整名称（如 verdor_read_skill、plugin__verdor-github__gh、mcp__stitch__list_projects）
	SourceKind      string // 工具来源分类："builtin" | "plugin" | "external_mcp"
	SourceID        string // 来源唯一标识（如内建域、pluginID 或 external serverID）
	DisplayName     string // 语言无关专有名词（如 "GitHub" / "stitch"；严禁写本地化结构词）
	Description     string // 工具功能描述正文
	InputSchemaJSON string // 工具入参 JSON Schema 原文
	AlwaysLoaded    bool   // 标记该工具是否附带 alwaysLoad 元数据（Lazy 引擎下按 Eager 计完整 Schema）
}

// SessionToolInventoryInspector 为 [MCPBridge] 提供可选的零阻塞会话工具清单盘点扩展接口（design/0095）。
// 采用可选接口模式，零破坏既有 MCPBridge 测试桩；实现方须使用缓存快照且套用会话 toolFilter，绝不阻塞 SessionActor。
type SessionToolInventoryInspector interface {
	// InspectSessionToolInventory 在零外部 I/O 阻塞的前提下返回指定会话可见的工具盘点清单。
	InspectSessionToolInventory(ctx context.Context, sessionID string) ([]SessionToolInventoryItem, error)
}
