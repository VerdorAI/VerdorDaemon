// Package mcpbridge 实现 VerdorDaemon 单进程内嵌的 `verdor-mcp-bridge` 聚合 MCP 网关、
// 统一工具路由器、内置 Skill/标签 MCP 工具以及守护进程级托管外部 MCP 客户端复用池。
//
// 本包依据 design/0016、design/0017、design/0020、design/0027 与 design/0028 向上实现
// [contracts.MCPBridge]、[contracts.MCPBridgeTokenObserver] 与 [contracts.MCPToolRouter] 契约，
// 并遵守 incidents/0006 与 incidents/0007 的会话令牌防伪、动态过滤及审批守卫回归红线，
// 为外部 ACP / Antigravity / Pi 等执行引擎提供单一可信的 `verdor-core` MCP 接入入口。
//
// # 核心组件与职责分工
//
//   - [Server]（由 [NewServer] 与 [ServerOptions] 构造，实现 [contracts.MCPBridge]）：仅绑定 `127.0.0.1:0` 随机本地端口暴露 `/mcp`，
//     支持 Streamable HTTP（JSON-RPC 2.0）与 SSE 握手，强制校验每会话 32 字节高熵 Bearer Token，
//     并暴露基于 [contracts.MCPToolFilterFunc] 的会话深度动态工具过滤钩子；
//   - [Router]（由 [NewRouter] 构造，实现 [contracts.MCPToolRouter]）：聚合静态注册工具（如内置工具与
//     `request_project_mount`）与动态工具提供者（内置 Skill 工具、会话标签工具、插件 `plugin__<id>__<tool>`、
//     外部托管 `mcp__<server>__<tool>`），提供 [ValidateToolName] 防碰撞校验与 [ToolApprovalHook] 统一审批钩子；
//   - [SkillToolProvider]：将 [contracts.SkillRegistry] 暴露为标准内置 MCP 工具 `verdor_list_skills` 与 `verdor_read_skill`；
//   - [TagToolProvider]（含 [ToolNameManageSessionTags]、`verdor_manage_session_tags`）：将标签与上下文持久化仓储适配为 AI 协同打标工具（固定 `origin="ai"`，禁写 `session_context_deltas` 防自激循环）；
//   - [ExternalMCPPool]：消费 [contracts.McpServerConfig]（stdio / http / sse），经 [ValidateServerID] 校验后按 `serverID`
//     懒加载并跨会话单实例复用常驻外部 MCP 客户端，支持配置刷新、闲置回收与池级 [ToolApprovalHook] 审批拦截。
//
// # 典型用法
//
// 构造工具路由器与 Loopback 网关实例、按会话签发鉴权 Spec，并在守护进程退出时优雅关闭：
//
//	router := mcpbridge.NewRouter()
//	srv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{
//		Router: router,
//	})
//	if err != nil {
//		return err
//	}
//	if err := srv.Start(ctx); err != nil {
//		return err
//	}
//	defer srv.Close(context.Background())
//
// # 安全边界与流控约束
//
//   - 不可伪造会话身份：所有 `/mcp` 与 SSE 请求仅信任通过 32 字节会话 Bearer Token 映射出的 `sessionID`，
//     彻底忽略模型参数中自报的 `session_id`；令牌缺失、错误或已吊销时立即返回 HTTP 401 且不读取请求体；
//   - 审批无逃逸守卫（incidents/0007）：需要人工确认的工具在路由层与外部 MCP 池执行前均须经过 [ToolApprovalHook]；
//   - 报文与连接护栏：单次 JSON-RPC 请求硬限 `4 MiB`，HTTP 读取请求头超时固定 `10s`。
//
// # 并发模型
//
// [Server]、[Router] 与 [ExternalMCPPool] 均内部维护互斥锁/读写锁管理会话令牌表、工具路由表与上游连接句柄，
// 支持多 goroutine 与多会话并发路由与调用；[Server.Close] 与外部连接池关闭操作均保证幂等清理。
package mcpbridge
