// Package mcpbridge 实现 VerdorDaemon 单进程内嵌的 `verdor-mcp-bridge` 聚合 MCP 网关、
// 统一工具路由器、内置 Skill MCP 工具以及守护进程级托管外部 MCP 客户端复用池。
//
// 本包向上实现 [contracts.MCPBridge] 与 [contracts.MCPToolRouter] 契约，为外部 ACP / Antigravity
// 等执行引擎提供单一可信的 `verdor-core` MCP 接入入口：
//
//  1. [Server]（实现 [contracts.MCPBridge]）：仅绑定 127.0.0.1:0 随机本地端口暴露 /mcp，
//     支持 Streamable HTTP（JSON-RPC 2.0）与 SSE 握手，强制校验每会话 32 字节高熵 Bearer Token
//     （缺失/错误/已吊销一律返回 HTTP 401，绝不读取请求体），且仅信任由 Token 映射出的不可伪造
//     sessionID，忽略任何模型自报的 session_id。
//  2. [Router]（实现 [contracts.MCPToolRouter]）：聚合静态注册工具（如内置工具与
//     request_project_mount）与动态工具提供者（内置 Skill 工具、插件 plugin__<id>__<tool>、
//     外部托管 mcp__<server>__<tool>），提供命名防碰撞校验与统一审批钩子。
//  3. [SkillToolProvider]：将 [contracts.SkillRegistry] 暴露为标准内置 MCP 工具
//     verdor_list_skills 与 verdor_read_skill。
//  4. [ExternalMCPPool]：消费 [contracts.McpServerConfig]（stdio / http / sse），按 serverID
//     懒加载并跨会话单实例复用常驻外部 MCP 客户端，杜绝 N 会话 × M MCP 进程风暴，
//     自动以 mcp__<serverID>__<toolName> 前缀路由并支持配置刷新、闲置回收与优雅关闭。
package mcpbridge
