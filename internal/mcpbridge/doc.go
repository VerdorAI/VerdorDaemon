// Package mcpbridge 实现 VerdorDaemon 单进程内嵌的 `verdor-mcp-bridge` 聚合 MCP 网关、
// 统一工具路由器、第一方内置工具专用通道（63 项内建工具）、跨生态外部 MCP 自动发现
// 以及守护进程级托管外部 MCP 客户端复用池。
//
// 本包依据 spec/0005、design/0016、design/0017、design/0020、design/0027、design/0028、
// design/0061、design/0062、design/0065、design/0071、design/0087、design/0089、design/0090
// 与 design/0093，向上实现 [contracts.MCPBridge]、[contracts.MCPBridgeTokenObserver] 与
// [contracts.MCPToolRouter] 契约，并遵守 incidents/0006 与 incidents/0007 的会话令牌防伪、
// 动态过滤及审批守卫回归红线，为外部执行引擎与内生 Bamboo 提供单一权威的 `verdor-core` 工具入口。
//
// # 核心组件与职责分工
//
//   - [Server]（由 [NewServer] 与 [ServerOptions] 构造，实现 [contracts.MCPBridge]）：
//     仅绑定 `127.0.0.1:0` 随机本地端口暴露 `/mcp`，支持 Streamable HTTP（JSON-RPC 2.0）
//     与 SSE 握手（配合 [SSEDataFrames] 流式解析），强制校验每会话 32 字节高熵 Bearer Token
//     以及逐轮 Computer Use 独立受限令牌，并暴露基于 [contracts.MCPToolFilterFunc] 的会话深度动态工具过滤钩子；
//   - [Router] 与 [ScopedNativeRouter]（design/0093）：[Router]（实现 [contracts.MCPToolRouter]）
//     聚合静态内置工具、9 大内置域动态工具提供者、插件工具（`plugin__<id>__<tool>`）与外部托管工具
//     （`mcp__<server>__<tool>`），提供 [ValidateToolName] 防碰撞校验、[ToolApprovalHook] 单点权威审批
//     及锁外 Fire-and-Forget 的 `NativeToolObserver` 强类型生命周期事件投影；
//     [ScopedNativeRouter] 为内生 Bamboo 提供 L0 直绑与 C2 逐次验票路由；
//   - 内置能力工具提供者（与 `internal/nativetool` 63 项单一真源目录严格对齐）：
//   - [BrowserToolProvider]（`verdor_browser_*`，21 项，design/0061 & design/0090）：涵盖类人交互、
//     YOLO 零审批直通、白名单 CDP 调试、空闲标签发现与 `verdor_browser_temporary_release` 人工临时释放协作；
//   - [ArtifactToolProvider]（`verdor_artifact_*` 10 项 + `verdor_comment_*` 3 项，design/0071）：
//     落实严格单会话列表/写删隔离与只读工具判定（[IsArtifactReadOnlyTool]）；
//   - [ComputerToolProvider]（`verdor_computer_*`，7 项，design/0062）：本机单窗口自主选窗、
//     首次授权白名单、高权/UAC 归因与安全观测操控；
//   - [AutomationToolProvider]（`list_automations` 等 7 项，design/0065）：持久化自动化计划与运行记录查询管理；
//   - [SkillToolProvider]（`verdor_list_skills` / `verdor_read_skill`，design/0017）：当前会话已启用技能发现与安全读取；
//   - [TagToolProvider]（[ToolNameManageSessionTags]，`verdor_manage_session_tags`，design/0027）：
//     固定 `origin="ai"`、禁写 `session_context_deltas` 防自激循环，且仅允许在已有全局标签中执行添加/移除；
//   - [RepoRenameToolProvider]（[ToolNameProposeProjectRename]，`verdor_propose_project_rename`）：
//     项目重命名建议提报；
//   - [ExternalMCPPool] 与 [DiscoverExternalMCPServers]（design/0017、design/0028、design/0087、design/0089）：
//     支持从全局标准目录与随仓 `.mcp.json`（强制 Default-Deny + SHA-256 哈希锁，审批前零静默环境变量展开）
//     只读自动发现外部 MCP 配置，经 [ValidateServerID] 校验后按 `serverID` 懒加载并跨会话单实例复用
//     常驻 stdio / http / sse 客户端（通过 [netproxy.Manager] 适配全链路代理），支持配置热刷新、
//     闲置回收、passthrough 同生态抑制与池级 [ToolApprovalHook] 审批拦截。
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
//   - 单点权威审批与无逃逸守卫（incidents/0007 & design/0093）：需要人工确认的内置工具、插件工具与
//     外部托管 MCP 工具执行前均须经过统一审批钩子，且仅在网关单点发起一次审批，杜绝跨引擎双重弹窗；
//   - 报文与连接护栏：单次 JSON-RPC 请求硬限 `4 MiB`，HTTP 读取请求头超时固定 `10s`。
//
// # 并发模型
//
// [Server]、[Router]、[ScopedNativeRouter] 与 [ExternalMCPPool] 均内部维护互斥锁/读写锁管理会话令牌表、
// 工具路由表与上游连接句柄，支持多 goroutine 与多会话并发路由与调用；[Server.Close] 与外部连接池关闭操作均保证幂等清理。
package mcpbridge
