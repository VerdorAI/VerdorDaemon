<!-- init-deep:synced@34d452a -->

# mcpbridge · 知识索引

## 概述

`VerdorDaemon` 单进程内嵌的 `verdor-mcp-bridge`（`verdor-core`）聚合 MCP 网关与工具路由层：仅监听 `127.0.0.1:0` 暴露 Streamable HTTP（JSON-RPC 2.0）与 SSE 端点，通过每会话 32 字节高熵 Bearer Token 防伪造鉴权，聚合 7 组内建能力工具（Skill、会话标签、产物与评论、自动化、Browser Use、Computer Use、项目改名提案）、插件 `plugin__*` 工具以及跨会话单实例复用的外部托管 MCP 连接池 `ExternalMCPPool`。

## 目录结构

```text
internal/mcpbridge/
├── doc.go                  # 包级契约：会话令牌防伪、4 MiB 请求硬限、审批守卫与并发模型
├── server.go / sse.go / token.go
│                           # Server（127.0.0.1:0 /mcp）、SSE 握手、32 字节会话 Bearer Token 签发/精确吊销与工具动态过滤
├── router.go               # Router（实现 contracts.MCPToolRouter）：静态/动态工具聚合、ValidateToolName 防碰撞与 ToolApprovalHook
├── external_pool.go / external_client.go
│                           # ExternalMCPPool（stdio/http/sse 外部 MCP 单实例复用、配置刷新、闲置回收与池级审批拦截）
├── skill_tools.go          # SkillToolProvider：verdor_list_skills / verdor_read_skill（2 项）
├── tag_tools.go            # TagToolProvider：verdor_manage_session_tags（固定 origin="ai"，防自激循环）
├── artifact_tools.go       # ArtifactToolProvider：13 项 verdor_artifact_* / verdor_comment_* 工具（单会话强隔离）
├── automation_tools.go     # 7 项自动化计划工具（list/get/create/update/delete/run_automation 与 list_automation_runs）
├── browser_tools.go        # 20 项语义与类人交互工具（verdor_browser_*）+ 白名单 verdor_browser_cdp_command
├── computer_tools.go       # 7 项本机受控工具（verdor_computer_status/list_windows/select_window/open_app/observe/act/release）
├── repo_rename_tools.go    # verdor_propose_project_rename 跨引擎项目改名提案工具
└── *_test.go               # 鉴权防伪、单会话产物隔离、外部池克隆、SSE 与各内建工具单元测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改 Loopback 网关监听、Token 校验或动态工具过滤 | `server.go` / `token.go` / `sse.go` | `127.0.0.1:0`、4 MiB 单请求上限、10s 头超时、`MCPToolFilterFunc` |
| 注册新工具提供者或调整审批拦截钩子 | `router.go` | `RegisterTool`、`RegisterProvider`、`SetApprovalHook`、`ValidateToolName`（<=128 字符） |
| 调整外部 MCP 服务器连接复用或配置热刷新 | `external_pool.go` / `external_client.go` | `ValidateServerID`、按 `serverID` 懒加载与池级审批守卫 |
| 修改产物与统一评论 MCP 工具 | `artifact_tools.go` | 13 项 `verdor_artifact_*` / `verdor_comment_*`，由 MCP 网关与内生 Bamboo 共用 |
| 修改浏览器 / 电脑操控 / 自动化 MCP 工具 | `browser_tools.go` / `computer_tools.go` / `automation_tools.go` | 浏览器压缩截图 MIME 魔数识别、比例坐标 Schema、按轮次租约鉴权 |
| 修改 Skill / 标签 / 项目改名工具 | `skill_tools.go` / `tag_tools.go` / `repo_rename_tools.go` | `verdor_list_skills`、`verdor_read_skill`、`verdor_manage_session_tags`、`verdor_propose_project_rename` |

## 约定

- **不可伪造会话身份**：所有 `/mcp` 与 SSE 请求仅信任 32 字节 Bearer Token 映射出的 `sessionID`（及可选轮次级 Token 绑定），彻底忽略模型工具入参中自报的 `session_id`；令牌缺失、错误或吊销时未读请求体即返 HTTP 401；
- **仅回环监听**：`Server` 固定绑定 `127.0.0.1:0`，严禁对外网卡暴露；
- **审批无逃逸守卫**：标记 `RequiresApproval` 的工具在 `Router` 与 `ExternalMCPPool` 执行前均强制经过 `ToolApprovalHook`；
- **工具防碰撞优先级**：同名工具遵循「静态注册 > 先注册提供者」保留策略；插件工具固定 `plugin__<id>__<tool>` 前缀，托管外部 MCP 工具固定 `mcp__<server>__<tool>` 前缀；
- **单会话隔离与防自激**：`artifact_tools.go` 强制校验产物/评论归属当前鉴权会话或授权项目；`tag_tools.go` 固定 `origin="ai"` 且禁止写入 `session_context_deltas`。

## 反模式

- 信任模型 JSON 参数中的 `session_id` 越权读写其他会话的产物、评论、标签或浏览器标签；
- 将内部网关监听地址改为 `0.0.0.0` 或取消单请求 `4 MiB` 大小上限；
- 绕过 `Router.SetApprovalHook` 或 `ExternalMCPPool` 审批钩子直接放行外部 MCP / 敏感写操作工具。

## 调试路径

1. **外部引擎连 `verdor-core` 报 401** → 检查会话唤醒是否签发新 Token、或旧令牌是否已在休眠/关闭时按精确令牌吊销；
2. **某内建工具在子会话中不可见** → 核查 `ServerOptions` 注入的 `MCPToolFilterFunc`（如顶层专有工具对 SubSession 自动隐藏）；
3. **外部 MCP 工具调用超时或失联** → 检查 `external_pool.go` 连接状态及 `settings.json` 中 `mcp_servers` 配置；
4. **测试验证** → 运行 `go test ./internal/mcpbridge/...`。
