// Package nativetool 提供幽篁（Verdor）第一方内置工具专用通道的单一真源目录、
// 跨引擎工具封装统一解包器、读时审批强类型投影与 16 KiB / C5 脱敏体量守卫（design/0093）。
//
// 本包仅依赖 Go 标准库与 `gen/verdor/core/v1`，严禁反向导入 `internal/daemon`、
// `internal/mcpbridge` 或 `internal/harness`，以便 Daemon、MCP Bridge 与全引擎驱动共同复用零循环。
package nativetool
