// Package nativetool 提供幽篁（Verdor）第一方内置工具专用通道的单一真源目录、
// 跨引擎工具封装统一解包器、读时审批强类型投影与 16 KiB / C5 脱敏体量守卫。
//
// 本包承接 design/0093 与 design/0104，统一收口所有 64 项第一方内置工具（Browser Use 21 项、Artifact 10 项、
// Comment 3 项、Computer Use 7 项、SubSession 与多会话编排 8 项、Workspace Mount 2 项、
// Automation 7 项、Skill 2 项、Session Meta 3 项、Quick Shell 溯源 1 项）的静态元数据与运行期强类型投影逻辑，
// 消除跨引擎工具名畸变（如 `mcp__verdor-core__*`、Antigravity Eager `mcp_verdor-core_*` 单下划线形态、
// Antigravity `call_mcp_tool` 封装与历史无前缀别名）导致的前端卡片识别分裂与审批绕过。
//
// # 核心类型与入口
//
//   - 单一真源目录：[ToolSpec]、[AllSpecs]、[Lookup]、[IsKnownBuiltin]、[IsReadOnlyBuiltin]
//     与 [ValidateBuiltinRegistration]（对非 17 项历史豁免白名单的新增工具强制校验
//     `verdor_<domain>_<action>` 蛇形小写命名纪律）；
//   - 统一解包器：[Unwrap] 将各引擎上报的原始工具名与入参 JSON 解包为 [UnwrappedTool]，
//     兼容 `verdor-core` MCP 前缀与代理包装调用（辅助判定 [IsMCPProxyToolName]、[IsEmptyArgsJSON]
//     与 [CanonicalArgsHash]）；
//   - 强类型投影与审批水合：[BuildPreProjection] 生成运行期预投影 [corev1.ToolInvocationMeta]；
//     [HydratePendingApprovalMeta] 在读时为 [corev1.PendingApproval] 补齐结构化工具元信息，
//     [IsStrictDisallowAlwaysDomain] 与 [IsTerminalPhase] 分别判定禁止“始终允许”的高风险域与终态阶段；
//   - 体量与脱敏守卫：[SanitizeAndBoundMeta] 强制执行 [MaxMetaProtoBytes]（16 KiB）序列化体积上限、
//     URL 摘要清洗（[SanitizeURLSummary]）与虚拟项目路径脱敏（[SanitizeVirtualPath]），
//     封堵高敏参数与物理路径向客户端泄漏。
//
// # 并发安全与依赖边界
//
// 本包所有导出函数均基于只读静态表与无共享状态的纯转换实现，可被多 goroutine 安全并发调用。
// 依据 spec/0002 与 design/0093 零循环依赖红线，本包仅依赖 Go 标准库与 `gen/verdor/core/v1`，
// 严禁反向导入 `internal/daemon`、`internal/mcpbridge` 或 `internal/harness`。
package nativetool
