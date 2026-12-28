// Package bamboo 实现 VerdorDaemon 内生 BambooHarness 执行引擎驱动（HARNESS_KIND_BAMBOO）。
//
// 本包依据 spec/0010、design/0003、design/0030、design/0040、design/0050、design/0054、
// design/0062、design/0067、design/0069、design/0071、design/0075、design/0089、design/0090、
// design/0093 与 incidents/0019，基于 `github.com/bamboo-services/bamboo-agent` 与
// `github.com/bamboo-services/bamboo-messages` 在守护进程内直接运行多轮流式对话与 ReAct 工具调用循环，
// 不额外拉起外部 CLI 子进程，并原生对接 `SessionActor` 的流式事件、人工审批、回退重做与工作区安全边界。
//
// # 核心类型与契约实现
//
//   - [Driver]（由 [NewDriver] 构造，支持 [Driver.WithClientBuilder] 注入测试替身及动态代理注入）：
//     实现 [harness.Driver] 与 [harness.WarmupDriver]，通过 [Driver.Probe] 实时核验宿主机是否至少配置了
//     一个可用模型服务商，通过 [Driver.Warmup] 以零子进程开销读取脱敏配置摘要生成模型、思考深度与执行权限配置项，
//     并通过 [Driver.Open] 创建内生会话；
//   - [BambooSession]：实现 [contracts.HarnessSession]、[contracts.ConfigOptionsSession] 与
//     [contracts.RollbackCapableSession]，提供 [BambooSession.StartTurn]、[BambooSession.Steer]、
//     [BambooSession.FollowUp]、[BambooSession.Interrupt]、[BambooSession.SetConfigOption]、
//     [BambooSession.ResolveApproval]、[BambooSession.RollbackStrategy]、
//     [BambooSession.ReplaceHistoryMessages] 与 [BambooSession.Close]；
//   - 对话接续常量：[HarnessOptionCompactionSummary] 等扩展选项用于在跨渠道接续时注入压缩摘要（design/0050）。
//
// # 工具桥接、强类型通道与步骤进度
//
//   - 第一方内置工具 L0 直绑（design/0093、design/0071 & design/0090）：通过流装饰器
//     `toolTrackingBambooClient` 拦截上游流式 `tool_use` 块捕获真实 `ToolCallID`，
//     将 Artifact / Comment / Browser Use 工具经 `ScopedNativeRouter` 直接桥接至统一 [contracts.MCPToolRouter]，
//     消除空参畸变并保持单点权威审批；
//   - Computer Use 安全桥接（design/0062）：`computerBridgeTool` 强制执行 C2 逐轮令牌校验（fail-closed）
//     并在 `verdor_computer_observe` 强制覆写 `image=false`（C5 硬门禁），防止原始截图字节污染纯文本历史；
//   - 工作区、插件与步骤进度工具：提供基于 Go 1.26 `os.OpenRoot` 的只读目录列举与 128 KiB 文件读取工具、
//     已授权插件工具桥接、项目重命名建议工具以及免审批并发安全的五态步骤进度工具 `update_steps`（design/0075）。
//
// # 典型用法
//
// 在装配 Harness 注册表时注入配置管理器并注册内生驱动，即可与外部引擎共用同一调度与预热接口：
//
//	drv := bamboo.NewDriver(cfgMgr)
//	info := drv.Probe(ctx, cfg)
//	if info.GetAvailable() {
//		warmup, err := drv.Warmup(ctx, cfg, nil, deps)
//		_ = warmup
//		_ = err
//	}
//
// # 边界、回退、投递与并发安全
//
//   - 唯一配置真源与网络代理：消费 `~/.verdor/daemon/{models,auth,settings}.json`，与 `internal/platformai`
//     共享模型解析与上下文窗口校准链（design/0069），并通过 [netproxy.Manager] 走统一 `ProfileHarness` 代理（design/0089）；
//   - 无损对话回退（design/0040）：[BambooSession.RollbackStrategy] 基于 SQLite 结构化消息与进程内
//     MemoryStore 无损重建完整对话序列（保留 Thinking 签名、ToolUse 原始 JSON 与 ToolResult 全文），无需回合前外部备份；
//   - 运行中投递（design/0054 §2.2）：当前依赖不支持循环内直接消息写入，直接调用 [BambooSession.Steer]
//     或 [BambooSession.FollowUp] 均返回包裹 [contracts.ErrUnsupported] 的错误；
//     [BambooSession.SetBoundarySteer] 仅请求在当前工具结果回填后通过 `HookPreIteration` 自然退出底层 ReAct 循环，
//     保存历史并释放活跃轮，后续续发由宿主统一裁决；
//   - 并发、热切与休眠：支持模型与思考深度热切优先及安全边界重启续跑，并纳入空闲会话休眠回收（incidents/0019）；
//     [BambooSession] 内部以互斥锁保护回合状态与挂起审批表，并发 `StartTurn` 返回 [contracts.ErrPreconditionFailed]，
//     执行 `Interrupt` 或 `Close` 时自动唤醒并拒绝全部挂起审批以防止协程泄漏。
package bamboo
