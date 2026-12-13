// Package bamboo 实现 VerdorDaemon 内生 BambooHarness 执行引擎驱动（HARNESS_KIND_BAMBOO）。
//
// 本包依据 spec/0010、design/0003 与 design/0030 基于 `github.com/bamboo-services/bamboo-agent`
// 与 `github.com/bamboo-services/bamboo-messages` 在守护进程内直接运行多轮流式对话与 ReAct 工具调用循环，
// 不额外拉起外部 CLI 子进程，并原生对接 `SessionActor` 的流式事件、人工审批与工作区安全边界。
//
// # 核心类型与契约实现
//
//   - [Driver]（由 [NewDriver] 构造，支持 [Driver.WithClientBuilder] 注入测试替身）：实现 [harness.Driver] 与
//     [harness.WarmupDriver]，通过 [Driver.Probe] 实时核验宿主机是否至少配置了一个可用模型服务商，
//     通过 [Driver.Warmup] 以零子进程开销读取脱敏配置摘要生成模型、思考深度与执行权限配置项，并通过 [Driver.Open] 创建会话；
//   - [BambooSession]：实现 [contracts.HarnessSession] 与 [contracts.ConfigOptionsSession]，
//     提供 [BambooSession.StartTurn]、[BambooSession.Steer]、[BambooSession.FollowUp]、
//     [BambooSession.Interrupt]、[BambooSession.SetConfigOption]、[BambooSession.ResolveApproval] 与 [BambooSession.Close]。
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
// # 边界、能力声明与并发安全
//
//   - 唯一配置真源：消费 `~/.verdor/daemon/{models,auth,settings}.json`，与 `internal/platformai` 共享模型解析链；
//   - 能力与热切：支持流式增量、工具审批、宿主排队（插入优先于追问，结算后创建独立回合）、配置项热切及工作区只读文件工具与插件工具桥接；
//     `SupportsApprovalRewrite` 当前声明为 `false`，且未启用进程级会话重启；
//   - 运行中投递（design/0054 §2.2）：当前依赖不支持可靠的同轮插队，追问仅由主会话排队；
//     直接调用 [BambooSession.Steer] 或 [BambooSession.FollowUp] 均返回包裹 [contracts.ErrUnsupported] 的错误。
//     [BambooSession.SetBoundarySteer] 只请求在工具结果回填后结束底层循环，保存历史并释放活跃轮，续发由宿主决定；
//   - 并发与生命周期：[BambooSession] 内部以互斥锁保护回合状态与挂起审批映射表，
//     并发调用 `StartTurn` 时若已有活跃回合则返回包裹 [contracts.ErrPreconditionFailed] 的错误，
//     执行 `Interrupt` 或 `Close` 时自动唤醒并拒绝所有挂起审批以防止协程泄漏。
package bamboo
