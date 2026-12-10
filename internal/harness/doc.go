// Package harness 定义 VerdorDaemon 的多执行引擎驱动抽象接口、共享依赖注入与会话路由注册表。
//
// 本包依据 spec/0002、design/0003、design/0032、design/0039 与 research/0012 处于守护进程运行时编排层（`internal/app`、`internal/daemon`）
// 与具体执行引擎适配器（`internal/harness/bamboo` 与 `internal/harness/external`）之间，
// 对上统一实现 [contracts.HarnessProvider] 契约，对下通过 [Driver]、[WarmupDriver]、[PoolInvalidatableDriver] 与 [PoolStatsDriver]
// 接口纳管内生 Bamboo 及外部 ACP、Antigravity 与 Pi 执行引擎。
//
// # 核心类型与接口
//
//   - [Driver]：各具体执行引擎适配器必须实现的统一驱动接口，提供引擎类型标识（[Driver.Kind]）、可用性与能力探测（[Driver.Probe]）及会话开启（[Driver.Open]）能力；
//   - [WarmupDriver] / [PoolInvalidatableDriver] / [PoolStatsDriver]：可选驱动扩展接口，分别支持开局零/低开销配置项预热、按凭据变更清理共享连接池以及暴露多进程复用统计；
//   - [DriverDeps]：向各驱动注入共享的宿主配置管理器（[DriverDeps.Config]）、受管进程监管器（[DriverDeps.Supervisor]）、项目路径授权接口及外部子进程连接池参数；
//   - [Registry]：线程安全的驱动注册表与调度中心，通过 [NewRegistry] 构造，并提供 [Registry.Register]、[Registry.ListHarnesses] 与 [Registry.OpenSession]；
//   - [EventEmitter] 与 [ScopedEmitter]：线程安全的 [contracts.CanonicalEvent] 统一发射器，提供三段式无死锁并发关闭、按作用域隔离的流式文本防重与单回合结算幂等守卫；
//   - [OutputNormalizer]、[StreamUTF8Chunks]、[ReadLineFrames] 与 [ReadSSEFrames]：与进程和锁解耦的可插拔多形态输出切帧与归一化原语（突破 64 KiB 截断并附带 [DefaultMaxFrameBytes] 内存护栏）；
//   - [FormatPromptWithContext]：面向非原生多模态协议的 [contracts.TurnInput] 引用拼装与二进制附件能力门禁；
//   - [TransportStrategy] 与 [StrategyDriver]：单引擎内部按显式配置或会话选项路由多种协议（如 ACP / RPC / stream-json / SSE）的薄路由驱动，全量透传预热与连接池回收并原样保留底层会话可选扩展接口；
//   - [HarnessKindKey]：将 [corev1.HarnessKind] 枚举映射为 `settings.json` 中使用的规范 `snake_case` 键名。
//
// # 典型用法
//
// 宿主层使用共享依赖构造 [Registry]、注册具体驱动并探测或打开目标引擎会话：
//
//	reg := harness.NewRegistry(
//		harness.DriverDeps{Config: cfgMgr, Supervisor: sup},
//		external.NewACPDriver(),
//		external.NewAntigravityDriver(),
//		external.NewPiDriver(),
//	)
//	infos, err := reg.ListHarnesses(ctx, false)
//	if err != nil {
//		return err
//	}
//	_ = infos
//	sess, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
//		SessionID:     "sess-1",
//		WorkspaceRoot: "/workspace/demo",
//		EffectiveCWD:  "/workspace/demo",
//		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
//	})
//	if err != nil {
//		return err
//	}
//	defer sess.Close(ctx)
//
// # 动态探测、配置指纹与缓存回退
//
// [Registry.ListHarnesses] 在每次调用时先从 [DriverDeps.Config] 加载最新的 `settings.json` 引擎配置映射，
// 并按 [corev1.HarnessKind] 数值升序并发探测所有已注册驱动，保证返回切片顺序稳定、确定。
// 内部缓存按引擎类型记录上次探测结果及对应 [contracts.HarnessConfigEntry] 的配置指纹（JSON 序列化字符串，序列化异常时回退关键字段拼接）；
// 仅当 `forceProbe` 为 `false`、配置指纹未变化且缓存命中时直接返回深拷贝副本，否则重新执行驱动探测。
// 通过 [Registry.Register] 新增或替换驱动时会立即清除该引擎类型的缓存条目。
//
// 在调用 [Registry.OpenSession] 打开会话之前，注册表会先使用非强制探测校验引擎可用性；
// 若命中缓存且结果为不可用，会自动以 `forceProbe = true` 触发一次回退重探，使宿主机新安装或修复的命令行二进制得以立即生效。
// 具体的可执行文件路径解析与目录检索（如读取 `settings.json` 覆盖路径、检索 `PATH` 及 `~/.local/bin` 等目录）由各 [Driver] 适配器实现。
//
// # 能力位图与配置强制约束
//
// [corev1.HarnessInfo] 中的 `Capabilities`（[corev1.HarnessCapabilities]）由驱动在 [Driver.Probe] 与会话创建阶段据实声明，
// 用于告知上层是否支持流式输出、工具审批、审批参数改写、实时引导（Steer）、追问队列（FollowUp）及会话恢复等特性；
// 若驱动返回空 `Kind`、空 `Id` 或 `nil` 能力位图，注册表会自动补全标准枚举值、规范键名与非 nil 零值位图。
// 当 `settings.json` 将某引擎显式设为 `Enabled: false` 时，注册表会在聚合探测层面强制覆盖 `Available = false` 并填充不可用原因，防止驱动上报假阳性可用状态。
//
// # 会话路由与无静默降级契约
//
// [Registry.OpenSession] 严格按照调用方指定的 [contracts.OpenSessionOptions.HarnessKind] 路由，绝不静默降级或自动切换至其他已注册可用引擎。
// 当请求类型为未指定（`HARNESS_KIND_UNSPECIFIED`）、对应驱动未注册、在配置中显式禁用，
// 或经回退强制重探后仍不可用时，均直接返回包裹 [contracts.ErrPreconditionFailed] 的错误，方便上层通过 `errors.Is` 识别。
//
// # 并发安全与资源边界
//
// [Registry] 使用内部读写锁保护驱动映射与探测缓存，支持多 goroutine 并发调用 [Registry.Register]、[Registry.ListHarnesses] 与 [Registry.OpenSession]；
// 所有流入驱动的配置条目与流出调用方的探测快照均经过深拷贝隔离，调用方修改返回的 [corev1.HarnessInfo] 不会污染内部缓存。
// 传入已取消或超时的 `ctx` 时，[Registry.ListHarnesses] 与 [Registry.OpenSession] 立即返回 `ctx.Err()`。
// [Registry] 本身不持有后台 goroutine，打开后的 [contracts.HarnessSession] 及其底层资源由调用方负责通过 `Close` 释放。
package harness
