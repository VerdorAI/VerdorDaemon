// Package harness 定义 VerdorDaemon 的多执行引擎驱动抽象接口、共享依赖注入、
// 统一事件发射与流式切帧原语、回退/清理薄封装协调器、多账号与配额扩展接口以及会话路由注册表。
//
// 本包依据 spec/0002、design/0003、design/0032、design/0039、design/0040、design/0042、
// design/0043、design/0046、design/0050、design/0056、design/0066、design/0068、design/0075、
// design/0081、design/0089、design/0093、research/0012、incidents/0006 与 incidents/0019，
// 处于守护进程运行时编排层（`internal/app`、`internal/daemon`）与具体执行引擎适配器
// （`internal/harness/bamboo` 与 `internal/harness/external`）之间，对上统一实现
// [contracts.HarnessProvider] 契约，对下纳管内生 Bamboo 及外部 Claude Code、Codex、
// Antigravity、Pi Coding Agent 与多款精选原生态 ACP 执行引擎。
//
// # 核心接口与扩展能力分层
//
//   - 基础驱动与目录解耦（design/0003 & design/0046）：[Driver] 定义引擎类型（[Driver.Kind]）、
//     探测（[Driver.Probe]）与建会（[Driver.Open]）契约；[ProviderIDDriver]、[CatalogOrderDriver]
//     与 [CatalogMetadataStrategy]（[CatalogMetadata]）实现按 `provider_id` 解耦多 ACP 精选目录与有序展示；
//   - 预热、连接池与健康治理（design/0032 & incidents/0019）：[WarmupDriver]、[WarmupStrategy]、
//     [PoolInvalidatableDriver]、[PoolStatsDriver] 与 [PoolHealthDriver] 分别承接开局配置项预热、
//     凭据或代理变更时的连接池失效、复用进程统计，以及空闲进程淘汰、FD 巡检与强关回收；
//   - 多账号与订阅配额扩展（design/0056、design/0066 & design/0068）：[AccountWarmupDriver]、
//     [AccountPoolInvalidatableDriver]、[QuotaProbeDriver]、[AccountQuotaProbeDriver] 与
//     [MultiAccountSupportForProvider] 支撑多账号隔离预热、按账号回收连接池与只读配额探测；
//   - 跨渠道接续与协议路由（design/0039 & design/0050）：[ContinuationDriver]、[ComputeRecipientFingerprint]
//     与 [DefaultNamespaceKey] 计算接续指纹与命名空间；[TransportStrategy]、[StrategyDriver] 与
//     [DefaultProtocolSelector] 在单引擎内按配置路由多传输协议（如原生 RPC / ACP / stream-json），
//     并支持动态广播全链路网络代理（[StrategyDriver.SetNetworkProxy]，design/0089）；
//   - 注册表与共享依赖：[DriverDeps] 注入配置管理器、进程监管器、项目授权器、网络代理管理器、
//     内置工具路由器及连接池参数；[Registry]（由 [NewRegistry] 构造）维护并发安全的驱动路由与配置指纹探测缓存，
//     [HarnessKindKey] 将 [corev1.HarnessKind] 映射为 `settings.json` 规范键名。
//
// # 事件发射、流式切帧与工具入参追踪（design/0039）
//
//   - [EventEmitter] 与 [ScopedEmitter]：线程安全的 [contracts.CanonicalEvent] 统一发射器，
//     默认事件缓冲容量 [DefaultEventBufferSize]（256），提供三段式无死锁并发关闭、
//     按作用域隔离的流式文本防重与单回合结算幂等守卫；
//   - [OutputNormalizer]、[PlainTextNormalizer]、[JSONLineNormalizerFunc]、[StreamUTF8Chunks]、
//     [ReadLineFrames] 与 [ReadSSEFrames]（[SSEEvent]）：与进程和锁解耦的多形态输出切帧原语，
//     突破 64 KiB 截断并附带 [DefaultMaxFrameBytes]（16 MiB）内存护栏与 [ErrFrameTooLarge] 哨兵错误；
//   - [FormatPromptWithContext]（[PromptFormatOptions]）：面向非原生多模态协议的上下文引用拼装与附件门禁；
//   - [ToolArgStreamTracker]（[ToolArgStreamTrackerOptions]）及 [IsStreamingEditTool]、
//     [IsRicherToolInput]、[IsStubToolInput]、[PreserveToolPath]、[ToolInputPath]、[ToolPathKey]：
//     按时间/字节节流（[DefaultToolEditProgressMinElapsed] 等）追踪流式编辑工具入参增量并防止路径退化丢失。
//
// # 对话回退、文件检查点与外部快照异步清理（design/0040、design/0042 & design/0043）
//
//   - [RollbackCoordinator] 与 [NewRollbackCoordinatorFactory]：向 `SessionActor` 屏蔽各引擎差异，
//     集中实现 Turn 1 免备份短路、`0..50` 滑动窗口裁剪、持久化 `redoStack` 与新回合覆盖排空，
//     输出 [RollbackOutcome] 与 [RedoOutcome]；不支持对话回退的引擎可使用 [UnsupportedRollbackStrategy]；
//   - [ExternalPurgeWorker]（配置 [ExternalPurgeWorkerOption]）、[CollectAllRollbackPurges] 与
//     [PruneAllWorkspaceCheckpoints]：消费 `pending_external_purges` 发件箱在后台异步销毁废弃的外部预分叉会话、
//     归档外部存储与工作区文件检查点，保护 SQLite WAL 并避免阻塞用户主流程。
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
// # 动态探测、路由约束与并发边界
//
//   - 配置指纹缓存与回退重探：[Registry.ListHarnesses] 按稳定顺序并发探测全部驱动，仅在非强制且配置指纹未变时
//     返回深拷贝缓存；[Registry.OpenSession] 命中“不可用”缓存时会自动执行一次强制重探以即时发现新安装二进制；
//     当配置显式禁用某引擎时强制覆盖 `Available = false`；
//   - 零静默降级：[Registry.OpenSession] 严禁静默切换至其他引擎，目标未指定、未注册、已禁用或重探仍不可用时
//     统一返回包裹 [contracts.ErrPreconditionFailed] 的错误；
//   - 并发与资源归属：[Registry]、[EventEmitter]、[RollbackCoordinator] 与 [ExternalPurgeWorker]
//     均并发安全，流出调用方的快照均深拷贝隔离；打开后的 [contracts.HarnessSession] 由调用方负责 `Close`。
package harness
