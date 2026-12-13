// Package daemon 实现 VerdorDaemon 的核心多会话运行时宿主。
//
// 本包依据 spec/0002、design/0001、design/0003、design/0016、design/0017、design/0020、
// design/0027、design/0031、design/0032、design/0036 与 design/0038 位于 internal/app 装配层之下，
// 向上为 internal/transport 提供全部 verdor.core.v1 gRPC 服务端点实现，
// 向下依赖 [contracts.Store]、[contracts.ConfigManager]、[contracts.WorkspaceManager]、
// [contracts.HarnessProvider]、[contracts.PluginToolRuntime] 以及 [background.BackgroundManager] 完成会话状态机、
// 懒唤醒与三层闲置休眠驱逐、权限模式无缝热切、多形态附件暂存、语义标签与上下文净变更前置注入、SubSession 派生与外部子代理接管、
// 审批仲裁、受控自更新、全局通知推送与工作区/插件能力适配（严格遵守 incidents/0003、incidents/0006 与 incidents/0011 防回归红线）。
//
// # 核心组件与职责分工
//
//   - [DaemonCorePool]：多会话运行时总控池（由 [NewDaemonCorePool] 构造），管理活跃 [SessionActor] 注册表、
//     基于懒唤醒与三层闲置休眠驱逐（休眠闲置外部句柄、回收空共享 ACP 桶、进程软上限 LRU 降载与冷 Actor 卸载）的弹性资源池、
//     级联删除会话及附属后台进程组，并向插件运行时与 SubSession 工具提供受控投递入口。
//   - [SessionActor]：单会话单协程 Actor 模型（由 [NewSessionActor] 启动），串行处理命令信封、
//     权限模式无缝热切、多形态回合附件校验分流（单轮上限 16 个、单张内联图片 10 MiB、单文件 8 MiB、总内联 20 MiB、缩略图 256 KiB）、
//     同轮上下文净变更前置注入（虚拟项目挂载变更与历史修正声明）、[contracts.HarnessSession] 规范事件流、单调序列号分配、事务化持久化与多端实时扇出。
//   - [ApprovalBroker]：跨客户端 HITL 工具审批仲裁器（由 [NewApprovalBroker] 构造），
//     依托存储层原子条件更新实现严格 First-Decision-Wins 裁决（兼容 SubSession 与 ACP 子代理审批路由），并在断线重连时恢复未决审批列表。
//   - [NoticeBus]：守护进程级轻量事件通知总线（由 [NewNoticeBus] 构造），
//     向全局观察流广播会话变更、标签变更、自更新进度、审批状态、后台任务与插件事件。
//   - gRPC 服务适配器：[SessionServer]、[NodeServer]（含 [NodeServer.CheckDaemonUpdate] 与 [NodeServer.UpdateDaemon]）、
//     [NoticeServer]、[WorkspaceServer] 与 [PluginServer]（`ConfigService` 统一收口于 `internal/config` 的 [config.ConfigServiceHandler]），
//     负责请求参数校验、领域错误码映射以及向核心运行时组件委托调用。
//
// # 典型用法
//
// 以下示例演示初始化通知总线与核心会话池、创建会话、投递用户回合并在退出时优雅回收全部资源：
//
//	bus := daemon.NewNoticeBus("epoch-1", 0)
//	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
//		Store:       store,
//		Config:      cfgMgr,
//		Workspace:   wsMgr,
//		Harnesses:   harnesses,
//		Background:  bgMgr,
//		NoticeBus:   bus,
//		DaemonEpoch: "epoch-1",
//	})
//	defer func() {
//		_ = pool.Close(ctx)
//	}()
//
//	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
//		WorkspaceRoot: workspaceDir,
//		Title:         "demo",
//	})
//	if err != nil {
//		return err
//	}
//	_, err = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
//		SessionId:   created.GetSession().GetSessionId(),
//		ClientCmdId: "cmd-1",
//		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
//			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"},
//		},
//	})
//
// # 单线程 Actor、序列号与流控契约
//
// 每个活跃会话独占一个运行 [SessionActor] 事件循环的 goroutine，确保以下不变量成立：
//
//   - 单调序列号：每次命令提交或 Harness 规范事件均在 Actor 内串行分配严格递增的 seq；
//     若注入了 [contracts.Store]，则通过 CommitTurnTx 或 AppendEventTx 原子持久化后再更新内存环形缓冲与扇出。
//   - 命令幂等窗口：每个会话维护容量为 [IdempotencyTableCapacity]（1024）的 client_cmd_id 环形表；
//     重复指令直接返回 COMMAND_ACK_STATUS_DUPLICATE 及原始确认元数据，绝不重复触发底层执行。
//   - 断线重放与缺口通知：[SessionActor.WatchSession] 先在 Actor 内登记订阅者并读取重放帧，
//     优先覆盖 [FrameRingCapacity]（2048）条内存环形缓冲，超出内存窗口时回查存储层；
//     当请求的 after_seq 超出当前进度或早于可用历史时，下发 StreamGapEvent 并以 [codes.ResourceExhausted] 终止该流。
//   - 慢消费者断路器：每个会话订阅者独享容量为 [SessionSubscriberQueueSize]（256，可由配置覆盖）的发送通道与唯一写协程；
//     当慢消费者队列溢出时，仅对该订阅者触发断路并发送 StreamGapEvent，绝不阻塞 Actor 或其他健康客户端。
//   - 运行中消息（design/0050）：Steer 只允许同轮注入；FollowUp 由具备投递事务的 Actor 在整轮正常结算后启动。
//   - 能力诚实降级：不支持 Steer、审批输入改写或检查点回滚（/undo、/redo）的 Harness
//     将明确返回 [codes.Unimplemented]，同时 [ListSlashCommandsForCapabilities] 如实标注命令可用性。
//
// # 审批仲裁与通知总线边界
//
// 多客户端并发响应同一 approval_id 时，[ApprovalBroker.Resolve] 保证仅首个成功裁决生效并驱动底层 Harness，
// 后续竞争者收到 COMMAND_ACK_STATUS_ALREADY_RESOLVED 及胜出客户端标识 ResolvedByClientID；
// 当 [ApprovalBroker] 未绑定持久化存储（store 为 nil）时，自动退化为纯内存锁保护的仲裁实现。
//
// [NoticeBus] 保留最近 512 条历史通知以支持按 after_notice_id 重放，
// 为每个 WatchNotices 订阅者分配 256 帧有界队列，并在订阅者溢出时返回 [codes.ResourceExhausted]。
//
// # 错误语义、资源清理与并发保证
//
// 各 gRPC 处理器统一将领域哨兵错误（如 [contracts.ErrNotFound]、[contracts.ErrInvalidArgument]、
// [contracts.ErrUnsupported] 等）映射为标准 gRPC 状态码。
//
// 调用 [DaemonCorePool.DeleteSession] 会预检未提交的脏 Worktree（未设置强制清理标志时返回 [codes.FailedPrecondition]），
// 关闭对应 [SessionActor]、清理会话级审批记录，并仅级联终止归属于该会话的 TASK_SCOPE_SESSION 后台任务，
// 故意保留用户工作区终端（TASK_SCOPE_WORKSPACE）。
// 调用 [DaemonCorePool.Close] 会幂等地关闭所有活跃 [SessionActor]、终止全部受管后台任务并关闭 [NoticeBus]。
//
// [DaemonCorePool]、[SessionActor]、[ApprovalBroker]、[NoticeBus] 及所有 gRPC 服务适配器均可安全并发调用；
// 流式 RPC 遵循 gRPC 单写者原则，同一流上绝不并发调用 stream.Send。
package daemon
