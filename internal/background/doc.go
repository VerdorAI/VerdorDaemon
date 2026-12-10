// Package background 托管工作区级用户交互 PTY 与会话级 Agent 后台 PTY 任务。
//
// 本包依据 spec/0002、spec/0010、design/0001、design/0003 与 research/0003 面向内部运行时装配层（如 internal/app）
// 及 gRPC 服务层提供 [corev1.BackgroundServiceServer] 的完整实现，
// 依托 xpty 抽象伪终端并在底层借助 [supervisor.ProcessSupervisor] 完成进程组（PGID / Job Object）隔离追踪与级联回收。
//
// # 核心类型与协作路径
//
//   - [BackgroundManager]：后台 PTY 任务核心管理器，实现 [corev1.BackgroundServiceServer]，
//     维护任务注册表并负责用户交互终端创建、会话后台进程派生、查询、控制与终止。
//   - [ManagerConfig] 与 [NewBackgroundManager]：配置并构造管理器实例，
//     注入进程组监控器、[contracts.WorkspaceManager]、通知发布器及心跳/缓冲参数。
//   - [StartSessionPtySpec] 与 [BackgroundManager.StartSessionPty]：
//     供会话运行时或工具执行器派生归属于特定会话（TASK_SCOPE_SESSION）的后台命令。
//   - [NoticePublisher]：将任务生命周期状态变更发布到全局通知总线的抽象接口（通常由 daemon.NoticeBus 实现）。
//   - [ByteRingBuffer]：基于累计字节偏移量的有界环形输出缓冲，为断线重连与增量订阅提供历史字节重放。
//
// # 典型用法
//
// 以下示例演示初始化管理器、创建工作区交互终端并在退出时清理全部受管任务：
//
//	mgr := background.NewBackgroundManager(background.ManagerConfig{
//		Supervisor:      sup,
//		Workspace:       ws,
//		NoticePublisher: noticeBus,
//		DaemonEpoch:     epoch,
//	})
//	defer func() {
//		_ = mgr.KillAll()
//	}()
//
//	resp, err := mgr.CreateUserTerminal(ctx, &corev1.CreateUserTerminalRequest{
//		WorkspaceRoot: workspaceDir,
//		Cols:          120,
//		Rows:          36,
//	})
//	if err != nil {
//		return err
//	}
//	_ = resp.GetTask().GetTaskId()
//
// # 配置默认值与输入边界
//
// [NewBackgroundManager] 对边界配置执行安全回退与钳位：
//
//   - HeartbeatInterval 小于等于 0 时默认回退为 25 秒。
//   - RingBufferBytes 小于等于 0 时使用 [DefaultRingBufferBytes]（2 MiB）；
//     否则钳位至 [MinRingBufferBytes] 至 [MaxRingBufferBytes]（1 MiB 至 4 MiB）闭区间。
//   - Workspace、Supervisor 或 NoticePublisher 允许为 nil：为 nil 时跳过工作区路径校验、
//     退化为单进程终止或静默忽略全局通知发布。
//
// [BackgroundManager.CreateUserTerminal] 与 [BackgroundManager.StartSessionPty]
// 在未指定尺寸时默认采用 120x36；未指定工作目录时回退为当前工作目录；未指定命令或 Shell 时回退为平台默认 Shell。
// [BackgroundManager.StartSessionPty] 要求 [StartSessionPtySpec.SessionID] 非空，否则直接返回错误。
//
// # 视口仲裁与多端流控
//
// [BackgroundManager.ControlBackground] 支持四类控制动作：
// 写入 PTY 输入（WritePtyInput）、抢占视口所有权（ClaimViewport）、调整窗口尺寸（ResizePty）与终止任务（KillTask）。
// 为防止多个附着客户端并发调整尺寸导致终端闪烁抖动，本包采用显式视口所有权仲裁：
//
//   - CreateUserTerminal 会将请求上下文中的 x-verdor-client-id 设为初始视口所有者；
//   - 若任务尚未存在视口所有者，首个携带非空客户端 ID 的 ResizePty 请求自动认领所有权；
//   - 非当前所有者发起 ResizePty 时返回 Ok=false 及当前所有者提示，不修改底层 PTY 尺寸；
//   - 客户端可通过 ClaimViewport 显式抢占所有权，并在携带大于 0 的行列数时同步调整 PTY 尺寸。
//
// [BackgroundManager.WatchBackground] 由 RPC 处理协程作为唯一写者驱动 stream.Send，
// 先注册订阅者再读取 [ByteRingBuffer.ReadSince] 进行分块重放（单块上限 32 KiB），
// 并按累计偏移量去重实时广播帧；当某慢消费者队列（容量 256）已满时，
// 广播器以非阻塞方式丢弃该帧，避免阻塞 PTY 读取协程或其他健康订阅者。
//
// # 生命周期、级联回收与并发边界
//
// 两类作用域拥有严格的隔离与清理边界：
//
//   - TASK_SCOPE_WORKSPACE：用户交互终端，跨会话长期存活，仅响应显式 KillTask 或管理器级 [BackgroundManager.KillAll]；
//   - TASK_SCOPE_SESSION：会话级 Agent 后台任务，由 [BackgroundManager.KillBySession] 在会话删除或清理时按进程组级联查杀，
//     不会误伤工作区级用户终端。
//
// 子进程退出后，后台读取协程获得最多 150 毫秒排空尾部输出，随后关闭 PTY 句柄、
// 广播终态变更帧并关闭内部完成信号；主动终止任务时会等待最多 3 秒以确认任务完成。
//
// [BackgroundManager] 与 [ByteRingBuffer] 的全部导出方法均支持多 goroutine 并发安全调用。
package background
