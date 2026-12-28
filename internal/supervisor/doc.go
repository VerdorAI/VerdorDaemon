// Package supervisor 为 VerdorDaemon 提供进程组与会话隔离、受管子进程追踪、先优雅后强杀的进程树回收、跨代际孤儿进程清理以及跨平台打开文件描述符可观测性能力。
//
// 本包依据 spec/0010、spec/0017、design/0003、research/0002、research/0003 并遵守 incidents/0013 与 incidents/0019 的平台与防泄漏防线，
// 位于宿主进程管理层，供 `internal/app`、`internal/background` 与外部 Harness 驱动等模块复用，
// 用于确保会话退出或守护进程异常重启后不会遗留失控子进程树，并为运行期诊断提供零子进程开销的 FD 计数采集。
//
// # 核心类型与职责
//
//   - [ProcessSupervisor]：维护当前代际活跃子进程映射表，并在配置了状态目录时原子持久化至 `managed-procs.json`。
//   - [ProcessSpec]：描述通过 [ProcessSupervisor.StartCommand] 启动子进程所需的命令、环境、标准流与作用域标签。
//   - [ManagedProcess]：表示受监督的进程组句柄，提供 [ManagedProcess.Wait] 与 [ManagedProcess.Kill] 生命周期操作。
//   - [ProcessRecord]：记录落盘的进程元数据（PID、PGID、启动时间戳及平台启动标记、代际与会话归属）。
//   - [ConfigureCommand]：在进程启动前直接向 `*exec.Cmd` 注入跨平台会话或进程组隔离属性，供外部启动器复用。
//   - [ProcessOpenFDCount] 与 [ProcessOpenFileSoftLimit]：纯 Go 零 CGO 采集指定 OS 进程打开文件描述符计数（macOS 经 `SYS_PROC_INFO` `PROC_PIDLISTFDS`、Linux 读 `/proc/<pid>/fd`）与当前进程 `RLIMIT_NOFILE` 软上限（incidents/0019）。
//
// # 典型用法
//
// 以下示例创建纯内存监管器、配置隔离命令并等待进程退出：
//
//	sup, err := supervisor.NewProcessSupervisor("", "epoch-1")
//	if err != nil {
//		return err
//	}
//	mp, err := sup.StartCommand(ctx, supervisor.ProcessSpec{
//		Name:      "my-worker",
//		Scope:     "session",
//		SessionID: "sess-1",
//	})
//	if err != nil {
//		return err
//	}
//	return mp.Wait()
//
// # 跨平台隔离与回收语义
//
// 在 Unix 平台，[ConfigureCommand] 与 [ProcessSupervisor.StartCommand] 通过设置 `Setsid` 为子进程创建独立会话与进程组（可选附带控制终端 `Setctty`），
// 终止时向 `-pgid` 发送 `SIGTERM` 与 `SIGHUP`，并在等待宽限窗口（默认 [DefaultGracePeriod] 2 秒）后升级为 `SIGKILL`。
//
// 在 Windows 平台，命令以 `CREATE_NEW_PROCESS_GROUP` 启动；非 PTY 子进程额外附加 `HideWindow` 与 `CREATE_NO_WINDOW`
// 防止无控制台父进程弹出终端窗口（incidents/0013），而 PTY（ConPTY）子进程严禁附加 `CREATE_NO_WINDOW` 以免破坏伪控制台握手；
// 同时通过 `attachProcessToJob` 尽力绑定至配置了 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的 Job Object，关闭句柄或终止进程时由系统回收整棵进程树。
//
// # 持久化与防 PID 复用保护
//
// 当 [NewProcessSupervisor] 收到非空 `stateDir` 时，会以 `0700` 权限创建目录并通过临时文件加原子重命名维护 `managed-procs.json`（`0600`）。
// 若传入空 `stateDir`（例如 `--ephemeral` 边车或 `once` 模式），监管器仅在内存中追踪进程，不创建目录或写盘。
//
// 守护进程重启后调用 [ProcessSupervisor.ReapOrphans] 清理遗留进程时，会跳过当前 `currentEpoch` 记录与无效 PID，
// 在确认目标进程组仍存活且平台启动标记（Unix `ps` 启动时间或 Windows 进程创建时间）未发生变更后才执行清理，防止因操作系统复用 PID 而误杀无关进程。
//
// # 并发安全与资源边界
//
// [ProcessSupervisor] 内部以互斥锁保护活跃进程表与宽限时长配置，可被多 goroutine 并发调用；
// 实际系统调用与宽限等待均在锁外执行，避免长时间阻塞其他追踪操作。
// 进程状态文件损坏时 [ProcessSupervisor.ReapOrphans] 返回 `0, nil` 以避免阻塞守护进程启动。
package supervisor
