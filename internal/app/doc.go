// Package app 负责装配 VerdorDaemon 的 bamboo-base/application/v2 运行时生命周期、主机文件锁与端点元数据原子发布、`--ephemeral` 边车隔离守护以及单二进制多模式 CLI 分发。
//
// 本包依据 spec/0002、spec/0005、spec/0010、spec/0017、design/0001、design/0002、design/0003、
// design/0004、design/0014、design/0017、design/0028、design/0033、design/0036、design/0056、
// design/0058、design/0061、design/0062、design/0065、design/0066、design/0067、design/0068、
// design/0071、design/0077、design/0078、design/0079、design/0080、design/0085、design/0087、
// design/0089、design/0090、design/0092 与 design/0093 处于守护进程编排与命令行入口层，
// 向上承接 `cmd/verdor` 的命令调度与信号上下文，向下协调 `internal/contracts`、`internal/config`、
// `internal/storage`、`internal/supervisor`、`internal/background`、`internal/project`、`internal/workspace`、
// `internal/daemon`、`internal/plugin`、`internal/mcpbridge`、`internal/skills`、`internal/artifact`、
// `internal/automation`、`internal/browser`、`internal/computer`、`internal/usage`、`internal/platformai`、
// `internal/netproxy`、`internal/updater` 与 `internal/transport` 等全部内部子系统（严格遵循 incidents/0007、
// incidents/0013 与 incidents/0019 防回归红线）。
//
// # 核心类型与职责
//
//   - [RuntimeDeps]、[RuntimeOption] 与 [NewRuntime]：注入配置管理器、持久化存储、工作区与 Harness 驱动等契约依赖，
//     构造未产生 I/O 副作用的 [Runtime] 实例；启动期统一完成全链路网络代理中枢 `netproxy.Manager`（design/0089）、
//     `ExternalMCPPool`（含 incidents/0007 审批守卫）、`SkillRegistry`、`artifact.Service` 与产物 13 工具（design/0071）、
//     `automation.Service` / `GitTriggerWatcher` / `WebhookServerController`（design/0065）、
//     `browser.ClientBridgeHub`（design/0061 / design/0090）、本机专用 `computer.BridgeHub`（design/0062）、
//     `usage.QuotaManager`（design/0056 / design/0066）、`platformai` 高阶能力（design/0067 / design/0092）、
//     原生内置工具通道观测器（design/0093）及窄领域脱敏插件宿主适配器的接线。
//   - [Runtime]：通过 [Runtime.Run] 执行完整的守护进程生命周期（获取主机锁、初始化子系统、启动本机 UDS/Named Pipe、
//     非阻塞挂接 [DirectTLSController] 与多 VerdorHub 增量热重载控制器 `hubRelayController`、发布端点、阻塞至取消或停机），
//     并通过 [Runtime.Shutdown] 与 [Runtime.Ready] 对外同步状态。
//   - [DirectTLSController]：按需热启停 Direct TLS 1.3 TCP 监听器，负责持久化高位端口分配（49152–65535）、
//     15 秒网卡变更巡检、ECDSA P-256 端点元数据签名广播、一次性 `vpair_` 离线配对槽位管理以及 `vdir_` 客户端凭据鉴权（design/0085）；
//     彻底移出 `publisherRequires`，绑定失败仅告警降级 Relay-only，绝不阻塞本机 UDS 上线。
//   - [HostLock] 与 [AcquireHostLock]：按平台提供非阻塞排他主机锁（Unix `flock` / Windows `LockFileEx`），
//     避免同机同配置目录重复启动常驻守护进程，并支持 `--wait-lock-ms`（上限 [MaxWaitLockTimeout] = 60s）接力等待窗口。
//   - [WriteEndpointAtomic]、[ReadEndpoint] 与 [RemoveEndpointIfEpoch]：以 `0600` 权限和临时文件原子重命名方式读写
//     `endpoint.json`，并在清理时校验 `daemon_epoch`。
//   - [ProbeInstallInfo] 与 [InstallProbeOptions]：按 design/0036 与 design/0058 确定性探测宿主安装形态与原地自更新可写性，
//     配合接力重启完成闭环升级。
//   - [DependencyFactory] 与 [RunCLI]：解耦构造依赖、初始化脱敏按容量滚动的运行期日志文件（`daemon.log` / `daemon.log.1`，
//     单文件 5 MiB、0600 权限且拒绝符号链接，依据 design/0077），并分发 `daemon`、`once`、`identity`、`ctl`、`mcp-bridge`、
//     `update`、`version` 与 `help` 子命令。
//
// # 典型用法
//
// 以下示例构建并启动一个配置完整的 [Runtime]，等待监听器就绪后触发优雅停机：
//
//	rt, err := app.NewRuntime(app.RuntimeDeps{
//		Config:        cfgMgr,
//		Store:         store,
//		Workspace:     wsMgr,
//		Harnesses:     harnesses,
//		DaemonVersion: "0.1.0",
//	})
//	if err != nil {
//		return err
//	}
//	errCh := make(chan error, 1)
//	go func() { errCh <- rt.Run(ctx) }()
//	select {
//	case <-rt.Ready():
//	case err := <-errCh:
//		return err
//	}
//	return rt.Shutdown()
//
// # 常驻模式与临时边车模式边界
//
// 默认常驻模式（`Ephemeral == false`）严格遵循以下契约：
//
//   - 获取 `paths.LockFile` 排他锁，竞争失败时返回包裹 [contracts.ErrDaemonLocked] 的错误；
//   - 解析本地传输路径（Unix UDS 依次回退自 `RuntimeDeps.SocketPath`、`settings.json` 与 `paths.DefaultSocketPath`；
//     Windows 使用当前用户 SDDL 保护的 Named Pipe，依据 incidents/0013），并启用 `paths.StateDir` 进行跨代际受管进程追踪与孤儿清理；
//   - 挂载 [DirectTLSController] 与多 VerdorHub 中继热重载控制器（均不阻塞 `endpoint.json` 发布），按需拉起 Direct TLS 与外联中继；
//   - 启用常驻本地 Git 分支推进触发器与可选通用 Webhook HTTP 监听器（design/0065）；
//   - UDS 插件保持 `UnlinkOwnOnClose = false` 以遵循不盲删公共套接字路径的约束；
//   - 在监听器启动后原子发布 `endpoint.json`，并在停机阶段通过 [RemoveEndpointIfEpoch] 仅删除属于自身 `daemon_epoch` 的端点文件，绝不误删继任实例的新端点。
//
// 临时边车模式（`Ephemeral == true`）面向 Electron 等宿主的按需隔离拉起场景：
//
//   - 构造阶段即要求显式指定非空 `SocketPath`，否则 [NewRuntime] 返回包裹 [contracts.ErrInvalidArgument] 的错误；
//   - 严格跳过 `daemon.lock` 与 `endpoint.json`，清空进程监督 `stateDir`（纯内存追踪），并强制关闭 Direct TLS、Hub Relay、Git 触发器与 Webhook 监听；
//   - 设置 UDS 插件 `UnlinkOwnOnClose = true`，退出时仅当磁盘文件设备号与 inode 仍属于自身才清理临时套接字；
//   - 后台监听父进程标准输入（或自定义 [RuntimeDeps.ParentWatchReader]）EOF 以及父进程 PID 变化（`os.Getppid() == 1` 或变更，可由 [RuntimeDeps.DisableParentPIDWatch] 关闭），任一触发即自动调用 [Runtime.Shutdown]。
//
// # CLI 子命令与离线回退
//
// [RunCLI] 解析并调度单二进制入口（支持 `--verdor-home` 独立隔离运行时根目录，依据 design/0058）：
//
//   - `daemon`：拉起常驻或 `--ephemeral` 守护运行时，支持 `--wait-lock-ms` 在升级/重启接力窗口等待旧实例释放 `daemon.lock`；
//   - `once`：无需获取 `daemon.lock` 或监听网络，使用纯内存进程监管器与后台管理器执行单轮对话并流式输出文本增量；
//   - `identity`：快速读取当前宿主静态节点身份，运行时可达则优先查询活跃端点；
//   - `ctl`：提供 `status`、`stop`、`restart`、`identity`、`harnesses` 与 `doctor` 控制面操作，其中 `identity`、`harnesses` 与 `doctor` 优先通过本机传输通道调用运行中守护进程的 gRPC 接口，不可达时回退为本地离线读取与诊断，`restart` 以独立会话派生新守护进程并接力等待锁与本机端点就绪；
//   - `mcp-bridge`：将仅支持 stdio 的外部 MCP 客户端转发至运行中守护进程的 Loopback HTTP/SSE MCP 网关；
//   - `update`：执行经网络代理适配的自更新检查与 Ed25519 离线验签原地升级（可选 `--restart` 接力重启）；
//   - `version` 与 `help`：输出版本信息（默认回退为 `"0.1.0-dev"`）或命令帮助。
//
// # 生命周期超时与并发约束
//
// 内部通过 `bamboo-base/application/v2` 装配运行时插件图（启动超时 15 秒、优雅停止 5 秒、清理超时 5 秒、总停机超时 15 秒），
// 并向所有传输插件注入 `SettingsLocaleProvider` 以支撑双语结构化错误映射（design/0079 / design/0080）。
// 停机时由核心生命周期工具逆序关闭 Webhook、Git 触发器、`pluginBroker`、`corePool`、外部引擎连接池、`mcpBridge`、`externalMCPPool` 与 `supervisor`。
// [Runtime.Ready]、[Runtime.Shutdown]、[Runtime.SocketPath]、[Runtime.DirectAddr]、[Runtime.DaemonEpoch] 与
// [DirectTLSController] 全部导出方法均可并发安全调用；[Runtime.Run] 会阻塞直至外部 `ctx` 取消、调用 [Runtime.Shutdown] 或收到系统退出信号。
package app
