// Command zephyr 是 ZephyrDaemon 的统一单二进制命令行入口，支持常驻守护模式、Electron 临时边车隔离模式、单轮无状态批处理模式与本地运维控制诊断。
//
// 本命令包负责绑定系统信号上下文（`SIGINT`、`SIGTERM`）与核心基础设施构造器，随后通过 [app.RunCLI] 将子命令分发至具体运行时路径。
//
// # 默认装配与基础设施
//
// 二进制入口在构造 [app.DependencyFactory] 时默认接入以下组件（版本号为 `0.1.0-phase1`）：
//
//   - 配置管理器：由 [config.NewManager] 加载 `~/.zephyr/daemon/` 布局（传入 `--home` 时覆盖用户主目录）；
//   - 持久化存储：由 [storage.Open] 打开 `database.sqlite3` 单写入队列 SQLite 数据库；
//   - 工作区管理器：由 [workspace.NewManager] 提供边界校验、Git 状态、Worktree 与技能发现；
//   - Harness 注册表：通过 [harness.NewRegistry] 注册首期外部驱动 [external.NewACPDriver]、[external.NewAntigravityDriver] 与 [external.NewPiDriver]。
//
// # 子命令与运行模式
//
//	zephyr daemon [--foreground] [--ephemeral] [--socket <path>] [--home <dir>]
//	zephyr once "<prompt>" [--harness <kind>] [--workspace <dir>] [--model <provider/id>] [--home <dir>]
//	zephyr ctl <status|stop|doctor|harnesses|identity> [--home <dir>] [--socket <path>] [--json]
//	zephyr version
//	zephyr help
//
// 各子命令的职责切分如下：
//
//   - `daemon`：默认以常驻模式启动 [app.Runtime]，获取 `daemon.lock` 排他锁、监听本地 UDS 与可选 Direct TLS TCP，并原子发布 `endpoint.json`；
//     指定 `--ephemeral` 时进入边车隔离模式，强制要求 `--socket <path>`，跳过主机锁、持久化进程状态与 `endpoint.json`、关闭 Direct TLS TCP，并在标准输入 EOF 或父进程 PID 变化时自动退出；
//   - `once`：在不抢占主机锁或监听端口的前提下，以纯内存进程监管器执行单次 Prompt 并向标准输出流式打印文本增量，退出时回收关联子进程；
//   - `ctl`：提供 `status`、`stop`、`doctor`、`harnesses` 与 `identity` 控制命令，支持 `--json` 结构化输出，其中 `identity`、`harnesses` 与 `doctor` 在守护进程不可达时自动回退至本地离线读取或诊断；
//   - `version`（或 `--version` / `-v`）与 `help`（或 `--help` / `-h` / 无参数）：分别打印版本号与使用说明。
//
// # 环境变量与配置路径
//
//   - `HOME`（Unix）或 `USERPROFILE`（Windows）：未传入 `--home` 时由 `os.UserHomeDir` 解析用户主目录，决定 `~/.zephyr/daemon/` 根目录位置；
//   - `ZEPHYR_ACP_COMMAND`（即 [external.EnvACPCommand]）：当 `settings.json` 未配置 ACP 可执行文件路径或命令选项时作为 ACP 外部 Harness 的回退执行命令；
//   - `auth.json` 中的 `${ENV_VAR}` 占位符：由配置层通过 `os.LookupEnv` 展开（禁止 `!command` 形式的外壳命令凭据）；
//   - `SHELL`（Unix）或 `COMSPEC`（Windows）：被后台任务管理器用于拉起交互或后台 shell 会话。
//
// # 退出状态与生命周期边界
//
// 进程收到 `SIGINT` 或 `SIGTERM` 时触发上下文取消，驱动常驻运行时或单轮任务执行优雅清理与子进程回收。
// 当 [app.RunCLI] 返回 nil 时进程以状态码 `0` 正常退出（`ctl status` 在守护进程未运行或端点失效时输出状态后同样返回状态码 `0`）；
// 出现参数解析失败、依赖初始化错误或运行故障时，向标准错误流输出 `zephyr: <err>` 并以状态码 `1` 退出。
package main
