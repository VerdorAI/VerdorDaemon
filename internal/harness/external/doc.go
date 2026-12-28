// Package external 实现 VerdorDaemon 对接外部 CLI、原生 RPC 引擎与 25 款精选原生态 ACP 代理的
// 标准 [harness.Driver] 适配器集合、多会话连接复用池、托管下载安装器、统一认证协调器与订阅额度探针。
//
// 本包依据 spec/0007、design/0003、design/0017、design/0031、design/0032、design/0038、
// design/0039、design/0040、design/0042、design/0043、design/0046、design/0048、design/0049、
// design/0050、design/0054、design/0056、design/0066、design/0068、design/0075、design/0081、
// design/0085、design/0089、design/0093，以及 research/0012、research/0013、research/0020、
// research/0023、research/0025、research/0026、research/0032、research/0045 与
// incidents/0006、incidents/0007、incidents/0008、incidents/0012、incidents/0019，
// 位于外部执行引擎适配层：向下封装异构子进程装配、按桶进程复用池、隔离档案构建（[IsolationProfileBuilder]）、
// 多账号环境隔离、子代理与后台任务观测以及标准流协议编解码；
// 向上统一实现 [harness.Driver]、[harness.WarmupDriver]、[harness.PoolHealthDriver]、
// [harness.QuotaProbeDriver]、[harness.AccountQuotaProbeDriver]、[harness.ContinuationDriver]
// 与 [contracts.HarnessSession]（含多项可选能力接口），由宿主入口注册至 [harness.Registry]。
//
// # 核心适配器矩阵与 25 款精选 ACP 目录
//
// 本包遵循「协议优先（Protocol-First）」原则提供六类外部驱动构造与注册入口：
//
//   - [ACPDriver]（[NewACPDriver]）与 [ACPProfileDriver]（经 [RegisterCuratedACPDrivers] /
//     [RegisterCuratedACPDriversWithProxy] 注册）：通用 ACP v2 适配器与 25 款精选原生态 ACP 目录
//     （12 款国际 + 7 款国内含 DeepSeek Harness `dsh --profile acp` + 6 款顶级开源，design/0046）。
//     依托 [ACPBucketKey] 与共享 ACP 连接复用池（`acpMuxPool`）按二进制指纹、隔离域、代理代次与权限边界复用常驻进程，
//     动态注册并归并 ACP 外部子代理（L1/L2/L3 状态收敛与早到事件暂存）、通过 `internal/harness/plan`
//     与 `internal/harness/bgtrack` 统一投影步骤进度与后台长命令，支持反应式图像降级重试、JSON 二元组复合模型值、
//     空值思考深度透传及会话预分叉原位回退（design/0040）；
//     同时暴露共享的 [OpenACPSession]、[ACPLaunchConfig] 与 [DriverAsStrategy] 供同包适配器复用完整 ACP 能力；
//   - [AntigravityDriver]（[NewAntigravityDriver]）：Google Antigravity CLI（`agy`）适配器，
//     优先使用 `acp` 协议（`agy acp --stdio`），支持基于实测握手门禁的同轮串行交接插入（`agyPromptChain`，
//     design/0054 §2.3）、三态子代理实时追踪与 transcript 增量采尾（design/0081）及只读配额探针；
//     回退支持 `stream-json` 协议；
//   - [ClaudeCodeDriver]（[NewClaudeCodeDriver]）：Anthropic Claude Code 原生双向 `stream-json` RPC 适配器
//     （`claude -p --input-format stream-json --output-format stream-json --permission-prompt-tool stdio`，design/0048），
//     支持实时双向 `control_request`/`control_response`（含 `AskUserQuestion`、文件与 Bash 审批及权限规则）、
//     动态切换模型/思考深度/权限模式、[contracts.SlashCommandsSession]、[contracts.ForkableSession]
//     （非破坏性 `.jsonl` 复制分叉与倒带回退）、双轨步骤进度追踪（design/0075）、协议原生 `stop_task`
//     后台单任务直停（design/0081）、被动 `rate_limit_event` 与受控 OAuth Usage 配额探针（design/0056 & design/0068），
//     以及按 CLI `--help` 探针构造的 `verdor_managed` 隔离环境（[ClaudeIsolationProfile]）；
//   - [CodexDriver]（[NewCodexDriver]）：OpenAI Codex 原生 JSON-RPC 2.0 `app-server --listen stdio://` 适配器
//     （design/0049），依托按账号/工作区指纹/隔离域/代理代次分桶的共享长连接池（[CodexBucketKey] / `codexMuxPool`）
//     复用常驻进程、支持开局 Warmup、动态配置（`model` / `reasoning_effort` / `approval_policy`）、
//     `turn/steer` 原生同轮插话、`turn/plan/updated` 步骤进度、子线程生命周期归并、`thread/rollback` 原位无损回退、
//     `account/rateLimits/read` 配额探针，以及基于 `--sandbox` 与多账号独立 `CODEX_HOME` 构造的零宿主污染隔离档案
//     （[CodexIsolationProfile]）；
//   - [PiDriver]（[NewPiDriver]）：Pi 编码代理适配器（`pi --mode rpc`，design/0031），通过双向 JSONL RPC 控制回合与预热，
//     支持内嵌扩展 `verdor-bridge.mjs`（[EnsurePiBridgeExtension]）激活参数级工具审批改写、技能隔离与 MCP 覆盖
//     （[WritePiFallbackMCPConfig]），未挂载桥接扩展时诚实降级，支持 `steer`、`follow_up`、`abort`、
//     [contracts.ConfigOptionsSession]、[contracts.ForkableSession]、[contracts.CompactableSession]、
//     [contracts.SlashCommandsSession] 及隔离 `--session-dir`（[PiIsolationProfile]）。
//
// # 托管安装器、统一认证与全链路代理（design/0046、design/0068 & design/0089）
//
//   - [ACPManagedInstaller]（[NewACPManagedInstaller]，配置 [ACPManagedInstallerOptions]）：
//     实现 Local-First 精选 ACP 代理托管装卸与版本检测，支持官方 ACP Registry 白名单（[DefaultACPRegistryURL]）
//     与静态白名单直连 `npm-prefix`（如 DeepSeek Harness）双通道，所有受管制品隔离落盘于
//     [ManagedAgentsRootDir] 并以 [ManagedAgentManifest] 记录版本元数据；
//   - [ACPAuthCoordinator]（[NewACPAuthCoordinator]，配置 [ACPAuthCoordinatorOptions]）：
//     统一编排精选 ACP 与原生引擎的多账号登录（URL Elicitation、终端认证 PTY、外部凭据指引）、
//     状态校验与错误归类（[AuthErrInvalidProvider] 等）；
//   - [NetworkProxyConfigurable] 与 [ApplyRegistryNetworkProxy]：向全部支持动态代理的外部驱动广播
//     [netproxy.Manager]，并在代理代次变更时自动失效复用池且以唤醒期代次围栏防止切流错位（design/0089）。
//
// # 典型用法
//
// 外部调用方通常通过 [harness.Registry] 统一调度各驱动，也可直接调用驱动的 `Probe` 与 `Open`：
//
//	drv := external.NewACPDriver()
//	info := drv.Probe(ctx, cfg)
//	if !info.Available {
//		return fmt.Errorf("%w: %s", contracts.ErrPreconditionFailed, info.UnavailableReason)
//	}
//	sess, err := drv.Open(ctx, opts, cfg, harness.DriverDeps{
//		Config:     cfgMgr,
//		Supervisor: sup,
//	})
//	if err != nil {
//		return err
//	}
//	defer sess.Close(ctx)
//
// # 进程组生命周期隔离、路径沙箱与并发边界
//
//   - 进程树与池治理：所有外部子进程均通过 [supervisor.ProcessSupervisor.StartCommand] 在独立进程组启动，
//     `Close` 时先执行协议优雅收尾（如 `session/close` / 关闭 stdin），超宽限期后整树查杀（`-pgid`）；
//     复用池（`acpMuxPool`、`codexMuxPool`）提供空闲进程淘汰、FD 巡检回收与强关接口（incidents/0019），
//     并维护有界尾部缓冲区采集 `stderr` 供故障诊断；
//   - 工作区路径沙箱：ACP `ReadTextFile` / `WriteTextFile` 基于 Go 1.26 `os.OpenRoot` 实时解析并校验授权根目录，
//     外部子代理与父会话最新 `sandboxAllowedRoots` 实时求交集，彻底阻断 `..` 路径穿越与软链逃逸；
//   - 第一方内置工具与配额脱敏：全部外部驱动对接 `internal/nativetool` 解包第一方 `verdor-core` 工具调用并维持单点审批
//     （design/0093）；配额探针在脱敏前计算合法 32 位小写十六进制 `account_identity_hash` 以支持跨设备去重（design/0085）；
//   - 并发与状态收敛：ACP 与 Antigravity `stream-json` 会话同一时刻仅允许单个活跃回合（并发 `StartTurn` 返回
//     [contracts.ErrPreconditionFailed]）；所有会话通过内部互斥锁、关闭通道与 `sync.Once` 收敛事件流，
//     保证并发 `Interrupt`、异常退出与幂等 `Close` 下绝不向已关闭通道写入事件。
package external
