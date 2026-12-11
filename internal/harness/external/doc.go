// Package external 实现 VerdorDaemon 对接外部 CLI 与 Agent 运行时的标准 [harness.Driver] 适配器集合。
//
// 本包依据 design/0003、design/0017、design/0031、design/0032、design/0038、design/0039、design/0048、design/0049 与
// research/0012、research/0013、research/0020、research/0023、research/0025、research/0026、research/0032 位于外部执行引擎适配层，
// 向下封装异构子进程的命令行装配、多会话连接复用池、子代理绑定与标准流协议编解码，
// 向上统一实现 [harness.Driver]、[harness.WarmupDriver] 与 [contracts.HarnessSession]（含多项可选能力接口），由宿主入口注册至 [harness.Registry]。
//
// # 五大外部适配器与协议优先级
//
// 本包提供五款遵循「协议优先（Protocol-First）」原则的外部适配器，分别通过独立构造器创建：
//
//   - [ACPDriver]（[NewACPDriver]）：通用 ACP v2 适配器，通过 stdio JSON-RPC 2.0 驱动任意兼容 ACP 的代理；
//     支持通过 `settings.json` 的 `binary_path`、`options.command`、会话选项或环境变量 [EnvACPCommand] 指定命令，
//     并依托 [ACPBucketKey] 与共享 ACP 连接复用池（acpMuxPool）按二进制指纹、隔离域与权限边界复用底层常驻进程、
//     动态注册 ACP 外部只读子代理（L1/L2/L3 状态归并）、执行 [harness.WarmupDriver] 与连接池按桶回收，
//     同时暴露共享的 [OpenACPSession]、[ACPLaunchConfig] 与 [DriverAsStrategy] 供同包适配器复用完整 ACP 能力；
//   - [AntigravityDriver]（[NewAntigravityDriver]）：Google Antigravity CLI（`agy`）适配器，
//     优先使用 `acp` 协议（启动 `agy acp --stdio` 并复用 [OpenACPSession] 完成会话生命周期、配置预热与审批桥接，
//     同时经由 ACP RPC 应用 `mode`、`model` 与 `effort`）；回退支持 `stream-json` 协议（启动 `agy` NDJSON 多轮打印模式），
//     通过无大小上限的 `bufio.Reader.ReadBytes('\n')` 防止长输出帧被截断；
//   - [PiDriver]（[NewPiDriver]）：Pi 编码代理适配器（`pi --mode rpc`），通过双向 JSONL RPC 控制会话回合与开局 Warmup，
//     支持内嵌扩展 `verdor-bridge.mjs` 注入以激活参数级工具审批改写（`SupportsApprovalRewrite = true`）、
//     技能隔离（`SupportsSkillIsolation`）与 MCP 覆盖（`SupportsMcpOverride`），未挂载桥接扩展时自动诚实降级为 `false`；
//     支持 `steer`、`follow_up`、`abort`、[contracts.ConfigOptionsSession]、[contracts.ForkableSession]、
//     [contracts.CompactableSession]、[contracts.SlashCommandsSession]，并强制使用隔离的 `--session-dir` 与可选隔离 `PI_CODING_AGENT_DIR`；
//   - [ClaudeCodeDriver]（[NewClaudeCodeDriver]）：Anthropic Claude Code 原生双向 `stream-json` RPC 适配器
//     （`claude -p --input-format stream-json --output-format stream-json --permission-prompt-tool stdio`），
//     支持实时双向 `control_request`/`control_response`（含 `AskUserQuestion`、文件与 Bash 审批及权限规则）、
//     动态切换模型/思考深度/权限模式、[contracts.SlashCommandsSession]、[contracts.ForkableSession]（非破坏性 `.jsonl` 复制分叉与倒带回退），
//     以及按 CLI `--help` 探针构造的 `verdor_managed` 隔离环境（`--setting-sources local`、`--strict-mcp-config` 与 `--disable-slash-commands`）；
//   - [CodexDriver]（[NewCodexDriver]）：OpenAI Codex 原生 JSON-RPC 2.0 `app-server --listen stdio://` 适配器，
//     依托按工作区指纹/隔离域/审批边界分桶的共享长连接池（`codexMuxPool`）复用常驻进程、支持开局 Warmup、
//     动态配置（`model` / `reasoning_effort` / `approval_policy`）、`turn/steer` 实时插话、[contracts.CompactableSession]、
//     `thread/rollback` 原位无损回退（与回退重放恢复），并基于 `--sandbox` 与 `CODEX_HOME` 构造零宿主污染隔离档案。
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
// # 进程组生命周期隔离与故障诊断
//
// 所有外部子进程均通过 [supervisor.ProcessSupervisor.StartCommand] 在独立会话与进程组中启动（若未注入
// [harness.DriverDeps.Supervisor]，各适配器会自动构造纯内存回退监管器），避免调用方的短超时 `Open` 上下文误杀长驻会话进程。
//
// 调用 `Close` 停机时，会话先尝试协议层优雅收尾（如 ACP `session/close`、关闭子进程标准输入），
// 在等待短暂宽限窗口后通过 [supervisor.ManagedProcess.Kill] 或 [supervisor.ProcessSupervisor.KillGroup] 清理整棵进程树（`-pgid`），
// 确保工具调用派生的孙进程不会残留。所有适配器均维护有界尾部缓冲区采集标准错误输出，
// 当握手失败或子进程非零退出时自动将 `stderr` 尾部细节附带至错误消息或回合失败事件中。
//
// # 工作区路径沙箱
//
// 在 ACP 协议下，外部代理或受限外部子代理请求读取或写入文本文件（`ReadTextFile`、`WriteTextFile`）时，
// 客户端处理器会实时解析路径中已存在前缀及叶节点的符号链接：主会话校验目标路径位于最新授权沙箱根目录之内，
// 外部子代理严格与父会话当前最新的 `sandboxAllowedRoots` 实时求交集（支持虚拟项目热摘除后权限即刻吊销），
// 任何 `..` 路径穿越、绝对越界路径或指向工作区外部的符号链接逃逸均被拒绝并返回无效参数错误。
//
// # 授权仲裁与并发约束
//
//   - 权限审批桥接：ACP 通过 `RequestPermission`（支持多级子代理与 Elicitation 交互绑定）、Pi 通过 `verdor-bridge.mjs` 与 `extension_ui_request`
//     向外发出 [contracts.CanonicalEventApprovalRequested]，并等待调用方通过 `ResolveApproval` 回传裁决；
//     回合取消、中断或会话关闭会自动解除所有待处理审批并向代理返回取消结果；
//   - 能力边界声明：Antigravity `stream-json` 模式不支持实时审批与 `Steer`/`FollowUp`，ACP 模式不支持 `Steer`/`FollowUp` 且不支持参数改写（`SupportsApprovalRewrite = false`），
//     Pi 仅在成功注入 `verdor-bridge.mjs` 扩展时声明 `SupportsApprovalRewrite = true`（降级直连模式为 `false`），向不支持的能力发起请求返回 [contracts.ErrUnsupported]；
//   - 并发与状态收敛：ACP 与 Antigravity `stream-json` 会话同一时刻仅允许单个活跃回合（并发调用 `StartTurn` 返回包裹
//     [contracts.ErrPreconditionFailed] 的错误）；所有会话通过内部互斥锁与关闭通道收敛 [contracts.HarnessSession.Events]，
//     保证并发 `Interrupt`、异常退出与幂等 `Close` 下绝不向已关闭通道写入事件。
package external
