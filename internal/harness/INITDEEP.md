<!-- init-deep:synced@34d452a -->

# harness · 知识索引

## 概述

定义多执行引擎驱动抽象接口 `Driver`（含 `WarmupDriver`、`PoolInvalidatableDriver`、`PoolStatsDriver`）、共享依赖 `DriverDeps` 与线程安全路由注册表 `Registry`（含多账号探测与路由），提供多形态输出归一化、流式长文件编辑进度提取、多协议策略路由、运行中消息分批（`delivery/`）、多引擎后台任务观测与安全日志采尾（`bgtrack/`）、双轨三模回退与跨渠道对话接续原语；向下纳管内生 `bamboo/` 引擎以及 `external/` 下的五大原生外部引擎（通用 ACP + 24 款精选原生态 ACP 目录与托管安装/认证、Antigravity、Pi、Claude Code、Codex）及其共享复用池、子代理追踪与订阅配额只读探针。

## 目录结构

```text
internal/harness/
├── doc.go                        # 包级契约：动态探测缓存、能力位图、薄封装原语与零静默降级
├── driver.go                     # Driver、WarmupDriver、PoolInvalidatableDriver、PoolStatsDriver 与 DriverDeps
├── registry.go / registry_accounts.go
│                                 # Registry：并发探测/预热单飞缓存、多账号路由、InvalidateKind 与严格 OpenSession 路由
├── emitter.go                    # EventEmitter / ScopedEmitter：三段式无死锁关闭、作用域防重与结算幂等
├── normalizer.go / input_codec.go # OutputNormalizer、无 64 KiB 截断 ReadLineFrames/ReadSSEFrames 与 FormatPromptWithContext
├── strategy.go                   # TransportStrategy / StrategyDriver：单引擎内部多协议路由与全策略池管理
├── rollback.go / purger.go / continuation.go
│                                 # RollbackCoordinator 双轨三模回退、ExternalPurgeWorker 异步清理与跨渠道接续契约辅助
├── tool_edit_stream.go / tool_input_path.go # 长文件编辑实时流式进度抽取（CallbackService）与工具路径提取
├── delivery/                     # 运行中消息能力判断、目标轮校验与同源队首分批（design/0054）
├── bgtrack/                      # 多引擎后台任务 10s 晋升状态机、64 KiB 首段缓冲、三级权威去重与 os.OpenRoot SafeFileTailer
│   ├── doc.go / tracker.go / clock.go / ports.go / safe_tail.go
│   └── agy_adapter.go / claude_adapter.go / codex_adapter.go / pi_adapter.go
├── bamboo/                       # 内生 BambooHarness 驱动（HARNESS_KIND_BAMBOO）
│   ├── doc.go / driver.go / session.go / model.go / compact.go / continuation.go / rename.go / rollback.go / tools.go
└── external/                     # 外部执行引擎适配器、24 款精选 ACP 目录/安装/认证、复用池、隔离与配额探针
    ├── doc.go / strategy_adapters.go / warmup.go / continuation.go / stream_boundary.go / accounts_helpers.go
    ├── acp_catalog.go / acp_profile_driver.go / acp_installer.go / acp_auth.go / acp_auth_accounts.go
    │                             # 24 款精选原生态 ACP 白名单、托管安装器（binary/npm-prefix/uv-tool）与 OAuth/终端 PTY 认证协调器
    ├── acp_driver.go / acp_launch.go / acp_client.go / acp_client_fs.go / acp_session.go / acp_boundary.go / acp_pending_question.go / acp_sdk_logger.go / acp_steer.go
    ├── acp_pool.go / acp_mux_conn.go / acp_subagent.go / acp_subagent_meta.go / acp_rollback.go
    │                             # ACPBucketKey 分桶复用池、子代理 L1/L2/L3 状态归并、安全截断 SDK 日志适配器与预分叉回退
    ├── antigravity_driver.go / antigravity_session.go / antigravity_stream.go / antigravity_steer.go / antigravity_subagent.go / antigravity_subagent_transcript.go / antigravity_rollback.go
    │                             # Antigravity（ACP 优先、同轮交接、子代理 Transcript 采集桥、原生输入预测与 agy clean 隔离）
    ├── pi_driver.go / pi_transport.go / pi_protocol.go / pi_events.go / pi_session.go / pi_tool_stream.go / pi_tools_approval.go / pi_features.go / pi_config_options.go / pi_rollback.go / pi_bridge_embed.go / assets/verdor_bridge.mjs
    ├── claude_driver.go / claude_protocol.go / claude_session.go / claude_rollback.go / claude_quota.go / claude_keychain_*.go
    │                             # Claude Code 双向 stream-json、stop_task 协议直停、原生输入预测、.jsonl 分叉回退与配额探针
    ├── codex_driver.go / codex_protocol.go / codex_pool.go / codex_session.go / codex_rollback.go
    │                             # Codex app-server JSON-RPC 2.0、codexMuxPool 复用、原生输入预测与 thread/rollback
    ├── quota_probes.go / grok_quota.go # Codex/Antigravity/Claude/Grok 只读剩余额度探针与脱敏前账号身份哈希
    └── isolation.go / isolation_pi.go / isolation_claude.go / isolation_codex.go / signal_*.go / helpers.go
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 注册新引擎、多账号路由或池统计/失效 | `driver.go` / `registry.go` / `registry_accounts.go` | 配置指纹变更或 `InvalidateKind` 时排空旧连接桶 |
| 调整后台命令 10s 晋升、去重或日志采尾 | `bgtrack/tracker.go` / `bgtrack/safe_tail.go` | `SourceACPManaged > SourceProtocolNative > SourceToolObserved`，子代理严格排除 |
| 调整 24 款精选 ACP 目录、托管安装或登录闭环 | `external/acp_catalog.go` / `acp_installer.go` / `acp_auth*.go` | 严禁收录 `claude-acp`/`codex-acp`/`pi-acp`；安装落盘 `~/.verdor/daemon/acp-agents/<id>/` |
| 调整 ACP 按桶进程复用池或子代理沙箱 | `external/acp_pool.go` / `acp_mux_conn.go` / `acp_subagent*.go` | 严格遵守 `acpMuxPool.mu -> acpMuxConnection.mu -> acpSession.mu` 锁序 |
| 调整 Antigravity 子代理实时追踪或 Transcript 桥 | `external/antigravity_subagent*.go` / `antigravity_steer.go` | 支持实时生命周期追踪、L3 启发式识别与同轮提示交接 |
| 调整 Claude Code / Codex / Pi 协议、隔离或回退 | `external/{claude,codex,pi}_*.go` / `isolation_*.go` | 含 Claude 协议原生 `stop_task`、按模型探测思考深度档位与原生下一步输入预测 |
| 调整订阅剩余额度只读探针或账号身份哈希 | `external/quota_probes.go` / `claude_quota.go` / `grok_quota.go` | 脱敏前计算账号身份哈希以支撑跨设备配额去重 |
| 调整内生 Bamboo 会话、压缩、接续或回退 | `bamboo/*.go` | 基于 `bamboo-agent` 运行，消费 `models.json`/`auth.json` |
| 调整长文件编辑实时流式进度抽取 | `tool_edit_stream.go` / `external/pi_tool_stream.go` | 经纯内存 `CallbackService` 扇出，不落 SQLite |

## 约定

- **无静默降级路由**：`Registry.OpenSession` 严格按请求的 `HarnessKind` 与 `providerID` 路由，绝不静默切换至其他引擎；`settings.json` 禁用时强制 `Available = false`；
- **精选白名单与原生隔离**：Claude Code、Codex 与 Pi 走各自原生协议适配器，严禁归入 `acp_catalog.go` 24 款精选 ACP 池；托管安装绝不静默后台下载且仅消费白名单载体；
- **`bgtrack` 分层与只读边界**：`internal/harness/bgtrack` 仅依赖标准库、`gen/verdor/core/v1` 与 `internal/contracts`，严禁引入 `internal/background`/`internal/daemon`/`internal/storage`；外部观测任务默认 `CanWriteInput=false`、`CanResizeViewport=false`，仅活跃 Claude Code 绑定 `ExternalTaskId` 开放协议直停 `CanStopDirectly=true`；
- **进程复用与锁序红线**：共享 ACP 池仅允许进程级不可热变属性（`ACPBucketKey`）完全一致的会话复用；外部子代理每次 FS 回调实时与父会话最新 `sandboxAllowedRoots` 求交集；
- **安全外部日志采尾**：`SafeFileTailer` 使用 `os.OpenRoot` 逐段 `Lstat` 校验并确认常规文件，兼容 macOS `/tmp -> /private/tmp` 且阻断软链逃逸/FIFO/设备文件。

## 反模式

- 在某驱动不可用时静默回退到另一可用引擎；
- 未经 `supervisor.ProcessSupervisor` 启动外部长生命周期子进程；
- 在持有 `acpMuxConnection.mu` 期间启动子进程、发 ACP RPC 或反向调用 `acpMuxPool`；
- 使用默认 64 KiB `bufio.Scanner` 读取外部 CLI 长 JSON/SSE 帧（必须用 `ReadLineFrames` / `ReadSSEFrames`）；
- 把子代理委派工具或子代理任务类型混入 `bgtrack` 后台任务列表（子代理仅归口「智能体」视图）。

## 调试路径

1. **引擎探测不到或思考深度档位缺失** → 用 `verdor ctl harnesses --force --json` 复核 `settings.json` 路径覆盖、`PATH` 及按模型探测能力；
2. **ACP 多会话复用异常、日志刷屏或旧配置未生效** → 核查 `ACPBucketKey`、`acp_sdk_logger.go` 截断适配与 `Registry.InvalidateKind` 排空逻辑；
3. **后台任务未晋升或日志缺失** → 排查 `bgtrack` 10s 晋升门禁、`SourceTier` 去重及 `SafeFileTailer` 根目录授权；
4. **测试验证** → 运行 `go test ./internal/harness/...`。
