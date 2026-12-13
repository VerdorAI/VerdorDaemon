<!-- init-deep:synced@03c201b -->

# harness · 知识索引

## 概述

定义多执行引擎驱动抽象接口 `Driver`（含 `WarmupDriver`、`PoolInvalidatableDriver`、`PoolStatsDriver`）、共享依赖注入 `DriverDeps` 与线程安全路由注册表 `Registry`，提供多形态输出归一化与多协议策略路由薄封装原语，并纳管内生 `bamboo/` 引擎与 `external/` 下的外部执行引擎驱动（ACP、Antigravity、Pi、Claude Code 与 Codex，含按桶进程复用池、ACP 子代理三态路由、各引擎隔离/回退/分叉与预热）。

## 目录结构

```text
internal/harness/
├── doc.go                        # 包级契约：动态探测缓存、能力位图、薄封装原语与零静默降级
├── driver.go                     # Driver、WarmupDriver、PoolInvalidatableDriver、PoolStatsDriver 与 DriverDeps
├── registry.go                   # Registry：并发探测/预热单飞缓存、InvalidateKind 与严格 OpenSession 路由
├── emitter.go                    # EventEmitter / ScopedEmitter：三段式无死锁关闭、作用域防重与结算幂等
├── normalizer.go                 # OutputNormalizer、StreamUTF8Chunks、无 64 KiB 截断 ReadLineFrames 与 ReadSSEFrames
├── input_codec.go                # FormatPromptWithContext：@mention / 文件链接拼装与二进制附件门禁
├── strategy.go                   # TransportStrategy / StrategyDriver：单引擎内部多协议路由与全策略池管理
├── rollback.go / purger.go       # RollbackCoordinator 双轨三模回退协调器（对话策略 + 工作区快照正交编排、<=50 滑动窗口/持久化 redoStack）与 ExternalPurgeWorker 异步发件箱清理
├── *_test.go                     # 注册表、并发发射器、超长帧/SSE/UTF-8、回退薄封装与多策略路由单元测试
├── delivery/                     # 运行中消息的能力判断、目标轮校验与同源队首分批（design/0050）
├── bamboo/                       # 内生 BambooHarness 驱动（HARNESS_KIND_BAMBOO，直接消费 models/auth/settings）
│   ├── doc.go / driver.go        # Driver（Probe / 零子进程 Warmup / Open）
│   ├── session.go                # BambooSession：多轮对话循环、热切模型与审批挂钩；追问由 Actor 代排
│   ├── rollback.go               # Bamboo 原生 MemoryStore 零损回退重建策略
│   └── tools.go                  # 工作区只读工具与内置 pluginBridgeTool
└── external/                     # 外部执行引擎适配器、策略桥接、共享复用池与沙盒隔离
    ├── doc.go                    # 外部驱动契约、协议优先级与权限仲裁
    ├── strategy_adapters.go      # DriverAsStrategy：将既有 Driver 无侵入适配为 TransportStrategy
    ├── warmup.go                 # ACPDriver / AntigravityDriver / PiDriver 无副作用建会前 Warmup
    ├── acp_driver.go / acp_launch.go / acp_client.go / acp_client_fs.go / acp_session.go
    │                             # 通用 ACP v2 驱动、stdio 握手、路径沙箱与请求路由
    ├── acp_pool.go / acp_mux_conn.go
    │                             # ACPBucketKey 指纹分桶、多会话共享子进程复用池与空闲/draining 回收
    ├── acp_subagent.go / acp_subagent_meta.go / acp_rollback.go
    │                             # ACP SubAgent 三层识别、零损预分叉回退与共享连接路由换绑
    ├── antigravity_driver.go / antigravity_session.go / antigravity_stream.go / antigravity_rollback.go
    │                             # Antigravity（ACP 预分叉回退 + agy clean 隔离回收；stream-json 诚实 Unsupported）
    ├── pi_driver.go / pi_transport.go / pi_protocol.go / pi_events.go / pi_session.go / pi_rollback.go
    │                             # Pi JSONL RPC 驱动、流解析、navigateTree 原位回退与 os.OpenRoot 安全清理
    ├── pi_tools_approval.go / pi_features.go / pi_config_options.go
    │                             # Pi 审批桥接、Slash/队列/Fork 扩展与模型/思考深度动态配置
    ├── pi_bridge_embed.go / assets/verdor_bridge.mjs
    │                             # 内嵌零依赖 Pi 桥接扩展按内容哈希释放与版本清理
    ├── claude_driver.go / claude_protocol.go / claude_session.go / claude_rollback.go
    │                             # Claude Code 双向 stream-json RPC 驱动、控制审批与 .jsonl 非破坏分叉/倒带
    ├── codex_driver.go / codex_protocol.go / codex_pool.go / codex_session.go / codex_rollback.go
    │                             # OpenAI Codex app-server JSON-RPC 2.0 驱动、codexMuxPool 按桶复用与 thread/rollback
    ├── isolation.go / isolation_pi.go / isolation_claude.go / isolation_codex.go / signal_*.go / helpers.go
    │                             # verdor_managed/passthrough 隔离配置、Pi/Claude/Codex 标志探针与跨平台信号
    └── *_test.go                 # Mock ACP/Agy/Pi/Claude/Codex、池化复用、子代理、隔离与真机 E2E 测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 注册新引擎、失效缓存或池化统计 | `driver.go` / `registry.go` | 配置指纹变更或 `InvalidateKind` 时清理探测与预热缓存 |
| 新增协议策略或 I/O 归一化封装 | `emitter.go` / `normalizer.go` / `input_codec.go` / `strategy.go` | 统一事件发射、无 64 KiB 截断切帧与 `StrategyDriver` 多协议路由 |
| 修改内生 Bamboo 对话循环或内置工具 | `bamboo/driver.go` / `bamboo/session.go` / `bamboo/tools.go` | 基于 `bamboo-agent` 运行，消费 `models.json`/`auth.json` |
| 复用既有外部驱动作为策略 | `external/strategy_adapters.go` | `DriverAsStrategy` 原样透传 `HarnessSession` 全部可选能力与连接池 |
| 调整 ACP 按桶进程复用池或排空逻辑 | `external/acp_pool.go` / `external/acp_mux_conn.go` | 严格遵守 `acpMuxPool.mu -> acpMuxConnection.mu -> acpSession.mu` 锁序 |
| 修改 ACP SubAgent 路由或沙箱裁剪 | `external/acp_subagent.go` / `external/acp_subagent_meta.go` | 三态 Patch 语义与动态读取父会话 `sandboxAllowedRoots` 求交集 |
| 修改 Antigravity 或通用 ACP 启动/FS | `external/acp_*.go` / `external/antigravity_*.go` | 关注 `VERDOR_ACP_COMMAND` 与优先 `acp` 协议 |
| 修改 Pi 隔离、内嵌桥接或 Fork/队列 | `external/pi_*.go` / `external/isolation_pi.go` | 按内容哈希释放 `verdor-bridge-<sha8>.mjs` 并做 `pi --help` 探针 |
| 修改 Claude Code `stream-json`、控制面或分叉 | `external/claude_*.go` / `external/isolation_claude.go` | 按 `claude --help` 探针构建隔离与 `.jsonl` 安全路径/分叉 |
| 修改 Codex `app-server` 复用池、Steer 或回退 | `external/codex_*.go` / `external/isolation_codex.go` | 按桶复用 `codexMuxPool`、v2 schema 映射与 `thread/rollback` |
| 修改各引擎建会前预热行为 | `bamboo/driver.go` / `external/warmup.go` / `external/claude_driver.go` / `external/codex_driver.go` | `WarmupHarness` 优先借用同桶热连接或隔离临时探测 |

## 约定

- `Registry.OpenSession` 严格按调用方指定的 `HarnessKind` 路由，**绝不静默降级或自动切换**至其他引擎；
- 当 `settings.json` 将某引擎设为 `Enabled: false` 时，`Registry` 强制覆盖 `Available = false`；
- `OpenSession` 命中缓存且结果为不可用时，会自动以 `forceProbe = true` 触发一次重探，确保新安装的 CLI 立即生效；
- 驱动必须如实声明 `HarnessCapabilities`（流式、审批、参数改写、Steer、FollowUp、会话恢复），注册表自动补全非 nil 零值位图；
- 共享 ACP 连接池仅允许进程级不可热变属性（`ACPBucketKey`：二进制、mtime/size、`isolation_mode`、`auto_approve`、`sandbox`、`enable_elicitation`、参数与环境指纹）完全一致的逻辑会话复用；
- 外部子代理严禁缓存静态沙箱根目录，每次 `fs/read_text_file` / `fs/write_text_file` 回调须实时与父会话最新挂载根目录求交集。

## 反模式

- 在某一驱动不可用时擅自回退到另一个可用引擎（违反无静默降级契约）；
- 未将外部子进程接入 `supervisor.ProcessSupervisor` 导致会话终止后遗留孤儿进程；
- 在持有 `acpMuxConnection.mu` 期间启动子进程、发起 ACP RPC 或反向调用 `acpMuxPool` 方法（破坏锁序死锁）；
- 使用默认 64 KiB `bufio.Scanner` 读取外部 CLI 长 JSON/SSE 帧（须用 `ReadLineFrames` / `ReadSSEFrames`）。

## 调试路径

1. **引擎探测不到但本地已安装** → 用 `verdor ctl harnesses --force`（或传 `forceProbe=true`）检查 `settings.json` 覆盖路径与 `PATH`；
2. **ACP 多会话复用异常或旧配置未生效** → 核查 `ACPBucketKey` 字段及 `Registry.InvalidateKind` 是否将旧桶标记 `draining`；
3. **Steer / FollowUp / Fork 报 `Unimplemented`** → 核查对应驱动在 `Probe` / 会话创建时上报的 `HarnessCapabilities`；
4. **测试验证** → 运行 `go test ./internal/harness/...`。
