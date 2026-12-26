# 核心运行时与持久化层

## 职责与入口

承担 `VerdorDaemon` 的 CLI 分发与全子系统生命周期装配（`cmd/verdor/main.go`、`internal/app/app.go`、`internal/app/cli.go`）、纯领域契约定义（`internal/contracts/`）、多会话 Actor 池与状态编排（`internal/daemon/`：`DaemonCorePool` / `SessionActor` / `ApprovalBroker` / `NoticeBus` / `CallbackBus`）、单连接 SQLite WAL 持久化（`internal/storage/sqlite.go`：`Open` / `SQLiteStore`）、多账号订阅配额调度（`internal/usage/manager.go`：`QuotaManager`）以及无会话污染的平台高阶 AI 能力底座（`internal/platformai/service.go`：`Runner`）。

CLI 分发由 `app.RunCLI` 承载七类主模式：`daemon`、`once`、`identity`、`ctl`、`mcp-bridge`、`update`、`version`（外加 `help`），全量引擎由 `app.NewDefaultHarnessProvider` 统一装配。

## 依赖与数据流

- 允许依赖方向（经 `go list` 实测验证）：
  - `cmd/verdor` → `internal/app` 及构造默认 `app.DependencyFactory` 所需的基础设施包（`background`、`config`、`contracts`、`storage`、`supervisor`、`workspace`）；
  - `internal/app` → 全仓唯一全量装配枢纽，导入各业务子系统、`gen/verdor/{core,plugin}/v1`、`pkg/pluginsdk`、`plugins` 与 `bamboo-base-go/application/v2`，经 `plugin_adapters.go`、`plugin_git_adapters.go`、`automation_wiring.go` 等窄适配器反转接线；
  - `internal/contracts` → **仅** `gen/verdor/core/v1`（及 `google.golang.org/protobuf/proto`），零其他 `internal/*` 导入；
  - `internal/storage` → `gen/verdor/core/v1`、`internal/contracts`、`internal/i18n`、`internal/runtimesnapshot`、`internal/utility`（及 `bamboo-base` SQLite 适配器、`gorm`、`modernc.org/sqlite`）；
  - `internal/usage` → `gen/verdor/core/v1`、`internal/contracts`、`internal/redact`；
  - `internal/platformai` → `gen/verdor/core/v1`、`internal/config`、`internal/contracts`、`internal/i18n`、`internal/modelcatalog`、`internal/utility`（及 `bamboo-messages`），复用 `internal/config` 共享 `~/.verdor/daemon/{models,auth,settings}.json` 凭据解析链；
  - `internal/daemon` → `gen/verdor/core/v1`、`internal/contracts`、内部共享支撑包（`i18n`、`modelcatalog`、`modelid`、`redact`、`rpcerr`、`runtimesnapshot`、`updater`、`utility`），以及窄范围无环同级复用：`platformai`（高阶 AI 调用）、`usage`（`grpc_usage.go`）、`background`（任务实例与能力判定）、`browser`（`grpc_browser.go`）、`preview`（`grpc_plugin.go`）、`harness` 与 `harness/delivery`（仅工具输入保留/审批与运行中投递辅助，不含具体驱动）、`project`（仅 `NormalizePathKey` / `ScopeArbiter`）、`workspace`（仅 `pool_archive_*.go` 归档预检与恢复纯辅助）。
- 禁止反向依赖：`internal/contracts` 严禁引入任何 `internal/*` 实现包；`internal/storage`、`internal/usage`、`internal/platformai` 严禁引入 `internal/daemon` 或 `internal/app`；`internal/daemon` 严禁直接 `import` `internal/storage`、`internal/config`、`internal/plugin`、`internal/skills`、`internal/mcpbridge`、`internal/artifact`、`internal/automation`、`internal/computer`、`internal/transport`、`internal/supervisor`、`internal/app` 及任何具体执行引擎包（`internal/harness/{bamboo,external,bgtrack}`），相关协作一律经 `internal/contracts` 接口由 `internal/app` 装配注入。
- 数据流：gRPC 请求 → `internal/daemon/grpc_*.go` → `DaemonCorePool` → 单会话协程 `SessionActor`（维护权威 `SessionRuntimeState` 镜像；持久事件分配单调 `seq` + `CommitTurnTx`/`AppendEventTx` 落盘 `SQLiteStore` + 2048 帧环形缓冲扇出至 `WatchSession`/`NoticeBus`；瞬时编辑进度与 Diff 预览绕过 SQLite 直推纯内存 `CallbackBus` 经 `CallbackService.SubscribeCallbacks` 扇出；后台任务经每会话 128 槽保序队列汇聚并阻断休眠）。

## 边界约束

- **纯契约与 121 项错误原因码隔离**：`internal/contracts` 仅保留纯值对象、哨兵错误、`CodedError`（121 项 `ErrorReason`）、`RequestOrigin` 与跨模块接口，从根源消除循环依赖；违反可通过 `go list -f '{{.Imports}}' ./internal/contracts` 检出非预期 `internal/*` 导入。
- **单协程 Actor、循环外副作用与后台队列保序**：每个活跃会话独占一个 `SessionActor` goroutine 串行推进状态，维护 1024 幂等环、2048 帧内存环与 256 帧慢端断路队列；审批后置执行（`actor_approval_exec.go`）与引擎异步重建（`actor_reopen_async.go`）必须迁出主循环；后台任务经每会话 128 槽保序队列（尾部 8 槽专供终态与状态更新预留，防高吞吐日志冲掉终态）驱动并在存在活跃后台任务时阻断休眠；草稿与 Right Side 读写不唤醒休眠 Actor；违反可在 `internal/daemon/actor_test.go`、`background_task_actor_test.go`、`bug_0107_approval_exec_test.go`、`bug_0108_actor_blocking_and_routing_test.go` 检出。
- **纯内存瞬时回调隔离**：`CallbackBus`（每订阅者 128 槽）严禁写入 SQLite `events` 表或 `NoticeBus`，慢端满队仅丢弃最旧瞬时帧绝不阻塞生产者；违反可在 `internal/daemon/callback_test.go` 检出。
- **First-Decision-Wins 审批与 YOLO 安全红线**：`ApprovalBroker.Resolve` 依托 `SQLiteStore.ResolveApproval` 的单事务 `WHERE status = 'pending'` 条件更新确保多端并发仅首个裁决生效；切入全自动（YOLO）模式绝不自动放行 `request_project_mount`、`request_session_archive` 或子会话越界审批；违反可在 `internal/daemon/approval_test.go`、`bug_0117_yolo_mcp_approval_test.go`、`archive_tool_test.go` 与 `internal/storage/approval_isolation_test.go` 检出。
- **归档 v2 与跨渠道接续状态不变量**：会话归档 v2 经四阶段预检捕获 30 天快照，`request_session_archive` 禁止 SubSession 调用、禁止无快照强删、禁止 YOLO 豁免；跨渠道对话接续通过只读 `PrepareContinuation` 预览并在四大崩溃点可幂等恢复；违反可在 `internal/daemon/pool_archive_v2_test.go`、`continuation_actor_test.go`、`continuation_pipeline_test.go` 检出。
- **单连接 SQLite WAL（Schema v35）与只升不降保护**：`SQLiteStore` 固定 `sql.DB` 最大打开/空闲连接数为 `1`，写操作经 `writeMu` 串行化，开启前执行 `PRAGMA quick_check` 且遇损坏绝不自动删库重建，拒绝符号链接并强制目录 `0700`/文件 `0600`（含 `-wal`/`-shm`）；库内迁移版本高于二进制已知最高版本（v35）时拒绝打开；违反可在 `internal/storage/sqlite_concurrency_test.go`、`sqlite_lifecycle_test.go`、`migration_v35_test.go` 检出。
- **防 429 配额三重护栏与锁外 I/O**：`usage.QuotaManager` 强制执行（1）`(providerID, accountID)` `singleflight` 合并、（2）Codex 30s / 其余实时引擎 60s 硬冷却（`force=true` 不可击穿）、（3）`RateLimitError` 共享 `5m → 15m → 30m` 指数退避并保留旧有效窗口不清空卡片；所有快照落库/日志/RPC 前须经 `SanitizeSnapshot` 脱敏，且全部存储、休眠与阈值回调必须在释放 `QuotaManager.mu` 后执行；违反可在 `internal/usage/manager_test.go`、`pacer_test.go`、`quota_identity_hash_test.go` 检出。
- **无会话污染平台 AI 边界**：`platformai.Runner` 强制 `ToolChoice: "none"`、流式采集、默认 `15s` 超时与 `4096` Token 硬上限，绝不写入用户对话历史或触发文件/命令副作用；受控子能力在推理前后须核验 `Assistance`/`PostTurnGrant` 未漂移，关闭或无凭据时统一返回 `contracts.ErrCapabilityDisabled` 降级；违反可在 `internal/platformai/service_test.go`、`assistance_test.go`、`post_turn_bundle_test.go` 检出。
- **常驻与 `--ephemeral` 边车分离**：常驻模式抢占 `HostLock` 后原子发布 `endpoint.json`（停机经 `RemoveEndpointIfEpoch` 仅删自身 `daemon_epoch`）并显式触发 `ReconcileStaleTasksOnStartup`，重启经 `--wait-lock-ms` 锁接力；`--ephemeral` 强制非空 `--socket`，跳过锁、`endpoint.json`、Direct TLS、Hub 中继、常驻 Git 触发器与 Webhook 监听，并在 stdin EOF 或父 PID 变更时退出；违反可在 `internal/app/app_test.go`、`handoff_restart_test.go` 检出。

## 验证

- 执行 `go test ./internal/contracts/... ./internal/app/... ./internal/daemon/... ./internal/storage/... ./internal/usage/... ./internal/platformai/...` 与 `go list -f '{{.Imports}}' ./internal/contracts`，预期全部通过且 `internal/contracts` 不含任何 `internal/*` 导入。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [app 知识索引](../../internal/app/INITDEEP.md)
- [contracts 知识索引](../../internal/contracts/INITDEEP.md)
- [daemon 知识索引](../../internal/daemon/INITDEEP.md)
- [storage 知识索引](../../internal/storage/INITDEEP.md)
- [usage 知识索引](../../internal/usage/INITDEEP.md)
- [platformai 知识索引](../../internal/platformai/INITDEEP.md)
