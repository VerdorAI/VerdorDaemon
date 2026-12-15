# 核心运行时与持久化层

## 职责与入口

承担 `VerdorDaemon` 的进程装配、多会话 Actor 调度、跨端 HITL 审批仲裁、全局通知总线、纯内存瞬时回调总线与单写者 SQLite 持久化。主要入口为 `cmd/verdor/main.go`、`internal/app/app.go`（`NewRuntime` / `RunCLI`）、`internal/contracts/`、`internal/daemon/`（`DaemonCorePool` / `SessionActor` / `ApprovalBroker` / `NoticeBus` / `CallbackBus`）及 `internal/storage/sqlite.go`（`Open` / `SQLiteStore`）。

## 依赖与数据流

- 允许依赖方向：`cmd/verdor` → `internal/app` → `internal/daemon`、`internal/storage`、`internal/contracts`、`gen/verdor/core/v1`；`internal/daemon` 仅依赖 `internal/contracts`、`internal/background`、`internal/preview` 与 `gen/verdor/core/v1`；`internal/storage` 仅依赖 `internal/contracts` 与 `gen/verdor/core/v1`。
- 禁止反向依赖：`internal/contracts` 严禁引入任何 `internal/*` 实现包；`internal/daemon` 不得直接 `import` `internal/storage`、`internal/config`、`internal/harness`、`internal/plugin`、`internal/project`、`internal/skills` 或 `internal/mcpbridge`，一切协作经 `internal/contracts` 接口由 `internal/app` 接线。
- 数据流：gRPC 请求 → `internal/daemon/grpc_*.go` → `DaemonCorePool` → 单会话协程 `SessionActor`（持久事件分配单调 `seq` + `CommitTurnTx` / `AppendEventTx` 落盘 `SQLiteStore` + 2048 帧环形缓冲扇出至 `WatchSession` / `NoticeBus`；瞬时编辑进度事件绕过 SQLite 直推 `CallbackBus` 经 `CallbackService.SubscribeCallbacks` 扇出）。

## 边界约束

- **纯契约隔离**：`internal/contracts` 仅保留值对象、哨兵错误、接口与 `gen/verdor/core/v1` 投影，防止循环依赖并固定跨边界语义；违反可通过 `go list -f '{{.Imports}}' ./internal/contracts` 检出非预期 `internal/*` 导入。
- **单协程 Actor 与幂等窗口**：每个活跃会话独占一个 `SessionActor` goroutine 串行推进状态，维护 `IdempotencyTableCapacity`（1024）幂等环与 `SessionSubscriberQueueSize`（256）慢消费者断路队列，避免并发写乱序或慢端拖死广播；违反可在 `internal/daemon/actor_test.go` 检出。
- **First-Decision-Wins 审批仲裁**：`ApprovalBroker.Resolve` 依托 `SQLiteStore.ResolveApproval` 的单事务 `WHERE status = 'pending'` 条件更新，确保并发多客户端仅首个裁决生效；违反可在 `internal/daemon/approval_test.go` 与 `internal/storage/approval_isolation_test.go` 中检出。
- **单连接 SQLite WAL 与数据保护**：`SQLiteStore` 固定 `sql.DB` 最大打开/空闲连接数为 `1`，写操作经 `writeMu` 串行化，开启前执行 `PRAGMA quick_check` 且遇损坏绝不自动删库重建，禁止符号链接且权限收紧为 `0700`/`0600`；违反可在 `internal/storage/sqlite_concurrency_test.go` 与 `sqlite_lifecycle_test.go` 检出。
- **常驻与 `--ephemeral` 边车分离**：常驻模式抢占 `daemon.lock` 并原子发布 `endpoint.json`（停机仅清理自身 `daemon_epoch`）；`--ephemeral` 要求非空 `--socket`，跳过锁与 `endpoint.json`、关闭 Direct TLS，并在 stdin EOF 或父进程 PID 变化时关停；违反可在 `internal/app/app_test.go` 检出。

## 验证

- 执行 `go test ./internal/contracts/... ./internal/app/... ./internal/daemon/... ./internal/storage/...` 与 `go vet ./...`，预期全部通过。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [daemon 知识索引](../../internal/daemon/INITDEEP.md)
- [storage 知识索引](../../internal/storage/INITDEEP.md)
