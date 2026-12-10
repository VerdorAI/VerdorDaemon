<!-- init-deep:synced@03c201b -->

# storage · 知识索引

## 概述

基于 `bamboo-base` SQLite 适配器实现的单拥有者持久化层（`contracts.Store`），为会话元数据、结构化消息（含窗口化分页）、单调定序事件流、审批仲裁记录、虚拟项目映射、插件哈希授权、会话语义标签与上下文净变更队列提供 WAL 并发读、写串行化与向前 Schema 迁移（当前 Schema v8）。

## 目录结构

```text
internal/storage/
├── doc.go                  # 包级契约：单连接约束、WAL、writeMu 与数据保护边界
├── sqlite.go               # Open 入口、权限收紧、PRAGMA quick_check 与事务封装
├── schema.go               # 版本化 Schema（v1–v8）定义与幂等向前迁移（拒绝降级打开）
├── session_repo.go         # 会话 CRUD、元数据/置顶/已读位点更新与外键级联删除
├── event_repo.go           # CommitTurnTx / AppendEventTx / GetSnapshotDataWindow / ListSessionMessages
├── approval_repo.go        # RecordApproval / ResolveApproval（First-Decision-Wins + 子代理/Elicitation 字段）
├── project_repo.go         # registered_repos、projects、project_mounts 与修订历史持久化
├── plugin_grant_repo.go    # 插件哈希锁定授权 CRUD
├── tag_repo.go             # session_tag_definitions 与 session_tag_bindings 仓储（1–16 rune / 限 8 标签）
├── context_delta_repo.go   # session_context_deltas（同轮反向 add<->remove 抵消与去重）
└── *_test.go               # WAL 并发、生命周期、审批隔离、项目、标签/净变更与分页仓储测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改数据库打开校验或 PRAGMA | `sqlite.go` | 单连接约束（max open/idle = 1）、`busy_timeout=5000` |
| 新增表或升级 Schema 版本 | `schema.go` | 现为 v8；仅允许向前迁移，高于二进制版本时拒绝打开 |
| 调整回合事务或长会话窗口化分页 | `event_repo.go` | `GetSnapshotDataWindow`（默认 20 条消息 / 2 MiB 软上限）与 `ListSessionMessages` |
| 排查审批并发竞争或结构化交互字段 | `approval_repo.go` | 单事务 `WHERE status = 'pending'` 条件更新；含 `subagent_id`/`elicitation_id` |
| 调整项目库与虚拟项目表结构 | `project_repo.go` | SQLite 为虚拟项目拓扑唯一权威真源 |
| 调整会话标签或上下文变更队列 | `tag_repo.go` / `context_delta_repo.go` | 标签大小写不敏感查重与未消费变更同轮抵消 |

## 约定

- 底层 `sql.DB` 最大打开与空闲连接数固定为 `1`，保证连接级 PRAGMA（`foreign_keys = ON`、`journal_mode = WAL`、`synchronous = NORMAL`）稳定生效；
- 写操作通过内部互斥锁 `writeMu` 串行化，避免 `SQLITE_BUSY` 并保证同一会话内 `seq` 严格从 `1` 开始递增；
- 磁盘数据库禁止父目录或文件为符号链接；文件权限严格收紧为 `0700`（目录）与 `0600`（主库及 `-wal`/`-shm` 伴生文件）；
- 打开时执行 `PRAGMA quick_check`，遇损坏或只读数据库直接返回错误，绝不自动删除、清空或重建；
- `RecordContextDelta` 必须在单事务内对同 `(session_id, category, target_key)` 的未消费记录执行反向（`add <-> remove`）抵消与同向去重。

## 反模式

- 调大 `SetMaxOpenConns` 到 >1 导致部分连接丢失 `foreign_keys = ON` 或并发写触发 `SQLITE_BUSY`；
- 多进程同时直写同一 `database.sqlite3`（本包严格面向单一守护进程拥有者模型）；
- 对长会话全量无界拉取消息历史而绕过 `GetSnapshotDataWindow` 与 `ListSessionMessages` 游标分页。

## 调试路径

1. **数据库打开报 `ErrConfigInvalid`** → 检查 `database.sqlite3` 及父目录是否含符号链接、权限是否越界或是否损坏；
2. **Schema 版本冲突** → 确认二进制未回退到比数据库 `schema_migrations` 更旧的版本（当前最新 v8）；
3. **测试验证** → 运行 `go test ./internal/storage/...`。
