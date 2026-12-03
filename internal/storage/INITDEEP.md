<!-- init-deep:synced@eeb7f31 -->

# storage · 知识索引

## 概述

基于 `bamboo-base` SQLite 适配器实现的单拥有者持久化层（`contracts.Store`），为会话元数据、结构化消息、单调定序事件流、审批仲裁记录、虚拟项目映射与插件哈希授权提供 WAL 并发读、写串行化与向前 Schema 迁移。

## 目录结构

```text
internal/storage/
├── doc.go                 # 包级契约：单连接约束、WAL、writeMu 与数据保护边界
├── sqlite.go              # Open 入口、权限收紧、PRAGMA quick_check 与事务封装
├── schema.go              # 版本化 Schema 定义与向前迁移（拒绝降级打开）
├── session_repo.go        # 会话 CRUD、元数据更新与外键级联删除
├── event_repo.go          # CommitTurnTx / AppendEventTx / ListEventsAfter / GetSnapshotData
├── approval_repo.go       # RecordApproval / ResolveApproval（First-Decision-Wins）
├── project_repo.go        # registered_repos 与虚拟项目挂载拓扑持久化
├── plugin_grant_repo.go   # 插件哈希锁定授权 CRUD
└── *_test.go              # WAL 并发、生命周期、审批隔离、项目与子会话仓储测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改数据库打开校验或 PRAGMA | `sqlite.go` | 单连接约束（max open/idle = 1）、`busy_timeout=5000` |
| 新增表或升级 Schema 版本 | `schema.go` | 只允许向前迁移，高于二进制版本时拒绝打开 |
| 调整回合与事件原子提交 | `event_repo.go` | `writeMu` 串行分配从 1 开始的 `seq` |
| 排查审批并发竞争 | `approval_repo.go` | 单事务 `WHERE status = 'pending'` 条件更新 |
| 调整项目库与虚拟项目表结构 | `project_repo.go` | SQLite 为虚拟项目拓扑唯一权威真源 |

## 约定

- 底层 `sql.DB` 最大打开与空闲连接数固定为 `1`，保证连接级 PRAGMA（`foreign_keys = ON`、`journal_mode = WAL`、`synchronous = NORMAL`）稳定生效；
- 写操作通过内部互斥锁 `writeMu` 串行化，避免 `SQLITE_BUSY` 并保证同一会话内 `seq` 严格递增；
- 磁盘数据库禁止父目录或文件为符号链接；文件权限严格收紧为 `0700`（目录）与 `0600`（主库及 `-wal`/`-shm` 伴生文件）；
- 打开时执行 `PRAGMA quick_check`，遇损坏或只读数据库直接返回错误，绝不自动删除、清空或重建。

## 反模式

- 调大 `SetMaxOpenConns` 到 >1 导致部分连接丢失 `foreign_keys = ON` 或并发写触发 `SQLITE_BUSY`；
- 多进程同时直写同一 `database.sqlite3`（本包严格面向单一守护进程拥有者模型）。

## 调试路径

1. **数据库打开报 `ErrConfigInvalid`** → 检查 `database.sqlite3` 及父目录是否含符号链接、权限是否越界或是否损坏；
2. **Schema 版本冲突** → 确认二进制未回退到比数据库 `schema_migrations` 更旧的版本；
3. **测试验证** → 运行 `go test ./internal/storage/...`。
