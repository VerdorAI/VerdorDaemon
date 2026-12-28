// Package storage 实现 VerdorDaemon 的单写者 SQLite WAL 持久化层（Schema v1–v37）。
//
// 本包依据 spec/0006、spec/0010、design/0002、design/0014、design/0016、design/0020、design/0027、
// design/0031、design/0038、design/0040、design/0042、design/0043、design/0050、design/0051、
// design/0054、design/0055、design/0056、design/0063、design/0064、design/0065、design/0067、
// design/0068、design/0071、design/0075、design/0081、design/0082、design/0087 与 design/0088，
// 基于 `bamboo-base-go` SQLite 适配器（纯 Go 零 CGO）封装 [contracts.Store] 及全部可选扩展仓储接口的完整实现，
// 并严格遵守 incidents/0006、incidents/0013 与 incidents/0016 的崩溃恢复、跨平台权限校验与 WAL 并发读防阻塞防线。
//
// # 核心类型与仓储入口
//
// [Open] 是本包的唯一初始化入口，负责目录与文件权限准备、主写单连接约束、WAL 并发只读池初始化、
// PRAGMA 配置、快速完整性校验、版本化向前 Schema 迁移（当前至 v37）以及覆盖索引幂等保障，并返回 [SQLiteStore] 实例。
//
// [SQLiteStore] 按领域组织为以下仓储能力：
//
//   - 会话、归档与回顾：`session_repo.go`、`session_delete.go`、`session_archive.go`、`session_archive_compact.go`、
//     `session_recap.go`（会话主表、归档快照及 30 天过期释放、事件压实、`session_recaps` 与平台增强状态）；
//   - 回合、事件、消息分页与草稿：`event_repo.go`、`composer_draft_repo.go`、`composer_payload.go`、`delivery_repo.go`
//     （单调 `seq` 事务提交、2 MiB 软字节分页窗口、运行中插队/排队投递队列与富载荷草稿）；
//   - 审批、回退检查点与跨渠道接续：`approval_repo.go`、`rollback_repo.go`、`continuation_repo.go`
//     （First-Decision-Wins 条件更新、检查点与外部存储清理任务队列、分段对话接续）；
//   - 虚拟项目、工作区预设与统一全局标签：`project_repo.go`、`workspace_presets.go`、`tag_repo.go`、`context_delta_repo.go`
//     （`registered_repos`、`projects`、`project_mounts`、`workspace_presets`、统一标签定义与 `session_tag_bindings` / `repo_tag_bindings` 双向镜像同步）；
//   - 扩展子系统仓储：`plugin_grant_repo.go`（含 v37 `enabled_mode` 与 `denied_permissions_json`）、
//     `external_discovery_repo.go`（v36 只读外部标准目录发现覆写）、`usage_repo.go`（用量台账与配额缓存）、
//     `right_side_repo.go`（会话级 Right Side 持久化）、`automation_repo.go`（调度计划、事件与运行记录）、
//     `background_task_repo.go`（异步任务与时间线日志）、`plan_repo.go`（活跃执行计划快照）、
//     `artifact_repo.go` 与 `comment_repo.go`（跨会话产物 CAS、版本清单与统一评论线程，v33），以及 `storage_reconcile_repo.go`。
//
// # 典型用法
//
// 守护进程启动时打开数据库，并在退出前释放连接；写入与快照恢复通过 Context 控制：
//
//	store, err := storage.Open(paths.DatabaseFile)
//	if err != nil {
//		return err
//	}
//	defer store.Close()
//
//	seq, err := store.AppendEventTx(ctx, sessionID, event, msg, statusUpdate)
//	if errors.Is(err, contracts.ErrNotFound) {
//		return err
//	}
//	snap, err := store.GetSnapshotData(ctx, sessionID, 200)
//
// # 输入边界与存储安全保证
//
// [Open] 拒绝空路径或纯空白路径，返回 [contracts.ErrInvalidArgument]。
// 传入 `":memory:"` 或以 `"file::memory:"` 开头时启用内存数据库模式，跳过磁盘文件与独立只读池初始化。
//
// 对于磁盘数据库，[Open] 强制以下安全性与数据保护边界：
//
//   - 若父目录或数据库文件本身为符号链接或 Windows Reparse Point，或路径类型不匹配，立即返回 [contracts.ErrConfigInvalid]；
//   - Unix 首次创建时将父目录权限收紧为 `0700`、数据库文件与 `-wal`/`-shm` 伴生文件收紧为 `0600`，Windows 按 NTFS DACL 边界防护（incidents/0013）；
//   - 打开时执行 `PRAGMA quick_check`，遇损坏或只读文件直接返回错误，绝不自动删除、清空或重建受损数据库；
//   - 当数据库内 `schema_migrations` 版本高于当前二进制已知版本（v37）时拒绝降级打开。
//
// # 事务、读写并发池与序保证
//
// [SQLiteStore] 将主写 `sqlDB` 最大打开与空闲连接数固定为 1，确保连接级 PRAGMA（`foreign_keys = ON`、
// `busy_timeout = 5000`、`synchronous = NORMAL` 与磁盘模式 `journal_mode = WAL`）稳定生效，
// 所有写操作通过 `writeMu` 严格串行化（批量挂载归属锁 `bindingMu` 恒先于 `writeMu` 获取），
// 保证同一会话内 [SQLiteStore.AppendEventTx] 与 [SQLiteStore.CommitTurnTx] 分配的 `seq` 严格递增。
//
// 遵循 incidents/0016（BUG 0199），磁盘数据库同时开启 4 连接独立只读连接池 `readDB`
// （经跨平台四斜杠 `file:` URI 携带 `mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(1)`，兼容 Windows 盘符与 UNC），
// 并在启动期幂等保障覆盖索引（`idx_events_session_turn_seq`、`idx_messages_session_active_turn_seq`），
// 解除长流式写入期间切会话/读快照阻塞。
//
// [SQLiteStore.Close] 通过 `sync.Once` 保障并发幂等，按序先关闭 `readDB`，再在 `writeMu` 保护下以 2 秒超时执行
// `PRAGMA wal_checkpoint(TRUNCATE)` 防止 WAL 膨胀，最后关闭主写连接且永不将连接指针置空。
//
// # 使用边界
//
// 本包面向单一守护进程拥有者模型设计，不支持多个外部进程同时直写同一 SQLite 文件。
// 打开与迁移阶段内部采用 10 秒超时上下文；常规读写方法遵循调用方传入的 `ctx` 取消与超时控制。
package storage
