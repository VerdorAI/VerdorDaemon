// Package storage 实现 VerdorDaemon 的单拥有者 SQLite 持久化层。
//
// 本包依据 spec/0006、spec/0010、design/0002、design/0014、design/0016、design/0020、design/0027、
// design/0031 与 design/0038 基于 bamboo-base SQLite 适配器封装 [contracts.Store] 的完整实现，
// 并遵守 incidents/0006 对单写入连接池与崩溃恢复语义的回归约束，为会话元数据、结构化消息、严格定序的事件流、
// 人机协同审批、虚拟项目挂载、会话语义标签、上下文净变更与插件哈希授权，
// 提供 WAL 并发读支持、外键级联删除、写事务串行化以及 Schema v1–v8（共 13 张表）版本化迁移。
//
// # 核心类型与入口
//
// [Open] 是本包的唯一初始化入口，负责目录与文件权限准备、连接池单连接约束、
// PRAGMA 配置、快速完整性校验以及向前 Schema 迁移，并返回 [SQLiteStore] 实例。
//
// [SQLiteStore] 通过以下方法组履行 [contracts.Store] 契约：
//
//   - 会话管理：[SQLiteStore.CreateSession]、[SQLiteStore.GetSession]、[SQLiteStore.ListSessions]、
//     [SQLiteStore.ListSessionsFiltered]、[SQLiteStore.UpdateSessionMeta]、[SQLiteStore.UpdateSessionBasicMetadata]、
//     [SQLiteStore.ListChildSessions]、[SQLiteStore.DeleteSession]；
//   - 回合、事件与游标分页快照：[SQLiteStore.CommitTurnTx]、[SQLiteStore.AppendEventTx]、
//     [SQLiteStore.ListEventsAfter]、[SQLiteStore.GetSnapshotData]、[SQLiteStore.GetSnapshotDataWindow]、
//     [SQLiteStore.ListSessionMessages]、[SQLiteStore.LoadSessionRuntimeSnapshots]；
//   - 审批仲裁：[SQLiteStore.RecordApproval]、[SQLiteStore.ResolveApproval]、
//     [SQLiteStore.ResolveApprovalForSessionOrParent]、[SQLiteStore.ListPendingApprovals]；
//   - 虚拟项目与挂载仓储：[SQLiteStore.CreateRegisteredRepo]、[SQLiteStore.CreateProject]、
//     [SQLiteStore.CreateProjectMount]、[SQLiteStore.UpdateProjectMountTarget]、[SQLiteStore.DetachProjectMount]、
//     [SQLiteStore.ListProjectMountRevisions]；
//   - 标签与上下文净变更仓储：[SQLiteStore.UpsertTagDefinition]、[SQLiteStore.ListTagDefinitions]、
//     [SQLiteStore.RecordContextDelta]、[SQLiteStore.ListPendingContextDeltas]、[SQLiteStore.ConsumeContextDeltas]；
//   - 插件授权与健康检查：[SQLiteStore.UpsertPluginGrant]、[SQLiteStore.GetPluginGrant]、
//     [SQLiteStore.ListPluginGrants]、[SQLiteStore.DeletePluginGrant]、[SQLiteStore.IntegrityCheck]、[SQLiteStore.Close]。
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
// # 输入边界与存储保证
//
// [Open] 拒绝空路径或纯空白路径，返回 [contracts.ErrInvalidArgument]。
// 传入 ":memory:" 或以 "file::memory:" 开头时启用内存数据库模式，跳过磁盘文件与 WAL 配置。
//
// 对于磁盘数据库，[Open] 强制以下安全性与数据保护边界：
//
//   - 若父目录或数据库文件本身为符号链接，或路径类型不匹配，立即返回 [contracts.ErrConfigInvalid]；
//   - 首次创建时将父目录权限收紧为 0700、数据库文件权限预置为 0600，
//     并在迁移后将其与 -wal/-shm 伴生文件收紧至 0600；
//   - 打开时执行 PRAGMA quick_check，遇损坏或只读文件直接返回错误，
//     绝不自动删除、清空或重建受损数据库；
//   - 当数据库内 schema_migrations 版本高于当前二进制已知版本时拒绝降级打开。
//
// 零值边界方面：写入会话、回合、事件与审批记录时，若传入时间戳为 0，
// 本包自动补填当前 Unix 毫秒时间；[SQLiteStore.GetSnapshotData] 在 recentEventLimit
// 为 0 时默认返回最近 200 条事件；[SQLiteStore.ListSessions] 与 [SQLiteStore.ListEventsAfter]
// 在 limit 为 0 时分别按无上限方式返回全部匹配行。
//
// # 事务、并发与序保证
//
// [SQLiteStore] 底层将 sql.DB 最大打开连接数和空闲连接数固定为 1，
// 确保连接级 PRAGMA（foreign_keys = ON、busy_timeout = 5000、synchronous = NORMAL
// 与磁盘模式 journal_mode = WAL）在每次查询中稳定生效。
//
// 所有写操作均通过内部互斥锁 writeMu 串行化，从而消除 SQLITE_BUSY 竞争并保证同一会话内
// [SQLiteStore.AppendEventTx] 与 [SQLiteStore.CommitTurnTx] 分配的 seq 严格从 1 开始单调递增。
// [SQLiteStore.ResolveApproval] 在单一事务中执行带状态条件 WHERE status = 'pending' 的
// UPDATE，确保并发审批请求严格遵循先决胜出（First-Decision-Wins）语义。
// [SQLiteStore.GetSnapshotData] 使用只读事务保证会话元数据、消息、待审批与近期事件的读视图一致。
//
// # 使用边界
//
// 本包面向单一守护进程拥有者模型设计，不支持多个外部进程同时直写同一 SQLite 文件。
// 打开与迁移阶段内部采用 10 秒超时上下文；常规读写方法遵循调用方传入的 ctx 取消与超时控制。
package storage
