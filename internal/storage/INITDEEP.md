<!-- init-deep:synced@34d452a -->

# storage · 知识索引

## 概述

基于 `bamboo-base` SQLite 适配器实现的单拥有者持久化层（`contracts.Store` 及多域扩展仓储接口），采用固定单连接 SQLite WAL 模式与 `writeMu` 写串行化，提供 v1–v35 版本化不可变向前 Schema 迁移（覆盖 38+ 业务表），持久化会话元数据与归档快照、结构化消息与窗口分页、单调定序事件流、审批仲裁、虚拟项目与工作区预设、跨渠道对话接续、双轨回退检查点、运行中投递队列与输入舱草稿、Right Side 面板状态、插件哈希授权、全软件统一标签库（含项目绑定）、用量台账与脱敏配额缓存、自动化计划/事件/运行尝试、后台任务与时间线以及产物 CAS 元数据与统一评论线程。

## 目录结构

```text
internal/storage/
├── doc.go                                # 包级契约：单连接约束、WAL、writeMu 串行写与数据保护边界
├── sqlite.go                             # Open 入口、权限收紧、PRAGMA quick_check、单连接设置与事务封装
├── perm_unix.go / perm_windows.go        # 跨平台数据库目录 0700 / 文件 0600 与 Windows 受保护 DACL 加固
├── schema.go / migration_v18.go          # 版本化 Schema（v1–v35）定义、幂等向前迁移与拒绝降级打开守卫
├── session_repo.go / session_delete.go   # 会话 CRUD、元数据/置顶/标题来源、外键级联删除与会话归属锁守卫
├── session_archive.go / session_archive_compact.go / session_recap.go
│                                         # 会话归档 v2（30 天快照到期字段）、历史压缩与会话 Recap 持久化
├── event_repo.go                         # CommitTurnTx / AppendEventTx / GetSnapshotDataWindow / ListSessionMessages
├── approval_repo.go                      # RecordApproval / ResolveApproval（First-Decision-Wins + 子代理/Elicitation 字段）
├── delivery_repo.go                      # session_deliveries（运行中 Steer/FollowUp 投递队列与富载荷持久化）
├── composer_draft_repo.go / composer_payload.go # session_drafts 输入舱草稿持久化与附件载荷编解码
├── right_side_repo.go                    # session_right_sides 会话级 Right Side 面板乐观并发持久化
├── continuation_repo.go                  # session_segments / session_turn_segments / session_continuations / markers（跨渠道接续）
├── rollback_repo.go                      # session_turn_checkpoints 与 pending_external_purges（双轨回退与异步清理发件箱）
├── project_repo.go / workspace_presets.go # registered_repos（含 Git 元数据/图标）、projects、project_mounts 与 workspace_presets
├── tag_repo.go / context_delta_repo.go   # 全软件统一标签库（session_tag_definitions / session_tag_bindings / repo_tag_bindings，v35）与上下文净变更抵消队列
├── plugin_grant_repo.go                  # plugin_grants 插件哈希锁定授权与修订号 CRUD
├── usage_repo.go                         # usage_turn_ledger（五档有界窗口与小时级分桶聚合）与 usage_quota_cache
├── automation_repo.go                    # schedules / automation_events / schedule_runs / automation_attempts / automation_run_sessions
├── background_task_repo.go               # session_background_tasks 与 session_task_timeline_events
├── artifact_repo.go / comment_repo.go    # artifacts / artifact_session_links / artifact_versions / artifact_version_files / artifact_blobs / comment_threads / comment_entries
└── *_test.go                             # WAL 并发、各版本迁移回归（v12–v35）、分页、归档、产物/评论、自动化与用量仓储测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改数据库打开校验、权限或 PRAGMA | `sqlite.go` / `perm_*.go` | 单连接约束（max open/idle = 1）、`busy_timeout=5000`、`PRAGMA quick_check` |
| 新增表或升级 Schema 版本 | `schema.go` | 当前最新 **v35**（`unified_global_tags_and_repo_bindings`）；仅允许向前迁移，禁降级打开 |
| 调整回合事务或长会话窗口分页 | `event_repo.go` | `GetSnapshotDataWindow`（默认 20 条消息 / 2 MiB 软上限）与 `ListSessionMessages` |
| 调整审批并发裁决 | `approval_repo.go` | 单事务 `WHERE status = 'pending'` 条件更新（First-Decision-Wins） |
| 调整归档快照、草稿、Right Side 或投递队列 | `session_archive*.go` / `composer_draft_repo.go` / `right_side_repo.go` / `delivery_repo.go` | v17/v18/v22/v24/v34 对应表 |
| 调整跨渠道对话接续或双轨回退检查点 | `continuation_repo.go` / `rollback_repo.go` | v9/v21 段与检查点表及外部清理发件箱 |
| 调整产物 CAS 元数据与统一评论仓储 | `artifact_repo.go` / `comment_repo.go` | v33 产物版本文件引用计数与评论线程表 |
| 调整自动化、后台任务或用量配额仓储 | `automation_repo.go` / `background_task_repo.go` / `usage_repo.go` | v20/v29/v31 仓储与有界窗口聚合查询 |
| 调整统一标签库、项目库或工作区预设 | `tag_repo.go` / `project_repo.go` / `workspace_presets.go` | v3/v13/v28/v30/v35 仓储 |

## 约定

- **单连接与串行写**：底层 `sql.DB` 最大打开与空闲连接数固定为 `1`，保证 `foreign_keys = ON`、`journal_mode = WAL`、`synchronous = NORMAL` 稳定生效；全部写操作经 `writeMu` 串行化，杜绝 `SQLITE_BUSY` 并确保同会话 `seq` 严格递增；
- **零破坏数据保护**：磁盘数据库拒绝父目录或文件为符号链接；目录 `0700`、主库及 `-wal`/`-shm` 伴生文件 `0600`；打开时执行 `PRAGMA quick_check`，遇损坏或只读直接报错，绝不自动删库重建；
- **Schema 只升不降**：当库内 `schema_migrations` 版本高于当前二进制已知最高版本（v35）时拒绝打开；
- **同轮变更抵消**：`RecordContextDelta` 在单事务内对同 `(session_id, category, target_key)` 的未消费记录执行反向（`add <-> remove`）抵消与同向去重；
- **独立纯依赖边界**：仅依赖 `internal/contracts`、`gen/verdor/core/v1` 与 SQLite 适配器，严禁引入上层业务包。

## 反模式

- 调大 `SetMaxOpenConns` 至 >1 导致部分连接丢失 `foreign_keys = ON` 或触发 `SQLITE_BUSY`；
- 多进程并发直写同一 `database.sqlite3`（严格单拥有者守护进程模型）；
- 对历史消息或用量台账做无界全表查询，绕过 `GetSnapshotDataWindow`、`ListSessionMessages` 或五档有界用量窗口；
- 修改已发布的旧版本号迁移 SQL（新增字段/表必须追加新递增版本号迁移）。

## 调试路径

1. **数据库打开报 `ErrConfigInvalid`** → 检查 `database.sqlite3` 及父目录是否含符号链接、权限是否越界或是否受损；
2. **Schema 版本冲突** → 确认二进制未回退至比数据库 `schema_migrations` 更旧的版本（当前最新 v35）；
3. **跨模块删除或归档事务失败** → 检查外键级联关系及 `WithStableSessionBindings` 锁序；
4. **测试验证** → 运行 `go test ./internal/storage/...`。
