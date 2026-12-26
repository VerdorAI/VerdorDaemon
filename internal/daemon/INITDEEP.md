<!-- init-deep:synced@34d452a -->

# daemon · 知识索引

## 概述

`VerdorDaemon` 的核心多会话运行时宿主，统筹活跃 `SessionActor` 池、懒唤醒与三层闲置休眠驱逐、单会话单协程事件循环与权威 `SessionRuntimeState` 投影、运行中消息投递（原生 Steer / 边界停段重发 / FollowUp 队列与重启富载荷恢复）、对话途中权限模式/模型/思考深度热切优先与安全边界重启续跑、每会话保序后台任务队列与防休眠保护、跨渠道对话接续与四大崩溃点恢复、会话归档 v2（四阶段风险预检、30 天快照自动释放与受控 `request_session_archive` 工具）、纯内存瞬时回调总线 `CallbackBus`、跨端 HITL 审批仲裁 `ApprovalBroker` 与外部工具统一审批表、全局通知总线 `NoticeBus`、输入舱草稿/Right Side/Recap/自动打标，以及向 `internal/transport` 暴露全套 `verdor.core.v1` gRPC 服务端点适配器。

## 目录结构

```text
internal/daemon/
├── doc.go                                # 包级契约：单协程 Actor、序列号、慢端断路与审批仲裁
├── pool.go / pool_sessions.go / pool_idle.go / pool_tags.go / pool_automation.go
│                                         # DaemonCorePool：会话生命周期、三层闲置治理、统一标签库批量更新与自动化探测
├── pool_archive.go / pool_archive_git.go / pool_archive_preview.go / pool_archive_restore.go / pool_archive_maintenance.go / archive_tool.go
│                                         # 会话归档 v2（四阶段预检、30 天快照 GC、闲置自动归档与 AI request_session_archive 工具）
├── pool_continuation.go / actor_continuation.go / continuation_{budget,extract,i18n,preview,purify,summary}.go
│                                         # 跨渠道对话接续 6 项 RPC、历史净化/预算核算、流式摘要与四大崩溃点恢复
├── actor.go / actor_commands.go / actor_events.go / actor_buffers.go / actor_watch.go / actor_slash.go / actor_rollback.go
│                                         # SessionActor：主循环、1024 幂等环、2048 帧环、慢端断路、/undo·/redo 与双轨三模回退
├── actor_runtime_state.go / actor_lifecycle.go / actor_reopen_async.go / actor_mode_switch.go / actor_approval_exec.go
│                                         # 权威 SessionRuntimeState 镜像、singleflight 懒唤醒、循环外异步重建、热切与循环外审批执行
├── actor_delivery.go / actor_deliver_turn.go / actor_boundary_delivery.go / actor_manage_delivery.go / actor_turn_queue.go
│                                         # 同轮 Steer / ReAct 边界插入 / 宿主队列（上限 64）/ 休眠队列落库与原生下一步输入预测
├── actor_background.go / actor_attachments.go / actor_control_mode.go / attachments_perm_*.go
│                                         # 每会话 128 槽保序后台队列（8 槽终态预留）防休眠、附件暂存与 AI_MANAGED ⇄ USER_TAKEN_OVER 互斥门禁
├── approval.go / external_approval_broker.go / notice.go / notice_summary.go / notice_repo_description.go / callback.go / metadata.go
│                                         # ApprovalBroker、统一外部审批注册表、NoticeBus（512 历史/256 队列）、纯内存 CallbackBus（128 队列）
├── session_draft.go / session_right_side.go / session_recap.go / session_autotag.go / rename_proposal.go / computer_redact.go
│                                         # 输入舱草稿、Right Side 乐观并发持久化、会话 Recap、自动打标、改名提案与 Computer C5 脱敏
├── mcp_bridge_wiring.go / project_tool.go / project_tool_batch.go / project_translate.go / subsession_tools.go / subsession_orchestration_tools.go
│                                         # 会话 MCP 网关接线、虚拟项目挂载/批量工具与跨 Provider 子会话编排工具
├── grpc_{node,node_auth,node_direct,node_installer,node_update,notice,callback,session,archive,workspace,workspace_presets,plugin,project,usage,browser,computer,automation,artifact}.go
│                                         # 除 ConfigService（在 internal/config）与 BackgroundService（在 internal/background）外的全部 gRPC 服务适配
└── *_test.go                             # Actor、懒唤醒、投递/边界插入、回退、归档 v2、接续、标签、自更新、双语错误与回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改会话池、流式建会、闲置驱逐或统一标签管理 | `pool.go` / `pool_sessions.go` / `pool_idle.go` / `pool_tags.go` | `reapIdleOnce`、`GetSessionSnapshot` 窗口分页、批量标签 RPC |
| 修改会话归档 v2、30 天快照清理或 AI 归档工具 | `pool_archive*.go` / `archive_tool.go` / `grpc_archive.go` | `request_session_archive` 禁 SubSession、禁无快照强删、禁 YOLO 豁免 |
| 修改跨渠道对话接续与崩溃恢复 | `pool_continuation.go` / `actor_continuation.go` / `continuation_*.go` | `PrepareContinuation` 只读事务预览与流式摘要授权 |
| 调整单会话主循环、权威运行态或异步重建 | `actor.go` / `actor_runtime_state.go` / `actor_lifecycle.go` / `actor_reopen_async.go` | 1024 幂等环、2048 帧环、`SessionRuntimeState` 修订投影 |
| 调整运行中消息插入、宿主队列或模型/模式热切 | `actor_delivery.go` / `actor_boundary_delivery.go` / `actor_turn_queue.go` / `actor_mode_switch.go` | 严格区分原生同轮 Steer 与安全边界重启续跑 |
| 调整每会话后台任务保序队列或纯内存回调流 | `actor_background.go` / `callback.go` / `grpc_callback.go` | 后台活跃任务阻断会话休眠；`CallbackBus` 不写 SQLite 满队丢最旧瞬时帧 |
| 调整输入舱草稿、Right Side 面板或平台 AI 回合后能力 | `session_draft.go` / `session_right_side.go` / `session_recap.go` / `session_autotag.go` | 草稿与 Right Side 读写均不唤醒休眠 `SessionActor` |
| 修改审批仲裁或统一外部工具审批注册表 | `approval.go` / `external_approval_broker.go` / `actor_approval_exec.go` | First-Decision-Wins；审批副作用迁出 Actor 主循环执行 |
| 修改节点直连配对、引擎托管安装、认证或自更新 | `grpc_node*.go` | `CreateDirectPairLink`（仅 UDS/Hub）、`InstallHarness` / `UpdateDaemon` 远端开关守卫 |
| 调整 AI 托管控制权与跨 Provider 子会话编排 | `actor_control_mode.go` / `subsession_*.go` | `TakeoverSession`/`ReleaseSessionControl` 与 8 项子会话工具 |

## 约定

- **单协程 Actor 与序列号不变量**：每个活跃会话独占一个 `SessionActor` goroutine 串行分配 `seq`；幂等环容量 `1024`，内存帧环容量 `2048`；慢消费者队列（`256`）溢出仅对该订阅者发 `StreamGapEvent`（`ResourceExhausted`），绝不阻塞 Actor；
- **循环外异步副作用**：审批后置执行（`actor_approval_exec.go`）与 Harness 重建（`actor_reopen_async.go`）均迁出 Actor 主循环异步运行，杜绝阻塞流式事件与控制面命令；
- **YOLO 审批安全红线**：切入全自动（YOLO）模式仅自动放行 `a.harnessApprovalIDs` 及标记 `autoApproveOnYOLO=true` 的常规外部 MCP/插件工具，绝不放行 `request_project_mount`、`request_session_archive` 或子会话越界安全审批；
- **无唤醒轻量持久化**：读写输入舱草稿（`session_draft.go`）、Right Side 面板（`session_right_side.go`）与休眠态 `FILES_ONLY` 回退均不唤醒休眠中的 `SessionActor`；
- **严格零同级实现依赖**：本包不得直接 `import` `internal/storage`、`internal/config`、`internal/harness`、`internal/plugin`、`internal/project`、`internal/skills` 或 `internal/mcpbridge`，一律经 `internal/contracts` 接口由 `internal/app` 装配。

## 反模式

- 在 `SessionActor` 事件循环外直接修改会话状态、分配 `seq` 或在主循环内同步等待慢速外部 I/O / Harness 重启；
- 绕过 `ApprovalBroker` 直接响应 Harness 审批（破坏多端 First-Decision-Wins 语义）；
- 把瞬时高频回调（如长文件编辑进度、单文件 Diff 预览）写入 SQLite `events` 表或 `NoticeBus`（应走纯内存 `CallbackBus`）；
- 在 `internal/daemon` 直接导入同级持久化/引擎/插件实现包。

## 调试路径

1. **订阅端报 `ResourceExhausted` / `StreamGap`** → 检查 `actor_watch.go` 中 `after_seq` 是否早于可用历史或消费过慢触发 256 帧断路；
2. **休眠会话恢复失败、并发唤醒卡顿或误休眠** → 核查 `actor_lifecycle.go` 单飞唤醒、`pool_idle.go` 驱逐策略与 `actor_background.go` 活跃后台任务防休眠计数；
3. **运行中插话或模式/模型切换行为异常** → 核查 `actor_boundary_delivery.go`、`actor_mode_switch.go` 与 `SessionRuntimeState` 字段；
4. **归档或自更新被拒绝** → 检查 `pool_archive*.go` 的结构化 `ErrorInfo` 原因码与 `grpc_node_update.go` 四重守卫；
5. **测试验证** → 运行 `go test ./internal/daemon/...`。
