<!-- init-deep:synced@03c201b -->

# daemon · 知识索引

## 概述

`VerdorDaemon` 的核心多会话运行时宿主，负责管理活跃 `SessionActor` 池、懒唤醒与三层闲置休眠驱逐（`pool_idle.go`）、单会话单协程事件循环（含权限模式无缝热切、多形态附件暂存与同轮上下文净变更前置注入）、跨端 HITL 工具审批仲裁（`ApprovalBroker`）、全局事件通知总线（`NoticeBus`）、会话语义标签管理、受控自更新 RPC，以及向 `internal/transport` 暴露 gRPC 服务端点适配器（`ConfigService` 已收口于 `internal/config`）。

## 目录结构

```text
internal/daemon/
├── doc.go                        # 包级契约：Actor、序列号、慢消费者断路与审批仲裁
├── pool.go / pool_sessions.go    # DaemonCorePool：会话注册表、CreateSessionStream、ForkSession 与级联删除
├── pool_idle.go                  # 三层闲置治理（热体休眠、ACP 空桶回收、进程软上限 LRU 与冷 Actor 卸载）
├── pool_tags.go                  # 会话标签定义/绑定及 UpdateSessionMetadata（触发上下文净变更入队）
├── actor.go / actor_commands.go / actor_events.go / actor_buffers.go / actor_watch.go / actor_slash.go / actor_rollback.go
│                                 # SessionActor：单会话单协程循环、1024 幂等环、2048 帧环、慢端断路、对称 /undo · /redo 斜杠命令与双轨三模原位回退（支持休眠态 FILES_ONLY 零唤醒）
├── actor_delivery.go              # 同轮注入的异步回执、整轮结算后的宿主追问队列与持久恢复（design/0054）
├── actor_control_mode.go         # AI_MANAGED ⇄ USER_TAKEN_OVER 控制权互斥门禁、接管增量摘要与跨会话审批决策上下文提取（design/0044）
├── actor_lifecycle.go            # singleflight 懒唤醒 EnsureHarness、休眠与拓扑变更重建屏障
├── actor_mode_switch.go          # 对话途中权限模式（含 YOLO）于安全边界掐断重启与续跑编排
├── actor_attachments.go          # 回合多模态附件校验（16 枚 / 单图 10 MiB / 总 20 MiB）、压缩包拦截与暂存
├── approval.go                   # ApprovalBroker：First-Decision-Wins 跨端审批仲裁
├── notice.go                     # NoticeBus：512 条历史重放与 256 帧有界全局通知流
├── metadata.go                   # 客户端身份提取与跨端元信息辅助
├── grpc_node.go / grpc_node_update.go
│                                 # NodeService（Handshake / ListHarnesses / WarmupHarness / CheckDaemonUpdate / UpdateDaemon）
├── grpc_notice.go / grpc_session.go / grpc_workspace.go / grpc_plugin.go / grpc_project.go
│                                 # Notice / Session / Workspace / Plugin / Project gRPC 适配
├── mcp_bridge_wiring.go          # 会话级 MCP 网关与内置工具接线
├── project_tool.go / project_translate.go # 虚拟项目工具及路径转义接线
├── subsession_tools.go           # 子会话派发与生命周期工具
├── subsession_orchestration_tools.go # 跨 Provider 发现（list_available_providers）、read/wait_subsessions 与 create_new_session（design/0044）
└── *_test.go                     # Actor、懒唤醒、模式切换、控制权互斥、标签净变更、自更新与回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改会话池、流式建会或会话分叉 | `pool.go` / `pool_sessions.go` | `CreateSessionStream`、`ForkSession`、`ListSessionForkPoints`、`GetSessionSnapshot` 窗口化分页 |
| 调整懒唤醒与三层闲置休眠驱逐 | `pool_idle.go` / `actor_lifecycle.go` | `reapIdleOnce`（休眠 TTL、空桶回收、软上限 LRU、冷 Actor 卸载）与 `EnsureHarness` |
| 调整对话途中权限模式或 YOLO 热切 | `actor_mode_switch.go` | 工具安全边界掐断重启与自动续跑，不触碰项目挂载安全审批 |
| 调整附件校验与缩略图落盘限制 | `actor_attachments.go` | 禁压缩包内联，支持图像/文件链接暂存与 256 KiB 缩略图上限 |
| 调整标签管理与元数据批量更新 | `pool_tags.go` | `UpdateSessionMetadata`、标题/置顶不入上下文变更队列 |
| 调整单会话事件循环或幂等窗口 | `actor.go` / `actor_buffers.go` | 1024 幂等环形表、2048 帧内存环 |
| 调整 AI 托管控制权与跨 Provider 编排 | `actor_control_mode.go` / `subsession_orchestration_tools.go` | `TakeoverSession` / `ReleaseSessionControl`、`InternalParentMCP` 门禁、`list_available_providers` / `read_subsession` / `wait_subsessions` / `create_new_session` |
| 排查流式订阅缺口与慢消费者 | `actor_watch.go` / `actor_events.go` | `StreamGapEvent` 与 256 帧订阅者队列 |
| 修改审批并发裁决语义 | `approval.go` | `ApprovalBroker.Resolve`、`ErrAlreadyResolved` |
| 修改受控自更新检查与流式升级 | `grpc_node.go` / `grpc_node_update.go` | `CheckDaemonUpdate` / `UpdateDaemon` 四重安全守卫（互斥、来源、可更新、忙锁） |
| 增改其余 gRPC 服务接口映射 | `grpc_*.go` / `metadata.go` | 请求校验与领域错误映射为 gRPC 状态码（`ConfigService` 在 `internal/config`） |

## 约定

- 每个活跃会话独占一个运行 `SessionActor` 循环的 goroutine，串行分配严格单调递增的 `seq`；
- 幂等窗口维护容量 `IdempotencyTableCapacity`（1024）的 `client_cmd_id` 环形表，重复指令直接返回 `COMMAND_ACK_STATUS_DUPLICATE`；
- 订阅者队列容量 `SessionSubscriberQueueSize`（256）溢出时仅对该慢消费者触发断路并发送 `StreamGapEvent`（`codes.ResourceExhausted`），绝不阻塞 Actor；
- 同轮 `Steer` 必须核验目标轮和驱动能力，不得自动转成中断或追问；`FollowUp` 由具备投递事务的宿主在整轮结算后启动。无对应能力时显式拒绝；
- `UpdateDaemon` 仅接受来自官方基址的签名制品（SHA-256 + Ed25519），远程渠道受 `allow_remote_update` 开关阻断，且在 `activeTurnCount > 0 || runningTaskCount > 0` 且 `force_when_busy == false` 时拒绝原地替换；
- `EnsureHarness` 采用 `singleflight` 合并并发唤醒，且在全部等待方 `ctx` 取消时立即释放多余句柄并按精确令牌吊销 MCP Token。

## 反模式

- 在 `SessionActor` 事件循环外直接修改会话状态或分配 `seq`；
- 在多个客户端并发响应审批时绕过 `ApprovalBroker` 直接更新 Harness 状态（会破坏 First-Decision-Wins 语义）；
- 切入 YOLO 权限模式时顺带自动批准虚拟项目挂载（`request_project_mount`）或子会话越界安全审批（仅允许自动放行 `a.harnessApprovalIDs`）；
- 在 `internal/daemon` 中直接 `import` `internal/storage`、`internal/config`、`internal/harness` 或 `internal/plugin` 等同级实现包（须通过 `internal/contracts` 接口由 `internal/app` 装配）。

## 调试路径

1. **订阅端报 `ResourceExhausted` / `StreamGap`** → 检查 `actor_watch.go` 中 `after_seq` 是否早于可用历史或消费过慢触发 256 帧断路；
2. **休眠会话恢复失败或并发唤醒卡顿** → 核查 `actor_lifecycle.go` 中 `EnsureHarness` 唤醒单飞屏障与 `pool_idle.go` 休眠收尾等待；
3. **UpdateDaemon 报 `REMOTE_UPDATE_DISABLED` / `NOT_UPDATABLE` / `BUSY_ACTIVE_TURNS`** → 检查请求来源（是否远端通道）、`InstallInfo.Updatable` 与当前活跃回合/后台任务计数；
4. **测试验证** → 运行 `go test ./internal/daemon/...`。
