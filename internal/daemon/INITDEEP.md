<!-- init-deep:synced@eeb7f31 -->

# daemon · 知识索引

## 概述

`VerdorDaemon` 的核心多会话运行时宿主，负责管理活跃 `SessionActor` 池、单会话单协程事件循环、跨端 HITL 工具审批仲裁（`ApprovalBroker`）、全局事件通知总线（`NoticeBus`），以及向 `internal/transport` 暴露全套 `verdor.core.v1` gRPC 服务端点适配器。

## 目录结构

```text
internal/daemon/
├── doc.go                        # 包级契约：Actor、序列号、慢消费者断路与审批仲裁
├── pool.go / pool_sessions.go    # DaemonCorePool：会话注册表、懒加载恢复与级联关闭
├── actor.go / actor_*.go         # SessionActor：单会话单协程命令处理、环形缓冲与扇出
├── approval.go                   # ApprovalBroker：First-Decision-Wins 跨端审批仲裁
├── notice.go                     # NoticeBus：512 条历史重放与 256 帧有界全局通知流
├── grpc_*.go                     # Node/Notice/Session/Workspace/Config/Plugin/Project gRPC 适配
├── mcp_bridge_wiring.go          # 会话级 MCP 网关与内置工具接线
├── project_tool.go / translate.go# 虚拟项目工具及路径转义接线
├── subsession_tools.go           # 子会话派发与生命周期工具
└── *_test.go                     # Actor、Pool、Approval、SubSession 与回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改会话池生命周期或懒加载 | `pool.go` / `pool_sessions.go` | `NewDaemonCorePool`、`CreateSession`、`Close` |
| 调整单会话事件循环或幂等窗口 | `actor.go` / `actor_buffers.go` | 1024 幂等环形表、2048 帧内存环 |
| 排查流式订阅缺口与慢消费者 | `actor_watch.go` / `actor_events.go` | `StreamGapEvent` 与 256 帧订阅者队列 |
| 修改审批并发裁决语义 | `approval.go` | `ApprovalBroker.Resolve`、`ErrAlreadyResolved` |
| 增改斜杠命令或能力降级 | `actor_slash.go` / `actor_commands.go` | `ListSlashCommandsForCapabilities` |
| 增改 gRPC 服务接口映射 | `grpc_*.go` / `metadata.go` | 请求校验与领域错误映射为 gRPC 状态码 |

## 约定

- 每个活跃会话独占一个运行 `SessionActor` 循环的 goroutine，串行分配严格单调递增的 `seq`；
- 幂等窗口维护容量 `IdempotencyTableCapacity`（1024）的 `client_cmd_id` 环形表，重复指令直接返回 `COMMAND_ACK_STATUS_DUPLICATE`；
- 订阅者队列容量 `SessionSubscriberQueueSize`（256）溢出时仅对该慢消费者触发断路并发送 `StreamGapEvent`（`codes.ResourceExhausted`），绝不阻塞 Actor；
- 不支持 `Steer`、`FollowUp`、审批改写或检查点回滚的 Harness 显式返回 `codes.Unimplemented`，禁止静默降级。

## 反模式

- 在 `SessionActor` 事件循环外直接修改会话状态或分配 `seq`；
- 在多个客户端并发响应审批时绕过 `ApprovalBroker` 直接更新 Harness 状态（会破坏 First-Decision-Wins 语义）。

## 调试路径

1. **订阅端报 `ResourceExhausted` / `StreamGap`** → 检查 `actor_watch.go` 中 `after_seq` 是否早于可用历史或消费过慢触发 256 帧断路；
2. **重复命令触发二次执行** → 核对客户端是否稳定传入 `client_cmd_id` 以及 `IdempotencyTableCapacity` 环形表命中情况；
3. **测试验证** → 运行 `go test ./internal/daemon/...`。
