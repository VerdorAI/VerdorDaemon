<!-- init-deep:synced@34d452a -->

# background · 知识索引

## 概述

统一托管 `VerdorDaemon` 的五类后台任务与终端：工作区级用户交互 PTY（`TASK_SCOPE_WORKSPACE`）、会话级 Agent 后台 PTY（`TASK_SCOPE_SESSION`）、ACP 强只读受管终端（`ManagedTerminalRunner`）、隔离认证 PTY（`AuthTerminalRunner`）以及外部引擎观测异步任务与只读日志库（`SessionBackgroundSink` + `TaskLogStore`），并实现 `BackgroundService` gRPC 端点、视口仲裁与三层只读硬门禁。

## 目录结构

```text
internal/background/
├── doc.go                  # 包级契约：作用域隔离、视口仲裁、有界滚存日志与零反向依赖红线
├── manager.go              # BackgroundManager：RuntimeDeps 注入、用户/会话 PTY 生命周期与 gRPC 服务实现
├── managed_runner.go       # StartManagedCommand：ACP 强只读非交互管道代管、10s 短命令晋升门禁与独立 1 MiB UTF-8 输出缓冲
├── task.go                 # managedTask 状态结构、订阅扇出与外部观测任务入库/日志接线
├── capabilities.go         # ComputeTaskCapabilities：五类任务形态的服务端权威能力位计算与只读硬门禁
├── stream_control.go       # WatchBackground、ControlBackground（WritePtyInput/ClaimViewport/ResizePty/KillTask）与直停路由
├── log_store.go            # TaskLogStore 与 StreamSanitizer：0700/0600 os.OpenRoot 滚存日志库（4 MiB/3 MiB、24 MiB/256 MiB LRU）
├── ring.go                 # ByteRingBuffer：基于累计字节偏移量的有界环形缓冲（默认 2 MiB，钳位 1–4 MiB）
├── signal_unix.go / signal_other.go # 平台信号辅助
└── *_test.go               # 管理器、滚存日志库、认证 PTY、只读硬门禁与流取消回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改用户交互终端或会话后台 PTY 派生逻辑 | `manager.go` / `task.go` | 默认尺寸 120×36，心跳 25s，单帧重放 32 KiB |
| 调整 ACP 受管非交互命令或 10 秒晋升延迟 | `managed_runner.go` | `os.Pipe` 合并 stdout/stderr（不分配可写 PTY），`defaultPromoteDelay = 10s` |
| 修改五类任务的操作权限矩阵 | `capabilities.go` | `ComputeTaskCapabilities` 服务端权威控制写输入/调尺/直停/请助手停止 |
| 调整 `ControlBackground` 或 `WatchBackground` 流控 | `stream_control.go` | 显式 `ClaimViewport` 视口仲裁、256 帧慢端非阻塞丢弃与外部直停路由 |
| 调整持久化滚存日志配额、脱敏或 LRU 淘汰 | `log_store.go` | 单任务 4 MiB（截留 3 MiB）、单会话 24 MiB、全节点 256 MiB、`StreamSanitizer` |
| 调整内存环形缓冲容量钳位 | `ring.go` | `DefaultRingBufferBytes`（2 MiB）、1–4 MiB 闭区间 |

## 约定

- **严禁反向依赖上层业务包**：本包仅允许依赖 `internal/contracts`、`internal/supervisor`、`internal/rpcerr`、`internal/redact` 与 `gen/verdor/core/v1`，严禁导入 `internal/daemon`、`internal/storage` 或 `internal/automation`；持久化与投影依赖由 `internal/app` 经 `SetRuntimeDeps` 注入；
- **作用域级联隔离**：`KillBySession` 仅按进程组级联查杀 `TASK_SCOPE_SESSION` 任务，绝不误伤工作区级用户交互终端（`TASK_SCOPE_WORKSPACE`）；
- **三层只读与最小权限硬门禁**：ACP 受管终端与外部观测任务一律拒绝 `WritePtyInput`、`ClaimViewport` 与 `ResizePty` 并返回结构化 `CodedError`；非可直停任务拒绝 `KillTask`；
- **日志脱敏与偏移 1:1 对齐**：`StreamSanitizer` 在跨块边界安全脱敏敏感凭据与 PEM 块，保证内存 `ByteRingBuffer` 与磁盘 `TaskLogStore` 字节偏移严格一致；目录强制 `0700`、文件 `0600` 并经 `os.OpenRoot` 拒符号链接；
- **重启陈旧任务收敛时机**：严禁在构造函数或本包内部自动调用 `ReconcileStaleTasksOnStartup`，必须由 `internal/app` 在持有常驻 `HostLock` 后显式调用。

## 反模式

- 为 ACP 受管命令分配可写 PTY 或绕过 `ComputeTaskCapabilities` 直接转发输入字节；
- 在未持有视口所有权时直接响应客户端 `ResizePty` 造成多端终端尺寸抖动；
- 阻塞广播协程等待某个慢速 `WatchBackground` 订阅者（队列满 256 时必须非阻塞丢弃）。

## 调试路径

1. **历史日志不可见或报 `log_evicted`** → 检查 `TaskLogStore` 单会话 24 MiB / 全节点 256 MiB LRU 配额与目录权限；
2. **多端连接终端无法调整尺寸** → 核对请求 `x-verdor-client-id` 与当前视口所有者，需先发 `ClaimViewport`；
3. **短耗时 ACP 命令未出现在后台面板** → 属 10 秒晋升防刷屏预期行为，见 `managed_runner.go` 的 `defaultPromoteDelay`；
4. **测试验证** → 运行 `go test ./internal/background/...`。
