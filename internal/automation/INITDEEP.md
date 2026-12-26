<!-- init-deep:synced@34d452a -->

# automation · 知识索引

## 概述

`VerdorDaemon` 的纯 Go 持久化自动化计划管理与调度引擎（`design/0065`），实现 `at` / `every` / 严格五段式 `cron`（含 IANA 时区与夏令时语义）规则引擎、非阻塞合并唤醒器 `Wakeup`、公平认领源 `DurableSource`、非阻塞回合执行器 `Executor`、零 `.git/hooks` 本地 Git 分支监听 `GitTriggerWatcher`、与 `verdor.core.v1` 隔离的通用 HMAC-SHA256 `WebhookHandler`、`0600` 独立密钥存储 `SecretStore`、会话三路只读任务投影器 `SessionProjector` 及 `bamboo-base` 周期调度适配器。

## 目录结构

```text
internal/automation/
├── doc.go                  # 包级契约：纯 Go 规则引擎、DST 处理与公平认领边界
├── service.go              # Service（实现 contracts.AutomationService 与 AutomationSessionTurnObserver）
├── rule.go                 # ValidateTimeRule / NextAfter / PreviewSchedule（at / every / 5 段 cron + IANA 时区）
├── wakeup.go               # Wakeup：非阻塞、自动合并的异步调度唤醒通道
├── source.go               # DurableSource：SQLite 公平认领源、节点动态配置与启动崩溃对账
├── executor.go             # Executor：会话预检/创建、最后可撤销点、退避重试（30s→30m）与回合结算落定
├── projector.go            # SessionProjector：三路会话关联只读投影为 BackgroundTaskSummary 与 TaskTimelineEvent
├── git_trigger.go          # ResolveGitBranchOID 与 GitTriggerWatcher（纯 Go 只读解析松散/packed-refs + fsnotify 防抖）
├── webhook_trigger.go      # WebhookHandler：POST /webhooks/v1/automations/{schedule_id}（64 KiB、±300s、令牌桶、HMAC-SHA256）
├── secrets.go              # SecretStore：<DaemonDir>/automation-secrets.json（0600 原子落盘，绝不入 SQLite）
├── bamboo_adapter.go       # RegisterWithApp 与 BambooSourceAdapter（对接 bamboo-base-go/plugins/scheduler/v2）
└── *_test.go               # 执行器、规则/源、Git 触发、Webhook 验签与会话投影单元测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改自动化计划 CRUD、预览或手动触发 | `service.go` | `Service` 统筹 gRPC 管理面与 `verdor-mcp-bridge` 工具 |
| 调整时间规则校验、游标推进或夏令时处理 | `rule.go` | `ValidateTimeRule`、`NextAfter`、`PreviewSchedule` |
| 调整任务认领公平性、并发上限或崩溃对账 | `source.go` / `bamboo_adapter.go` | `DurableSource`、`RegisterWithApp`（`OverlapAllow` / `MaxConcurrency: 4`） |
| 调整会话投递预检、退避重试或结算回调 | `executor.go` | `ExecuteFire` 非阻塞受理，`OnSessionTurnSettled` 落定真实终态 |
| 调整会话关联后台只读任务投影 | `projector.go` | `SessionProjector`、`AutomationTaskID`（恒定 `auto_<scheduleID>` 编码） |
| 调整本地 Git 分支推进检测或 Worktree 解析 | `git_trigger.go` | `ResolveGitBranchOID`（最大 5 层符号引用解引用，256 目录监听上限） |
| 调整独立 Webhook 验签、限流或积压上限 | `webhook_trigger.go` / `secrets.go` | 签名明文 `<timestamp>.<rawBody>`，明文密钥 `vwh_*` 仅创建/轮换时返回一次 |

## 约定

- **非阻塞回合执行**：`Executor.ExecuteFire` 仅完成预检、建会与命令受理并推进至 `running` 即返回，绝不在调度协程中阻塞等待 LLM 回合完成，终态由 `OnSessionTurnSettled` 异步收敛；
- **Webhook 安全与控制面隔离**：`WebhookHandler` 严格只服务 `POST /webhooks/v1/automations/{schedule_id}`，实行 Fail-Closed 总控开关、64 KiB 请求体硬限、±300s 防重放窗口、单计划令牌桶（30/min, burst 10）、常量时间 HMAC-SHA256 验签与「先落库再 202 ACK」；
- **密钥零入库与零回显**：Webhook 明文密钥（`vwh_<64hex>`）仅存于 `0600` 的 `automation-secrets.json`（拒符号链接），SQLite 仅保存 SHA-256 哈希与末 4 位提示；
- **零仓库侵入 Git 触发**：`GitTriggerWatcher` 纯 Go 只读解析 `.git` / `commondir` / `refs/heads/` / `packed-refs`，绝不派生 `git` 子进程，绝不向用户仓库写入 `.git/hooks`；
- **前置拒绝零副作用**：若目标既有会话已归档、为 SubSession、只读或项目作用域已失效，在前置校验阶段即终结运行，不触发外发。

## 反模式

- 把通用 Webhook 路由挂到 `verdor.core.v1` gRPC/Connect 控制面端口上（必须由独立 `transport.WebhookServerController` 承载）；
- 将 Webhook 明文密钥写入 SQLite、日志或普通 `GetAutomation` RPC 响应；
- 在 `Executor.ExecuteFire` 中同步轮询或等待整个 AI 回合结束（会占满调度组件并发槽位）。

## 调试路径

1. **定时计划未按预期触发** → 检查 `settings.json` 自动化总开关、计划 `enabled` 状态及 `rule.go` 的 IANA 时区/DST 预览结果；
2. **Webhook 报 401/403/429/400** → 检查 `webhook_enabled` 开关、`X-Verdor-Timestamp`（±300s）、`X-Verdor-Delivery-Id`、`X-Verdor-Signature-256`（`sha256=` + HMAC `<ts>.<body>`）及单计划 64 条未消费积压上限；
3. **Git 触发未感知分支推进** → 核查目标仓库是否已登记且路径可达、`git_trigger.go` 5s 兜底重扫与基线 OID 记录；
4. **测试验证** → 运行 `go test ./internal/automation/...`。
