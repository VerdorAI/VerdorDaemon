<!-- init-deep:synced@34d452a -->

# computer · 知识索引

## 概述

实现幽篁本机单窗口 Computer Use 仲裁中枢（`BridgeHub`，`design/0062`）、确定性提交载荷摘要与可注入虚拟时钟，严格落实 C1/C2/C3/C5 安全不变量：仅允许通过本机 UDS/Named Pipe 内核级可信图形会话的唯一桌面端接入，强制单窗口单占用与不可延期租约（120s 闲置 / 10m 硬上限 / 6s 心跳），为顶层受控回合签发独立限域执行凭据，并管理软件首次授权白名单。

## 目录结构

```text
internal/computer/
├── doc.go                  # 包级契约：C1/C2/C3/C5 安全不变量与单窗口租约边界
├── hub.go                  # BridgeHub：UDS 唯一桌面流、30s 预检票据、单窗口租约状态机、白名单与逐轮仲裁
├── digest.go               # ComputeSubmitTurnDigest：SubmitTurnCommand 确定性 SHA-256 摘要（防票据篡改）
├── clock.go                # Clock / Timer / RealClock / FakeClock：可注入确定性虚拟时钟（支撑超时单测）
├── fake_executor.go        # FakeAttachStream 等隔离测试辅助双向流替身
└── *_test.go               # 租约生命周期、提权与窗口会话异常回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改桌面端 UDS 接入、心跳或急停通道 | `hub.go` | `BridgeHub`（独立 `sendCh`/`cancelCh`/`revokeCh` 优先级队列，6s 心跳超时） |
| 调整受控回合预检票据与摘要校验 | `hub.go` / `digest.go` | `defaultTicketTTL = 30s`、`ComputeSubmitTurnDigest` 防止票据绑定后改写提示词 |
| 调整单窗口租约超时、首次观察强制或暂停归因 | `hub.go` | `defaultLeaseIdleTimeout = 120s`、`defaultLeaseHardTimeout = 10m`、`firstObserveRequired` |
| 调整软件自主选窗与首次授权白名单联动 | `hub.go` | `OnAllowedAppsChanged` 与 `config.ComputerSettingsHook` 同步 |
| 编写确定性超时与锁屏撤权测试 | `clock.go` / `fake_executor.go` | 注入 `FakeClock` 零等待推进计时器 |

## 约定

- **仅限本机可信桌面端（C3）**：`ComputerService` 严禁注册进 `transport.Services`（仅经 `UDSPluginConfig.LocalComputer` 挂载于本机端点），须通过内核对端凭据与图形会话校验，锁屏或远端通道一律拒绝；
- **单窗口不可延期租约（C1/C2）**：同一宿主机仅允许单一活跃受控窗口租约，受 120 秒空闲超时、10 分钟硬截止线与 6 秒心跳丢失（2s 周期连续 3 次）约束；急停撤权（`revokeCh`）与取消指令（`cancelCh`）优先级高于普通命令队列；
- **先观察后操作与凭据绑定**：新租约默认要求 `firstObserveRequired`，凭据强绑定 `(sessionID, turnID, controlEpoch)`，回合结算或租约吊销后立即失效；
- **零反向依赖 `internal/daemon`**：通过窄接口 `ComputerTurnStarter` 与 `contracts.MCPTurnTokenIssuer` 由 `internal/app` 装配协作；
- **C5 敏感脱敏**：窗口观察与响应数据在入会话前经 `internal/daemon/computer_redact.go` 脱敏。

## 反模式

- 将 `ComputerService` 加入 `transport.RegisterAllServices` 暴露到 Direct TLS 或 VerdorHub 中继；
- 跳过 `ComputeSubmitTurnDigest` 核验复用预检票据提交被修改过的回合指令；
- 在单测中用真实 `time.Sleep` 等待 6s/30s/120s 租约超时（应注入 `FakeClock` 确定性推进）。

## 调试路径

1. **客户端连不上 `ComputerService` 或报权限拒绝** → 确认经本机 UDS/Named Pipe 连接、未锁屏且通过 `transport.LocalPeerSessionVerifier`；
2. **受控动作报租约已撤销或超时** → 核查 6s 桌面心跳、120s 闲置计时、10m 硬超时及目标窗口是否切换/提权；
3. **测试验证** → 运行 `go test ./internal/computer/...`。
