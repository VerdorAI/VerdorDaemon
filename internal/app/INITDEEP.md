<!-- init-deep:synced@34d452a -->

# app · 知识索引

## 概述

`VerdorDaemon` 的运行时装配层与单二进制 CLI 分发入口，基于 `bamboo-base-go/application/v2` 编排全套子系统生命周期（存储、配置、工作区、虚拟项目、多引擎 Harness、MCP 网关、多运行时插件、产物、自动化、Browser/Computer Use、Direct TLS 与多 VerdorHub 中继），并承载宿主机排他锁 `HostLock`、原子 `endpoint.json` 发布、安装自省、跨平台锁接力重启及 `--ephemeral` 边车隔离模式。

## 目录结构

```text
internal/app/
├── doc.go                  # 包级契约：常驻/边车模式边界、CLI 子命令与生命周期超时
├── app.go                  # RuntimeDeps / Runtime / NewRuntime / NewDefaultHarnessProvider 与全子系统装配
├── cli.go / cli_commands.go # DependencyFactory、RunCLI 与 daemon/once/identity/ctl/mcp-bridge/update/version 实现
├── lock.go / lock_unix.go / lock_windows.go
│                           # HostLock、AcquireHostLock（Unix flock / Windows LockFileEx）与 endpoint.json 原子读写
├── direct_tls_ctrl.go      # DirectTLSController：按需热启停 Direct TLS 1.3、15s 网卡巡检、ECDSA P-256 签名与配对槽位
├── hub_relay_ctrl.go       # hubRelayController：多 VerdorHub 增量热重载与 endpoints_updated 扇出
├── automation_wiring.go    # appAutomationSessionHost、ProjectAuthorizer 与 Webhook 监听器配置联动
├── plugin_adapters.go / plugin_git_adapters.go
│                           # 插件宿主与 Daemon/Workspace/Git/Artifact 之间的窄适配器接线
├── lifecycle_tools.go      # 核心停机钩子（按序收敛 pluginBroker、corePool、background 与 supervisor）
├── install_probe.go        # ProbeInstallInfo：安装形态识别与原地自更新可写性探测
├── restart.go / restart_unix.go / restart_windows.go
│                           # 锁接力重启（独立会话派生新守护进程并透传 --wait-lock-ms / --home / --verdor-home）
└── *_test.go               # 运行时装配、锁接力重启、Direct TLS / Hub 热重载、MCP 桥接与子会话 E2E 测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改子系统装配顺序或运行时依赖注入 | `app.go` | `RuntimeDeps`、`NewRuntime`、`Runtime.Run` 与 `NewDefaultHarnessProvider` |
| 增改 CLI 子命令或离线回退逻辑 | `cli.go` / `cli_commands.go` | `daemon` / `once` / `identity` / `ctl` / `mcp-bridge` / `update` / `version` |
| 调整主机排他锁或 `endpoint.json` 原子发布 | `lock.go` / `lock_unix.go` / `lock_windows.go` | `AcquireHostLock`、`WriteEndpointAtomic`、`RemoveEndpointIfEpoch` |
| 调整按需 Direct TLS 热启停、配对槽或网卡巡检 | `direct_tls_ctrl.go` | `DirectTLSController`（15s 轮询、自动高位端口 49152–65535、`vpair_`/`vdir_` 校验） |
| 调整多 VerdorHub 增量热重载或端点广播 | `hub_relay_ctrl.go` | `hubRelayController` 实现 `config.HubRelayMultiRuntimeHook` |
| 调整自动化宿主适配与 Webhook 监听启停 | `automation_wiring.go` | `appAutomationSessionHost`、`reconcileWebhookServer` |
| 调整插件与宿主域服务的接线适配 | `plugin_adapters.go` / `plugin_git_adapters.go` | 隔离 `internal/plugin` 与 `internal/daemon`/`internal/workspace` 循环依赖 |
| 排查安装自省或升级后锁接力重启 | `install_probe.go` / `restart*.go` | `ProbeInstallInfo` 与跨平台分离派生新进程逻辑 |

## 约定

- **单向装配枢纽**：只有 `internal/app` 允许同时导入各业务实现包完成接口接线；业务包之间严禁直接互引，必须经 `internal/contracts` 契约解耦；
- **常驻与 `--ephemeral` 严格分流**：`--ephemeral` 强制指定 `--socket`，跳过 `daemon.lock`、`endpoint.json`、持久化 Hub 中继、Direct TLS、常驻 Git 触发器与 Webhook 监听，并在 stdin EOF 或父进程 PID 变化时自动停机；
- **锁接力与代际安全**：常驻停机经 `RemoveEndpointIfEpoch` 仅清理属于自身 `daemon_epoch` 的 `endpoint.json`；重启通过 `--wait-lock-ms`（上限 60s）等待旧实例释放排他锁；
- **非阻塞直连与中继**：`DirectTLSController` 与 `hubRelayController` 均脱离 `publisherRequires`，任一远端链路异常只记录结构化告警并降级，绝不阻塞本机 UDS 启动与端点发布；
- **持锁后重启收敛**：后台任务陈旧状态收敛（`ReconcileStaleTasksOnStartup`）仅在常驻模式成功获取 `HostLock` 后由本包显式触发。

## 反模式

- 把 `DirectTLSController` 或 `hubRelayController` 加入本地 UDS / `endpoint.json` 发布的前置依赖（会导致离线或端口冲突阻断本机启动）；
- 在 `internal/app` 之外直接调用 `os.Exit` 或绕过 `DependencyFactory` 硬编码基础设施构造（破坏 `once`/`ctl` 隔离测试能力）；
- 在 `--ephemeral` 模式下打开持久化主机锁、写入 `endpoint.json` 或拉起外部网络监听端口；
- 将 `Claude Code`、`Codex` 或 `Pi` 塞入通用 ACP 进程池（`NewDefaultHarnessProvider` 明确独立装配原生策略驱动）。

## 调试路径

1. **守护进程启动报锁冲突或端点异常** → 检查 `~/.verdor/daemon/hosts/<hosthash>/daemon.lock` 与 `endpoint.json`，并用 `verdor ctl status --json`、`verdor ctl doctor --json` 核查；
2. **Direct TLS 或 Hub 热重载未生效** → 排查 `direct_tls_ctrl.go` / `hub_relay_ctrl.go` 中 `Reload` 判定条件（是否 `--ephemeral`、是否仍有活跃 Hub 或配对窗口）；
3. **测试验证** → 运行 `go test ./internal/app/...`。
