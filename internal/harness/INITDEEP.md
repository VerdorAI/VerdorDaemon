<!-- init-deep:synced@eeb7f31 -->

# harness · 知识索引

## 概述

定义多执行引擎驱动抽象接口 `Driver`、共享依赖注入 `DriverDeps` 与线程安全路由注册表 `Registry`，并纳管 `external/` 下的首期外部驱动（ACP、Antigravity 与 Pi）及虚拟项目沙盒隔离逻辑。

## 目录结构

```text
internal/harness/
├── doc.go                  # 包级契约：动态探测缓存、能力位图、薄封装原语与零静默降级
├── driver.go               # Driver 接口、DriverDeps 与 HarnessKindKey 映射
├── registry.go             # Registry：并发探测缓存、OpenSession 路由与禁用强制覆盖
├── emitter.go              # EventEmitter / ScopedEmitter：双锁无死锁关闭、多作用域文本防重与结算幂等
├── normalizer.go           # OutputNormalizer、UTF-8 跨块流、无 64 KiB 截断 ReadLineFrames 与 ReadSSEFrames
├── input_codec.go          # FormatPromptWithContext：@mention / 文件链接拼装与二进制附件门禁
├── strategy.go             # TransportStrategy 与 StrategyDriver：单引擎内部多协议路由与全策略池广播
├── *_test.go               # 注册表、并发发射器、超长帧/SSE/UTF-8 与多策略路由单元测试
└── external/               # 首期外部执行引擎适配器、策略桥接与沙盒隔离
    ├── doc.go              # 外部驱动契约与环境变量说明
    ├── strategy_adapters.go # DriverAsStrategy：将既有 Driver 无侵入适配为 TransportStrategy
    ├── acp_driver.go       # ACP 外部驱动（acp_launch / acp_client / acp_session）
    ├── antigravity_driver.go # Antigravity 驱动（antigravity_session / antigravity_stream）
    ├── pi_driver.go        # Pi 驱动（pi_transport / pi_protocol / pi_events / pi_tools_approval）
    ├── isolation.go        # 工作区 / 虚拟项目沙盒隔离配置
    └── *_test.go           # Mock CLI/ACP/Pi 与虚拟项目沙盒测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 注册新引擎或调整 `Registry` 缓存 | `driver.go` / `registry.go` | 配置指纹变更或 `forceProbe=true` 时重探 |
| 新增协议策略或 I/O 归一化封装 | `emitter.go` / `normalizer.go` / `input_codec.go` / `strategy.go` | 统一事件发射、无 64 KiB 截断切帧与 `StrategyDriver` 多协议路由 |
| 复用既有外部驱动作为策略 | `external/strategy_adapters.go` | `DriverAsStrategy` 原样透传 `HarnessSession` 全部可选能力与连接池 |
| 修改 ACP 启动与 FS/工具桥接 | `external/acp_*.go` | 关注 `VERDOR_ACP_COMMAND` 回退 |
| 修改 Antigravity 接入与流解析 | `external/antigravity_*.go` | 规范事件映射为 `contracts.CanonicalEvent` |
| 修改 Pi 传输、协议与审批适配 | `external/pi_*.go` | 协议编码、事件流与 HITL 审批转换 |
| 调整外部子进程沙盒隔离 | `external/isolation.go` | 核对虚拟项目只读/挂载路径边界 |

## 约定

- `Registry.OpenSession` 严格按调用方指定的 `HarnessKind` 路由，**绝不静默降级或自动切换**至其他引擎；
- 当 `settings.json` 将某引擎设为 `Enabled: false` 时，`Registry` 强制覆盖 `Available = false`；
- `OpenSession` 命中缓存且结果为不可用时，会自动以 `forceProbe = true` 触发一次重探，确保新安装的 CLI 立即生效；
- 驱动必须如实声明 `HarnessCapabilities`（流式、审批、参数改写、Steer、FollowUp、会话恢复），注册表自动补全非 nil 零值位图。

## 反模式

- 在某一驱动不可用时擅自回退到另一个可用引擎（违反无静默降级契约）；
- 未将外部子进程接入 `supervisor.ProcessSupervisor` 导致会话终止后遗留孤儿进程。

## 调试路径

1. **引擎探测不到但本地已安装** → 用 `verdor ctl harnesses --force`（或传 `forceProbe=true`）检查 `settings.json` 覆盖路径与 `PATH`；
2. **Steer / FollowUp 报 `Unimplemented`** → 核查对应外部驱动在 `Probe` / 会话创建时上报的 `HarnessCapabilities`；
3. **测试验证** → 运行 `go test ./internal/harness/...`。
