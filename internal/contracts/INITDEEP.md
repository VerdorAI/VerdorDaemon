<!-- init-deep:synced@34d452a -->

# contracts · 知识索引

## 概述

`VerdorDaemon` 的纯契约层，位于所有内部实现包之下，集中定义跨模块共享的领域值对象、哨兵错误、`CodedError` 与 121 项标准 `ErrorReason` 原因码、gRPC 元数据键、`RequestOrigin` 来源追踪以及各子系统抽象接口（存储、配置、引擎、工作区、虚拟项目、插件、MCP、产物、自动化、后台任务、用量、浏览器与 Computer Use），从根源避免包循环依赖。

## 目录结构

```text
internal/contracts/
├── doc.go                  # 包级契约：零实现依赖红线、nil 防御投影与错误语义
├── errors.go / error_reasons.go
│                           # 域哨兵错误（ErrNotFound/ErrConfigInvalid 等）、CodedError 与 121 项 ErrorReason 常量
├── origin.go / host.go     # RequestOrigin（local_uds/direct_tls/hub_relay）、LocalPeerInfo、Paths、HostIdentity、DirectEndpoint
├── config.go               # SettingsConfig、ModelsConfig、AuthConfig、ConfigManager、DirectClientTokenStore 等配置契约
├── session.go / session_recap.go / composer_draft.go / right_side.go / tags.go
│                           # 会话、消息、审批、Recap、输入舱草稿、Right Side 状态、统一标签与上下文净变更契约与 Store 接口
├── harness.go / harness_accounts.go / effort.go / model_option.go / permission_mode.go
│                           # HarnessProvider、HarnessSession、多账号、思考深度、模型选项与权限模式归一化契约
├── delivery.go / continuation.go / rollback.go
│                           # 运行中投递（Steer/FollowUp）、跨渠道对话接续与双轨三模回退契约
├── project.go / scope_arbiter.go / workspace.go / workspace_add.go / workspace_presets.go
│                           # 虚拟项目、ScopeArbiter、WorkspaceManager、WorkspaceCheckpointer 与工作区预设契约
├── artifact.go / automation.go / background.go / browser.go / computer.go / usage.go
│                           # 产物 CAS/评论、自动化计划/运行、后台任务日志/终端、Browser/Computer Use 与用量配额契约
├── plugin.go / skills.go / mcpbridge.go
│                           # 插件工具运行时、Skill 注册表与聚合 MCP 网关契约
└── *_test.go               # 错误编码、权限模式、投影与 Skill/MCP 契约单测
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 新增跨模块哨兵错误或结构化 `ErrorReason` | `errors.go` / `error_reasons.go` | 配合 `internal/rpcerr` 与 `internal/i18n` 映射为 `google.rpc.ErrorInfo` |
| 修改配置结构或 `ConfigManager` 接口 | `config.go` | 同步更新 `internal/config` 读写与 `snake_case` 校验 |
| 修改会话/存储契约接口 | `session.go` / `tags.go` / `right_side.go` / `composer_draft.go` | 由 `internal/storage` 实现，由 `internal/daemon` 消费 |
| 扩展执行引擎会话可选能力接口 | `harness.go` / `harness_accounts.go` / `delivery.go` / `rollback.go` | 如 `ForkableSession`、`CompactableSession`、`SubagentControllableSession` |
| 调整产物、自动化、后台或 Browser/Computer 接口 | `artifact.go` / `automation.go` / `background.go` / `browser.go` / `computer.go` | 保持纯接口与值对象定义，零业务逻辑 |
| 调整传输来源与本机内核对端身份类型 | `origin.go` / `host.go` | `OriginLocalUDS` / `OriginDirectTLS` / `OriginHubRelay` 与 `LocalPeerInfo` |

## 约定

- **绝对零内部实现依赖**：`internal/contracts` 仅允许依赖 Go 标准库与 `gen/verdor/core/v1`（及 `google.golang.org/protobuf`），严禁 `import` 任何其他 `internal/*` 包；
- **脱敏投影**：`InstructionSnapshot.Meta` 与 `SessionRecord.ToSummary` 必须剥离全局指令正文 `Content`，仅暴露元信息与哈希；
- **nil 防御语义**：`ToSummary`、`ToProto`、`ToPendingProto`、`PluginsConfig.IsEnabled` 等投影辅助方法对 nil 接收器安全无 panic；
- **错误匹配规范**：跨层错误判定一律使用 `errors.Is` / `errors.As` 匹配哨兵错误或 `*CodedError`，禁止字符串匹配错误文案。

## 反模式

- 在 `internal/contracts` 中引入 `internal/storage`、`internal/config`、`internal/daemon` 或任何网络/文件/SQLite 实现逻辑；
- 在纯值对象结构体中持有互斥锁、通道或后台 goroutine；
- 新增结构化错误原因码却未在 `internal/i18n/locales/*.json` 补齐对应中英文本地化条目。

## 调试路径

1. **检查是否出现非法内部依赖** → 执行 `go list -f '{{.Imports}}' ./internal/contracts`，确认输出中不含任何 `internal/*` 路径；
2. **排查错误码未正确映射** → 核对 `errors.go`、`error_reasons.go` 与 `internal/rpcerr/rpcerr.go`；
3. **测试验证** → 运行 `go test ./internal/contracts/...`。
