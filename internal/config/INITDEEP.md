<!-- init-deep:synced@34d452a -->

# config · 知识索引

## 概述

管理 `~/.verdor/daemon/` 与宿主机隔离目录的本地布局、排他主机锁、静态身份、端点原子发布、自签名 Direct TLS 证书与客户端令牌哈希（`direct.client_tokens[]` / `direct_state.json`）、严格 `snake_case` 配置文件、多 VerdorHub 中继配置、外部智能体原生多账号隔离目录与第三方模型配置解析（Claude Code / Codex / Pi）、全源未识别模型观察环与原生上下文查询、预置服务商模板与连通性探测、脱敏诊断日志导出、全局指令解析及 `ConfigService` gRPC 处理器。

## 目录结构

```text
internal/config/
├── doc.go                                # 包级契约：权限红线、snake_case 校验、凭据边界与全局指令优先级
├── paths.go / host.go                    # ResolvePaths、ComputeHostHash、HostLock、endpoint.json 与 direct_state.json 原子读写
├── platform_unix.go / platform_windows.go # 跨平台文件属主/权限检查、NTFS DACL 加固与非阻塞 flock/LockFileEx 封装
├── sddl.go                               # Windows SDDL 公开访问项与 NULL DACL 跨平台解析辅助
├── tls.go                                # EnsureDirectTLS、ReadDirectCertSHA256 与 P-256 证书指纹
├── instruction.go                        # ResolveGlobalInstruction（三层全局指令优先级）
├── store.go                              # Manager（configMu + .config.lock 跨进程互斥与摘要/诊断）
├── store_settings.go                     # settings.json 读写与补丁合并（harness_pool / update / hubs / direct / browser / computer / archive / locale / automation / bamboo_capabilities）
├── store_models.go                       # models.json 读取、UpsertModelProvider 与 Extra 未知字段保留
├── store_auth.go                         # auth.json 分区读写、${ENV_VAR} 展开与 direct.client_tokens[] SHA-256 哈希管理
├── store_hub.go                          # ResolveConfiguredHubRelays、NormalizeHubEndpoint 与多 Hub 写入
├── store_harness_accounts.go             # 外部智能体原生隔离多账号（antigravity / codex / claude-code，0700 harness-accounts/）
├── store_harness_third_party_models.go   # 外部引擎第三方自定义模型聚合与回写编排
├── claude_native_settings.go / codex_toml.go / pi_models.go
│                                         # Claude settings.json 白名单净化、Codex config.toml 与 Pi models.json 解析/双向同步
├── model_registry.go                     # 未识别模型 128 槽有界环形观察集（RecordUnmatchedModel）与原生上下文窗口查询
├── store_validation.go                   # 严格 snake_case 键名校验与透传白名单边界
├── provider_presets.go / provider_probe.go # NormalizeProviderAPI、DefaultProviderPresets 与上游真实鉴权连通性探测
├── log_export.go                         # ExportDiagnosticLogs：白名单尾读、强脱敏、目录掩码与 4 MiB/8 MiB 预算封顶
├── grpc_handler.go / grpc_handler_accounts.go
│                                         # ConfigServiceHandler（含多账号管理、模型目录补全、Hub/Browser/Computer/Automation 热重载钩子）
└── *_test.go                             # 路径、TLS、直连、多账号、第三方模型、归档/浏览器/电脑/语种配置、日志导出与 gRPC 测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改宿主目录布局、`<hosthash>` 或 `direct_state.json` | `paths.go` / `host.go` / `platform_*.go` | 修改布局后须同步对齐 `VerdorCLI/src/host.rs` 与 `VerdorDesktop` |
| 调整 UDS / Windows Named Pipe 路径长度与合法性检查 | `paths.go` | `ValidateSocketPath` 严格限制 UDS `< 100` UTF-8 字节 |
| 修改配置键名校验或透传白名单 | `store_validation.go` | 拒绝 `camelCase`（`headers`/`options`/`env`/`auth extra`/`relay.nodes`/`model_overrides` 透传） |
| 调整模型凭据优先级或 `vdir_` 直连客户端令牌哈希 | `store_auth.go` | `auth.json models_provider` > `models.json providers[].api_key`；`direct.client_tokens[]` 仅存 SHA-256 哈希 |
| 调整多 VerdorHub 中继配置读写 | `store_hub.go` | `settings.json`（`hubs`/`hub.endpoint`）为端点真源，`auth.relay.nodes` 存节点凭据 |
| 管理外部引擎隔离多账号（`acct_*`） | `store_harness_accounts.go` / `grpc_handler_accounts.go` | `harness-accounts/<provider>/<account>` 0700 独立目录，支持 `antigravity`/`codex`/`claude-code` |
| 解析或同步 Claude / Codex / Pi 原生模型配置 | `claude_native_settings.go` / `codex_toml.go` / `pi_models.go` | 1 MiB 文件大小护栏，Claude 严格白名单净化剥离 `hooks`/`mcpServers`/`permissions` |
| 查询未识别模型观察环或原生上下文上限 | `model_registry.go` | `RecordUnmatchedModel`（容量 128）与 `LookupNativeModelContext` |
| 调整诊断日志安全打包与脱敏预算 | `log_export.go` | `ExportDiagnosticLogs`（默认 4 MiB / 硬限 8 MiB、200 条插件日志、集成 `internal/redact`） |
| 修改全局指令查找顺序 | `instruction.go` | `~/.verdor/daemon/AGENTS.md` → `~/.claude/CLAUDE.md` → `~/.agents/AGENTS.md` |

## 约定

- **权限与符号链接红线**：Unix 私有目录强制 `0700`、敏感文件（`identity.json`、`auth.json`、`direct-key.pem`、`direct_state.json`）强制 `0600`；Windows 经 `golang.org/x/sys/windows` 施加当前用户 + `SYSTEM` + `Administrators` 受保护 NTFS DACL，拦截 `Everyone`/`Anonymous`/NULL DACL 与 Reparse Point；越权一律返回 `contracts.ErrConfigInvalid` 绝不静默掩盖；
- **严格 `snake_case` 与透传边界**：`settings.json`、`models.json`、`auth.json` 拒绝 `camelCase` 键名（透传白名单除外）；
- **凭据隔离与零明文落盘**：凭据仅允许 `${ENV_VAR}` 展开，禁用 `!command` 外壳凭据；`auth.json` 中 `direct.client_tokens[]` 严禁落盘明文 `vdir_` 令牌，仅保存 SHA-256 哈希与脱敏前缀；
- **远端更新本地开关**：`update.allow_remote_update` 默认 `false` 且仅能宿主机本地编辑开启，远程通道无权经 RPC 打开或修改；
- **原子落盘与跨进程锁**：所有写盘先取 `configMu` + `.config.lock` 排他锁，再经 `WriteFileAtomically` 同目录临时文件 + `fsync` + `rename` 完成。

## 反模式

- 把 `<socket>` 路径硬回退到 `/tmp` 绕过 `MaxSocketPathBytes`（100 字节）限制；
- 在错误消息、诊断导出或公开 RPC 摘要中回显全局指令正文、API 密钥、`vhub_`/`vdir_` 明文或 Codex `ExperimentalBearerToken`；
- 在 `internal/daemon` 另建 `ConfigService` 适配器（已统一收口到 `config.ConfigServiceHandler`）；
- 独立改写 `ComputeHostHash` 或 `hosts/<hosthash>/` 结构却不同步 `VerdorCLI` 与 `VerdorDesktop`。

## 调试路径

1. **报 `ErrConfigInvalid` 启动失败** → 检查 `~/.verdor/daemon/` 文件权限是否为 `0700`/`0600`、是否存在符号链接或 `camelCase` 键；
2. **外部智能体多账号或第三方模型未出现** → 检查 `store_harness_accounts.go` 目录权限与 `claude_native_settings.go`/`codex_toml.go`/`pi_models.go` 白名单解析；
3. **诊断日志导出被截断** → 核查 `log_export.go` 4 MiB 默认 / 8 MiB 硬预算与时间窗参数；
4. **测试验证** → 运行 `go test ./internal/config/...`。
