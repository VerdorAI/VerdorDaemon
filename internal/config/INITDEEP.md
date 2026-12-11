<!-- init-deep:synced@03c201b -->

# config · 知识索引

## 概述

管理 `~/.verdor/daemon/` 与宿主机隔离目录的本地布局、排他主机锁、静态身份、端点原子发布、自签名 Direct TLS 证书、严格 `snake_case` 配置文件、多 VerdorHub 中继配置、预置服务商模板与真实连通性探测、全局指令解析及 `ConfigService` gRPC 处理器。

## 目录结构

```text
internal/config/
├── doc.go                                # 包级契约：权限红线、snake_case 校验与全局指令优先级
├── paths.go / host.go                    # ResolvePaths、ComputeHostHash、HostLock、endpoint.json 原子读写
├── platform_unix.go / platform_windows.go # 跨平台文件属主/权限检查、NTFS DACL 加固与非阻塞 flock/LockFileEx 封装
├── sddl.go                               # Windows SDDL 公开访问项与 NULL DACL 跨平台解析辅助
├── tls.go                                # EnsureDirectTLS、ReadDirectCertSHA256
├── instruction.go                        # ResolveGlobalInstruction（三层全局指令优先级）
├── store.go                              # Manager（configMu + .config.lock 跨进程互斥与摘要/诊断）
├── store_settings.go                     # settings.json 读写与补丁合并（含 harness_pool / update / hubs）
├── store_models.go                       # models.json 读取、UpsertModelProvider 与 Extra 未知字段保留
├── store_auth.go                         # auth.json 分区读写与 ${ENV_VAR} 凭据展开
├── store_hub.go                          # ResolveConfiguredHubRelays、NormalizeHubEndpoint 与多 Hub 写入
├── store_validation.go                   # 严格 snake_case 键名校验与透传白名单边界
├── provider_presets.go                   # NormalizeProviderAPI 与权威 DefaultProviderPresets 模板表
├── provider_probe.go                     # FetchProviderModelsFromUpstream 与真实鉴权连通性探测
├── grpc_handler.go                       # ConfigServiceHandler（含模型目录自动补全与 Hub 热重载钩子）
└── *_test.go                             # 路径、TLS、Hub、预置探测、校验与 gRPC 测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改宿主目录布局或 `<hosthash>` | `paths.go` / `host.go` / `platform_*.go` | 修改后须同步对齐 `VerdorCLI/src/host.rs` 与 `VerdorDesktop` |
| 调整 UDS 路径长度检查 | `paths.go` | `ValidateSocketPath` 严格限制 `< 100` UTF-8 字节 |
| 修改配置键名校验或透传白名单 | `store_validation.go` | 拒绝 `camelCase`（`headers`/`options`/`env`/`auth extra`/`relay.nodes`/`model_overrides` 透传） |
| 调整模型凭据查找优先级 | `store_auth.go` | `auth.json models_provider` > `models.json providers[].api_key` |
| 调整多 VerdorHub 中继配置读写 | `store_hub.go` | `settings.json`（`hubs`/`hub.endpoint`）为端点真源，`auth.relay.nodes` 存对应节点凭据 |
| 增改预置模型服务商或上游探测 | `provider_presets.go` / `provider_probe.go` | `DefaultProviderPresets` 与 `FetchProviderModelsFromUpstream` |
| 修改全局指令查找顺序 | `instruction.go` | `~/.verdor/daemon/AGENTS.md` → `~/.claude/CLAUDE.md` → `~/.agents/AGENTS.md` |
| 调整 `ConfigService` RPC 与热重载钩子 | `grpc_handler.go` | 注入 `HubRelayRuntimeHook`、`modelcatalog.Catalog` 与写后失效回调 |

## 约定

- 私有目录在 Unix 强制 `0700`、敏感文件（`identity.json`、`auth.json`、`direct-key.pem`）强制 `0600`；Windows 跳过伪 POSIX 模式位并经 `golang.org/x/sys/windows` 施加当前用户 + `SYSTEM` + `Administrators` 受保护 NTFS DACL，拦截 `Everyone`/`Anonymous`/NULL DACL 与 Reparse Point；遇过宽权限直接返回 `contracts.ErrConfigInvalid`，绝不静默篡改掩盖；
- `settings.json`、`models.json`、`auth.json` 严格校验 `snake_case` 键名（仅放行外部 HTTP `headers`、引擎 `options`、MCP `env`、`auth extra`、`relay.nodes` URL 键与 `model_overrides` 模型键）；
- 凭据仅允许 `${ENV_VAR}` 展开，严禁 `!command` 外壳执行凭据，且 `models_provider` 不可回退至 `relay` 或 `direct` 凭据；
- `update.allow_remote_update` 默认 `false` 且仅能通过宿主机本地编辑 `settings.json` 开启，远程通道（Direct TLS / Hub Relay）无权经 RPC 打开或修改远端更新权限；
- `NewManager` 与 `EnsureLayout` 刻意不自动创建 `AGENTS.md` 或 `~/.verdor/desktop/`；所有落盘通过 `WriteFileAtomically` 经同目录临时文件 + `fsync` + `rename` 完成。

## 反模式

- 把 `<socket>` 路径硬回退到 `/tmp` 绕过 `MaxSocketPathBytes`（100 字节）限制；
- 在错误消息或公开 RPC 摘要中回显读取到的全局指令正文、凭据原文或 `vhub_` 节点令牌；
- 在 `internal/daemon` 另建 `ConfigService` 适配器（已统一收口到 `config.ConfigServiceHandler`）；
- 独立改写 `ComputeHostHash` 或 `hosts/<hosthash>/` 结构却不同步 `VerdorCLI` 与 `VerdorDesktop`。

## 调试路径

1. **报 `ErrConfigInvalid` 启动失败** → 检查 `~/.verdor/daemon/` 文件权限是否为 `0700`/`0600`、是否存在符号链接或 `camelCase` 键；
2. **全局指令报错 `ErrInstructionLoad`** → 核查三层候选路径是否为悬空软链、目录或非 UTF-8 文件；
3. **模型列表或连通性探测失败** → 检查 `provider_probe.go` 拼接的模型路径与 `${ENV_VAR}` 展开是否就绪；
4. **测试验证** → 运行 `go test ./internal/config/...`。
