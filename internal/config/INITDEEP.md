<!-- init-deep:synced@eeb7f31 -->

# config · 知识索引

## 概述

管理 `~/.verdor/daemon/` 与宿主机隔离目录的本地布局、排他主机锁、静态身份、端点原子发布、自签名 Direct TLS 证书、严格 `snake_case` 配置文件、全局指令解析及 `ConfigService` gRPC 处理器。

## 目录结构

```text
internal/config/
├── doc.go                 # 包级契约：权限红线、snake_case 校验与全局指令优先级
├── paths.go / host.go     # ResolvePaths、ComputeHostHash、HostLock、endpoint.json 原子读写
├── tls.go                 # EnsureDirectTLS、ReadDirectCertSHA256
├── instruction.go         # ResolveGlobalInstruction（三层全局指令优先级）
├── store.go               # Manager（configMu + .config.lock flock 跨进程互斥）
├── store_settings.go      # settings.json 读写与补丁合并
├── store_models.go        # models.json 读取、UpsertModelProvider 与 Extra 未知字段保留
├── store_auth.go          # auth.json 分区读写与 ${ENV_VAR} 凭据展开
├── store_validation.go    # 严格 snake_case 键名校验与透传白名单边界
├── grpc_handler.go        # ConfigServiceHandler 脱敏摘要与配置 RPC
└── *_test.go              # 路径、TLS、校验与 gRPC 测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改宿主目录布局或 `<hosthash>` | `paths.go` / `host.go` | 修改后须同步对齐 `VerdorCLI/src/host.rs` |
| 调整 UDS 路径长度检查 | `paths.go` | `ValidateSocketPath` 严格限制 `< 100` UTF-8 字节 |
| 修改配置键名校验或透传白名单 | `store_validation.go` | 拒绝 camelCase（透传字段除外） |
| 调整模型凭据查找优先级 | `store_auth.go` | `auth.json models_provider` > `models.json providers[].api_key` |
| 修改全局指令查找顺序 | `instruction.go` | `~/.verdor/daemon/AGENTS.md` → `~/.claude/CLAUDE.md` → `~/.agents/AGENTS.md` |

## 约定

- 私有目录强制 `0700`，敏感文件（`identity.json`、`auth.json`、`direct-key.pem`）强制 `0600` 且拒绝符号链接；遇过宽权限直接返回 `contracts.ErrConfigInvalid`，绝不静默篡改掩盖；
- `settings.json`、`models.json`、`auth.json` 严格校验 `snake_case` 键名（外部 HTTP `headers`、引擎 `options`、MCP `env`、`auth extra` 与 `model_overrides` 透传）；
- 凭据仅允许 `${ENV_VAR}` 展开，严禁 `!command` 外壳执行凭据，且 `models_provider` 不可回退至 `relay` 或 `direct` 凭据；
- `NewManager` 与 `EnsureLayout` 刻意不自动创建 `AGENTS.md` 或 `~/.verdor/desktop/`；所有落盘通过 `WriteFileAtomically` 经同目录临时文件 + `fsync` + `rename` 完成。

## 反模式

- 把 `<socket>` 路径硬回退到 `/tmp` 绕过 `MaxSocketPathBytes`（100 字节）限制；
- 在错误消息中回显读取到的全局指令正文或凭据原文；
- 独立改写 `ComputeHostHash` 或 `hosts/<hosthash>/` 结构却不同步 `VerdorCLI` 与 `VerdorDesktop`。

## 调试路径

1. **报 `ErrConfigInvalid` 启动失败** → 检查 `~/.verdor/daemon/` 文件权限是否为 `0700`/`0600`、是否存在符号链接或 `camelCase` 键；
2. **全局指令报错 `ErrInstructionLoad`** → 核查三层候选路径是否为悬空软链、目录或非 UTF-8 文件；
3. **测试验证** → 运行 `go test ./internal/config/...`。
