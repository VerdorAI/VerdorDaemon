<!-- init-deep:synced@eeb7f31 -->

# VerdorDaemon · 知识索引

## 概述

幽篁（Verdor，`verdor.dev`）的 Go 1.26 常驻守护进程与单二进制后端核心，基于 `bamboo-base-go` v2 装配运行时，对外通过本机 UDS 与可选 Direct TLS 1.3 提供 `verdor.core.v1` 全量 gRPC 服务，内部编排多会话 Actor、SQLite WAL 持久化、多执行引擎驱动（ACP / Antigravity / Pi）、内嵌聚合 MCP 网关、多运行时插件宿主与虚拟项目投影。

## 目录结构

```text
VerdorDaemon/
├── go.mod / go.sum                # Go 1.26 模块清单（含本地 ../../bamboo-service/bamboo-base replace）
├── cmd/verdor/                    # 统一单二进制入口（daemon / --ephemeral / once / ctl / version）
├── proto/                         # Protobuf 唯一契约源（buf.yaml + buf.gen.yaml + core/v1 + plugin/v1）
├── gen/                           # buf generate 自动生成产物（.pb.go 与 _grpc.pb.go，勿手改）
├── pkg/pluginsdk/                 # 外部 go-grpc-plugins 自包含 SDK 与黄金测试夹具（fixtures/）
├── examples/plugins/              # 参考插件示例（demo-grpc-plugin / demo-wasm-plugin）
└── internal/
    ├── contracts/                 # 纯领域模型、哨兵错误、协议常量与跨模块接口（零运行时依赖）
    ├── app/                       # bamboo-base 运行时装配、HostLock、endpoint.json 与 CLI 分发
    ├── config/                    # ~/.verdor/daemon/ 布局、0700/0600 权限、snake_case 与凭据解析
    ├── storage/                   # 单拥有者 SQLite WAL 持久化、writeMu 串行写与向前迁移
    ├── transport/                 # 原子 UDS 接管、强制 TLS 1.3 直连与常量时间 Bearer 鉴权
    ├── supervisor/                # PGID / Job Object 进程树隔离与跨代际孤儿回收
    ├── background/                # 用户交互 PTY 与会话后台 PTY 管理（2 MiB 环形缓冲 + 视口仲裁）
    ├── daemon/                    # DaemonCorePool、SessionActor、ApprovalBroker、NoticeBus 与 gRPC 适配
    ├── harness/                   # 多引擎 Driver / Registry 与 external/（ACP / Antigravity / Pi）
    ├── mcpbridge/                 # 127.0.0.1:0 内嵌聚合 MCP 网关、防碰撞路由与外部 MCP 复用池
    ├── plugin/                    # 多运行时插件 Broker（gRPC / wazero WASM / MCP）与哈希锁定授权
    ├── preview/                   # 四重 SSRF 防护的链接预览、OpenGraph 解析与图片代理
    ├── project/                   # 虚拟项目投影（p/<project_hash>/）、原子挂载与 ScopeArbiter
    ├── skills/                    # 四级 Skill 发现、通道 A 软链/Junction 投射与通道 B 增量索引
    └── workspace/                 # 工作区验证、@mention 补全、Git Worktree 与目录监听
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改 CLI 运行模式或运行时装配 | `cmd/verdor/` + `internal/app/` | `daemon` / `--ephemeral` / `once` / `ctl` 四模式 |
| 增改跨模块契约或错误枚举 | `internal/contracts/` | 位于所有实现包之下，避免循环依赖 |
| 调整配置布局、TLS 或全局指令 | [`internal/config/INITDEEP.md`](./internal/config/INITDEEP.md) | `0700`/`0600`、`snake_case`、`<hosthash>` |
| 修改持久化表结构或并发写入 | [`internal/storage/INITDEEP.md`](./internal/storage/INITDEEP.md) | 单连接 SQLite + `writeMu` 串行写 |
| 调整 UDS 接管或 Direct TLS 鉴权 | `internal/transport/` | 100 字节 UDS 路径校验 + TLS 1.3 + Bearer |
| 修改进程组隔离或孤儿回收 | `internal/supervisor/` | Unix `Setsid` / Windows Job Object + 启动时间戳校验 |
| 调整交互/后台 PTY 或视口抢占 | `internal/background/` | 默认 120×36，1–4 MiB 环形缓冲 |
| 修改会话 Actor、审批或 gRPC 服务 | [`internal/daemon/INITDEEP.md`](./internal/daemon/INITDEEP.md) | 单协程 `SessionActor`、`ApprovalBroker`、`NoticeBus` |
| 接入或调试外部执行引擎 | [`internal/harness/INITDEEP.md`](./internal/harness/INITDEEP.md) | ACP / Antigravity / Pi；严格无静默降级 |
| 调整内嵌 MCP 网关或 Skill 暴露 | `internal/mcpbridge/` + `internal/skills/` | 32 字节会话 Bearer Token + `os.OpenRoot` 读 Skill |
| 修改插件宿主、WASM 或信任评估 | [`internal/plugin/INITDEEP.md`](./internal/plugin/INITDEEP.md) | `Broker`、`GrantManager`、`HostCallbackHub` |
| 调整链接卡片与 SSRF 防护 | `internal/preview/` | 插件优先 → 内置实体 → 网页四重 SSRF 抓取 |
| 修改虚拟项目空间与挂载安全 | [`internal/project/INITDEEP.md`](./internal/project/INITDEEP.md) | 软链 / NTFS Junction 热切与 `ScopeArbiter` |
| 调整工作区、Git 或目录监听 | [`internal/workspace/INITDEEP.md`](./internal/workspace/INITDEEP.md) | `@mention` 补全、Worktree、Darwin 规范路径 |
| 开发外部 gRPC 插件 | `pkg/pluginsdk/` + `examples/plugins/` | 实现 Provider + `pluginsdk.Serve`，独立于内部包 |
| 变更 gRPC 契约 | `proto/` (`buf.gen.yaml`) | 修改 `.proto` 后重新生成 `gen/` 并同步 CLI/Desktop |

## 代码地图

| 符号 | 类型 | 位置 | 作用 |
| --- | --- | --- | --- |
| `app.RunCLI` / `app.Runtime` | 函数 / 结构体 | `internal/app/` | 单二进制 CLI 分发与 `bamboo-base` 生命周期编排 |
| `daemon.DaemonCorePool` / `SessionActor` | 结构体 | `internal/daemon/` | 多会话总控池与单会话单协程事件循环 |
| `daemon.ApprovalBroker` / `NoticeBus` | 结构体 | `internal/daemon/` | First-Decision-Wins 审批仲裁与全局通知总线 |
| `config.Manager` | 结构体 | `internal/config/store.go` | `~/.verdor/daemon/` 配置、模型、凭据与布局管理 |
| `storage.Open` / `SQLiteStore` | 函数 / 结构体 | `internal/storage/sqlite.go` | 单写者 SQLite WAL 存储与事务提交入口 |
| `harness.Registry` | 结构体 | `internal/harness/registry.go` | 外部驱动探测缓存与严格按 `HarnessKind` 路由 |
| `mcpbridge.Server` / `Router` | 结构体 | `internal/mcpbridge/` | `127.0.0.1:0` 聚合 MCP 网关与动态工具路由器 |
| `plugin.Broker` / `pluginsdk.Serve` | 结构体 / 函数 | `internal/plugin/` / `pkg/pluginsdk/` | 宿主插件多引擎调度与外部 Go 插件统一入口 |

## 常用命令

```bash
go test ./...                                       # 运行全仓单元测试与集成测试
go vet ./...                                        # 静态检查
go build ./cmd/verdor                               # 编译 verdor 单二进制
buf generate proto                                  # 修改 proto/*.proto 后重新生成 gen/（在含 buf 环境执行）
```

## 约定

- **契约与依赖分层**：`internal/contracts` 位于所有内部实现包之下；`pkg/pluginsdk` 只依赖自身类型与 `gen/verdor/plugin/v1`，严禁反向依赖 `internal/*`。
- **协议单一真源**：`proto/verdor/core/v1/*.proto` 变更后须生成 `gen/`，并同步到 `VerdorCLI` 与 `VerdorDesktop`。
- **路径与权限红线**：`~/.verdor/daemon/` 私有目录 `0700`、敏感文件 `0600`、拒绝符号链接；UDS 路径及临时接管路径严格 `< 100` UTF-8 字节；本地 `go.mod` 含 `../../bamboo-service/bamboo-base/*` 路径 `replace`。
- **单二进制与边车隔离**：`--ephemeral` 强制指定 `--socket`，跳过 `daemon.lock` 与 `endpoint.json`、关闭 Direct TLS，并在父进程退出或 stdin EOF 时自动关停。
- **诚实降级与零猜测**：引擎不可用时不静默切换至其他引擎；`mcpbridge` 仅信任 Token 映射出的 `sessionID`；`preview` 四重 SSRF 防护无豁免。

## 反模式

- 手工编辑 `gen/` 下自动生成的 `.pb.go` / `_grpc.pb.go` 文件；
- 在 `internal/contracts` 引入具体实现包，或在 `pkg/pluginsdk` 引入 `internal/*`；
- 绕过 `internal/supervisor` 直接派生脱离进程组监管的外部长生命周期子进程；
- 修改 `internal/config` 主机指纹/路径布局而不同步 `VerdorCLI/src/host.rs` 与 `VerdorDesktop`。

## 调试路径

1. **Daemon 启动锁或端点异常** → 检查 `~/.verdor/daemon/hosts/<hosthash>/` 下的 `daemon.lock`、`endpoint.json` 与 `verdor ctl doctor --json`；
2. **工作区或外部 Harness 调用异常** → 用 `verdor ctl harnesses --json` 验证探测结果，并用 `verdor once "..."` 做纯内存隔离复现；
3. **测试验证定位** → 按包运行 `go test ./internal/<pkg>/...`，构建验证执行 `go build ./cmd/verdor`。

## 引用

- [daemon 知识索引](./internal/daemon/INITDEEP.md) — 多会话池、`SessionActor`、`ApprovalBroker` 与 gRPC 适配
- [config 知识索引](./internal/config/INITDEEP.md) — 宿主机布局、权限校验、`snake_case` 与全局指令
- [storage 知识索引](./internal/storage/INITDEEP.md) — 单连接 SQLite WAL、序列号事务与迁移边界
- [harness 知识索引](./internal/harness/INITDEEP.md) — 多执行引擎注册表与 ACP / Antigravity / Pi 适配器
- [plugin 知识索引](./internal/plugin/INITDEEP.md) — 多运行时插件宿主、`HostCallbackHub` 与哈希授权
- [project 知识索引](./internal/project/INITDEEP.md) — 虚拟项目投影空间、原子挂载与范围仲裁
- [workspace 知识索引](./internal/workspace/INITDEEP.md) — 工作区边界、`@mention`、Git Worktree 与目录监听
