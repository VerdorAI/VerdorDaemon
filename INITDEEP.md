<!-- init-deep:synced@03c201b -->

# VerdorDaemon · 知识索引

## 概述

幽篁（Verdor，`verdor.dev`）的 Go 1.26 纯 Go 零 CGO 常驻守护进程与单二进制后端核心，基于 `bamboo-base-go` v2 装配运行时，对外通过本机 UDS、可选 Direct TLS 1.3 及 `VerdorHub` 零知识 Noise NK/yamux 中继（含 HTTP/1.1 Connect JSON Bridge）提供全套 `verdor.core.v1` 服务；内部编排多会话 Actor 池、SQLite WAL 持久化（Schema v8）、内生 Bamboo 与外部执行引擎（ACP / Antigravity / Pi / Claude Code / Codex）、`models.dev` 模型目录与平台 AI 能力、内嵌聚合 MCP 网关、多运行时插件宿主（含外部插件导入）、虚拟项目投影与 Ed25519 验签自更新。

## 目录结构

```text
VerdorDaemon/
├── go.mod / go.sum                # Go 1.26 模块清单（纯 Go 零 CGO，bamboo-base-go v2.0.0-rc.2）
├── Dockerfile / docker-compose*.yml # 多架构 Alpine 生产镜像与容器编排（10001:10001 非特权）
├── .github/workflows/             # ci.yml 与 release.yml（多平台裸二进制 + Ed25519 签名 + 双仓镜像）
├── cmd/verdor/                    # 统一单二进制入口（委托 app.NewDefaultHarnessProvider 注册 Bamboo/Antigravity/Pi/Claude Code/Codex/ACP）
├── proto/                         # Protobuf 唯一契约源（buf.yaml + buf.gen.yaml + core/v1 + plugin/v1）
├── gen/                           # buf generate 自动生成产物（.pb.go 与 _grpc.pb.go，勿手改）
├── pkg/pluginsdk/                 # 外部 go-grpc-plugins 自包含 SDK 与黄金测试夹具（fixtures/）
├── plugins/                       # 随单二进制内置的官方插件仓（零 internal/* 公开边界，首置 verdor-github v0.2.0 与 26 项开放 Ability / 56 RPC 合规测试）
├── examples/plugins/              # 参考插件示例（demo-grpc-plugin / demo-wasm-plugin）
└── internal/
    ├── contracts/                 # 纯领域模型、哨兵错误、Origin/权限/标签契约与跨模块接口
    ├── app/                       # bamboo-base 装配、HostLock、InstallProbe、HubRelay 控制、锁接力重启与 CLI
    ├── artifact/                  # 产物（Artifact）子系统：SHA-256 CAS（0700/0600 拒软链）、分片上传、真实 Diff、Turn 占用锁与统一评论重锚
    ├── config/                    # ~/.verdor/daemon/ 布局、0700/0600 权限、snake_case、Hub 配置与 ConfigService
    ├── storage/                   # 单拥有者 SQLite WAL 持久化、writeMu 串行写与向前迁移（v1–v8）
    ├── transport/                 # 原子 UDS、Direct TLS 1.3、Origin 标记与 Hub Noise NK/yamux/Connect 桥接
    ├── supervisor/                # PGID / Job Object 进程树隔离与跨代际孤儿回收
    ├── background/                # 用户交互 PTY 与会话后台 PTY 管理（2 MiB 环形缓冲 + 视口仲裁）
    ├── browser/                   # 受控内置浏览器共享 Cookie Store：按开关持久化同步与精确域名过滤
    ├── daemon/                    # DaemonCorePool、SessionActor（懒唤醒/模式热切）、ApprovalBroker 与 gRPC 适配
    ├── harness/                   # 多引擎 Registry/策略路由、I/O 归一化、bamboo/ 内生驱动与 external/ 外部适配器
    ├── modelcatalog/              # models.dev 目录拉取（ETag + 24h TTL）、0600 精简缓存与四级模型 ID 匹配
    ├── platformai/                # 基于 bamboo-messages 的无污染轻量平台 AI 能力（auto_title 等）
    ├── mcpbridge/                 # 127.0.0.1:0 内嵌聚合 MCP 网关、防碰撞路由、打标工具与外部 MCP 复用池
    ├── plugin/                    # 多运行时插件宿主（gRPC/WASM/MCP）、secrets.json、哈希授权与 importer/ 导入器
    ├── preview/                   # 四重 SSRF 防护的链接预览、OpenGraph 解析与图片代理
    ├── project/                   # 虚拟项目投影（p/<project_hash>/）、原子挂载与 ScopeArbiter
    ├── skills/                    # 四级 Skill 发现、通道 A 软链/Junction 投射与通道 B 增量索引
    ├── updater/                   # 纯标准库多源下载、SHA-256 + Ed25519 验签与跨平台原子二进制替换
    └── workspace/                 # 工作区与外部文件只读预览、@mention 补全、Git 缓存/Worktree 与目录监听
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改 CLI 子命令、安装自省或锁接力重启 | `cmd/verdor/` + `internal/app/` | `daemon`/`once`/`identity`/`ctl`/`mcp-bridge`/`update`/`version` |
| 增改跨模块契约、标签或错误枚举 | `internal/contracts/` | 位于所有实现包之下，避免循环依赖 |
| 调整配置布局、Hub 配置或 `ConfigService` | [`internal/config/INITDEEP.md`](./internal/config/INITDEEP.md) | `0700`/`0600`、`snake_case`、预置服务商、`<hosthash>` |
| 修改持久化表结构或并发写入 | [`internal/storage/INITDEEP.md`](./internal/storage/INITDEEP.md) | 单连接 SQLite + `writeMu` 串行写（Schema v8） |
| 调整 UDS、Direct TLS 或 Hub 中继/桥接 | [`internal/transport/INITDEEP.md`](./internal/transport/INITDEEP.md) | 100 字节 UDS + TLS 1.3 + Noise NK/yamux/Connect HTTP/1.1 |
| 修改进程组隔离或孤儿回收 | `internal/supervisor/` | Unix `Setsid` / Windows Job Object + 启动时间戳校验 |
| 调整交互/后台 PTY 或视口抢占 | `internal/background/` | 默认 120×36，1–4 MiB 环形缓冲 |
| 修改会话 Actor、闲置休眠、更新或 gRPC | [`internal/daemon/INITDEEP.md`](./internal/daemon/INITDEEP.md) | `SessionActor`、三层闲置治理、`ApprovalBroker`、`UpdateDaemon` |
| 接入或调试内生/外部执行引擎 | [`internal/harness/INITDEEP.md`](./internal/harness/INITDEEP.md) | `bamboo/` + ACP（含复用池/SubAgent）/ Antigravity / Pi / Claude Code / Codex |
| 调整模型元数据目录或平台 AI 轻调用 | `internal/modelcatalog/` + `internal/platformai/` | `models.dev` ETag 缓存与 `ToolChoice="none"` 无污染轻调用 |
| 调整内嵌 MCP 网关、打标工具或 Skill | `internal/mcpbridge/` + `internal/skills/` | 32 字节会话 Bearer Token、`verdor_manage_session_tags`、13 项 `verdor_artifact_*`/`verdor_comment_*` 工具、`os.OpenRoot` |
| 修改产物 CAS 存储、版本 Diff 或统一评论重锚 | `internal/artifact/` | `<DaemonDir>/artifacts/blobs/`（`0700`/`0600` 拒符号链接）、乐观锁 + Turn 占用锁 TTL、`comment_threads` 跨版本重锚 |
| 修改插件宿主、认证中心、外部导入或隔离凭据 | [`internal/plugin/INITDEEP.md`](./internal/plugin/INITDEEP.md) | `Broker`、`GrantManager`、`HostCallbackHub`、`host.auth@v1`、`QueryPluginData`、`importer/`、`secrets.json` |
| 调整链接卡片与 SSRF 防护 | `internal/preview/` | 插件优先 → 内置实体 → 网页四重 SSRF 抓取（支持 opt-in 同域 Cookie 复用与 `anon:`/`auth:` 缓存隔离） |
| 调整受控共享 Cookie 存储 | `internal/browser/` | 仅在 `allow_internal_cookies` 开启时持久化同步桌面浏览器 Cookie 并执行精确域名/路径/`Secure` 过滤 |
| 修改虚拟项目空间与挂载安全 | [`internal/project/INITDEEP.md`](./internal/project/INITDEEP.md) | 软链 / NTFS Junction 热切与 `ScopeArbiter` |
| 修改自更新检查、Ed25519 验签或源回退 | `internal/updater/` | 纯标准库，仅信任官方基址与固化验签公钥 |
| 调整工作区、Git 缓存或外部文件读取 | [`internal/workspace/INITDEEP.md`](./internal/workspace/INITDEEP.md) | `@mention`、`gitCache`、`ReadExternalFile`、Darwin 规范路径 |
| 开发外部 gRPC 插件 | `pkg/pluginsdk/` + `examples/plugins/` | 实现 Provider + `pluginsdk.Serve`，独立于内部包 |
| 增改官方内置插件或开放 API 合规测试 | `plugins/` + `plugins/github/` | 严禁导入 `internal/*`，默认关闭按需开启，`embed.FS` 随单二进制打包 |
| 变更 gRPC 契约或容器发版配置 | `proto/` (`buf.gen.yaml`) / `Dockerfile` / `.github/workflows/` | 修改 `.proto` 后重新生成 `gen/` 并同步 CLI/Desktop |

## 代码地图

| 符号 | 类型 | 位置 | 作用 |
| --- | --- | --- | --- |
| `app.RunCLI` / `app.Runtime` / `app.ProbeInstallInfo` | 函数 / 结构体 | `internal/app/` | 单二进制 CLI 分发、`bamboo-base` 编排、Hub 热重载与宿主自省 |
| `daemon.DaemonCorePool` / `SessionActor` | 结构体 | `internal/daemon/` | 多会话总控池、懒唤醒/休眠驱逐与单会话单协程事件循环 |
| `daemon.ApprovalBroker` / `NoticeBus` | 结构体 | `internal/daemon/` | First-Decision-Wins 审批仲裁与全局通知总线 |
| `config.Manager` / `ConfigServiceHandler` | 结构体 | `internal/config/` | `~/.verdor/daemon/` 配置/凭据/Hub 布局管理与 `ConfigService` 端点 |
| `storage.Open` / `SQLiteStore` | 函数 / 结构体 | `internal/storage/sqlite.go` | 单写者 SQLite WAL 存储与事务提交入口 |
| `transport.HubConnector` / `HubVirtualListener` / `ConnectHTTP1Handler` | 结构体 | `internal/transport/` | VerdorHub Noise NK/yamux 中继接入与双协议首字节嗅探桥接 |
| `harness.Registry` / `StrategyDriver` | 结构体 | `internal/harness/` | 驱动探测/预热缓存、多协议策略路由与严格按 `HarnessKind` 打开会话 |
| `modelcatalog.Catalog` / `platformai.Runner` | 结构体 | `internal/modelcatalog/` / `internal/platformai/` | `models.dev` 元数据本地缓存匹配与平台高阶 AI 轻调用 |
| `mcpbridge.Server` / `Router` / `TagToolProvider` | 结构体 | `internal/mcpbridge/` | `127.0.0.1:0` 聚合 MCP 网关、动态路由与内建打标工具 |
| `plugin.Broker` / `pluginsdk.Serve` | 结构体 / 函数 | `internal/plugin/` / `pkg/pluginsdk/` | 多运行时宿主（含 `importer/` 导入）与外部 Go 插件统一入口 |
| `updater.CheckUpdate` / `SelfUpdate` | 函数 | `internal/updater/updater.go` | 多源回退、SHA-256 + Ed25519 验签与原子二进制替换 |

## 常用命令

```bash
go test ./...                                       # 运行全仓单元测试与集成测试
go vet ./...                                        # 静态检查
CGO_ENABLED=0 go build ./cmd/verdor                 # 编译纯 Go verdor 单二进制
buf generate proto                                  # 修改 proto/*.proto 后重新生成 gen/（在含 buf 环境执行）
```

## 约定

- **契约与依赖分层**：`internal/contracts` 位于所有内部实现包之下；`pkg/pluginsdk` 只依赖自身类型与 `gen/verdor/plugin/v1`，严禁反向依赖 `internal/*`；保持 `CGO_ENABLED=0` 纯 Go 基线（`go.mod` 直接消费 `bamboo-base-go` v2 远端版本）。
- **协议单一真源**：`proto/verdor/core/v1/*.proto` 变更后须生成 `gen/`，并同步到 `VerdorCLI` 与 `VerdorDesktop`。
- **路径与权限红线**：`~/.verdor/daemon/` 私有目录 `0700`、敏感文件 `0600`、拒绝符号链接；UDS 路径及临时接管路径严格 `< 100` UTF-8 字节。
- **单二进制与边车隔离**：`--ephemeral` 强制指定 `--socket`，跳过 `daemon.lock`、`endpoint.json` 与持久化 Hub 中继，关闭 Direct TLS，并在父进程退出或 stdin EOF 时自动关停。
- **诚实降级与零猜测**：引擎不可用时不静默切换至其他引擎；`mcpbridge` 仅信任 Token 映射出的 `sessionID`；`preview` 四重 SSRF 防护无豁免；`UpdateDaemon` 严格校验来源通道与 Ed25519 签名。

## 反模式

- 手工编辑 `gen/` 下自动生成的 `.pb.go` / `_grpc.pb.go` 文件；
- 在 `internal/contracts` 引入具体实现包，或在 `pkg/pluginsdk` 引入 `internal/*`；
- 绕过 `internal/supervisor` 直接派生脱离进程组监管的外部长生命周期子进程；
- 修改 `internal/config` 主机指纹/路径布局而不同步 `VerdorCLI/src/host.rs` 与 `VerdorDesktop`。

## 调试路径

1. **Daemon 启动锁、端点或自更新异常** → 检查 `~/.verdor/daemon/hosts/<hosthash>/` 下的 `daemon.lock`、`endpoint.json`、`verdor ctl doctor --json` 与 `verdor identity --json`；
2. **工作区或执行引擎调用异常** → 用 `verdor ctl harnesses --force --json` 验证探测结果，并用 `verdor once "..."` 做纯内存隔离复现；
3. **测试验证定位** → 按包运行 `go test ./internal/<pkg>/...`，构建验证执行 `CGO_ENABLED=0 go build ./cmd/verdor`。

## 引用

- [daemon 知识索引](./internal/daemon/INITDEEP.md) — 多会话池、`SessionActor`、闲置休眠、模式切换、`UpdateDaemon` 与 gRPC 适配
- [config 知识索引](./internal/config/INITDEEP.md) — 宿主机布局、权限校验、`snake_case`、Hub 配置、预置服务商与 `ConfigService`
- [storage 知识索引](./internal/storage/INITDEEP.md) — 单连接 SQLite WAL、Schema v8、序列号事务与标签/净变更仓储
- [transport 知识索引](./internal/transport/INITDEEP.md) — UDS 原子接管、TLS 1.3、Origin 标记与 VerdorHub Noise NK/yamux/Connect 桥接
- [harness 知识索引](./internal/harness/INITDEEP.md) — 驱动注册表、策略路由、I/O 归一化、`bamboo/` 与 ACP/Antigravity/Pi/Claude Code/Codex 适配器
- [plugin 知识索引](./internal/plugin/INITDEEP.md) — 多运行时插件宿主、`HostCallbackHub`、哈希授权、`secrets.json` 与 `importer/` 导入
- [project 知识索引](./internal/project/INITDEEP.md) — 虚拟项目投影空间、原子挂载与范围仲裁
- [workspace 知识索引](./internal/workspace/INITDEEP.md) — 工作区/外部文件预览、`@mention`、Git 缓存/Worktree 与目录监听

