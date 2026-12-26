<!-- init-deep:synced@34d452a -->

# VerdorDaemon · 知识索引

## 概述

幽篁（Verdor，`verdor.dev`）的 Go 1.26 纯 Go 零 CGO 常驻守护进程与单二进制后端核心，基于 `bamboo-base-go` v2 装配运行时，对外通过跨平台本机端点（Unix `< 100` 字节原子 UDS / Windows Named Pipe）、按需热启停 Direct TLS 1.3 及 `VerdorHub` 零知识 Noise NK/yamux 中继（含纯标准库 Connect HTTP/1.1 JSON Bridge）提供 13 项公共 `verdor.core.v1` 服务与仅限本机的 `ComputerService`；内部编排多会话 Actor 池与跨渠道对话接续、单连接 SQLite WAL 持久化（Schema v35）、内生 Bamboo 与多外部执行引擎（通用 ACP + 24 款精选原生态 ACP 目录/托管安装/认证、Antigravity、Pi、Claude Code、Codex）、7 项平台内置高阶 AI 能力与 `models.dev` 目录、内嵌聚合 MCP 网关、多运行时开放插件宿主 v2（含多源市场与外部插件导入）、产物 CAS 与统一评论、纯 Go 持久化自动化调度、受管后台 PTY 与滚存日志库、Browser/Computer Use 控制枢纽、多账号用量配额调度、虚拟项目投影与 Ed25519 验签自更新。

## 目录结构

```text
VerdorDaemon/
├── go.mod / go.sum                # Go 1.26 模块清单（纯 Go 零 CGO，bamboo-base-go v2.0.0-rc.3）
├── Dockerfile / docker-compose*.yml # 多架构 Alpine 生产镜像与容器编排（10001:10001 非特权）
├── .github/workflows/             # ci.yml 与 release.yml（多平台裸二进制 + Ed25519 签名 + 双仓镜像）
├── cmd/verdor/                    # 统一单二进制入口（委托 app.NewDefaultHarnessProvider 装配全部驱动）
├── proto/                         # Protobuf 唯一契约源（buf.yaml + buf.gen.yaml + core/v1 14 服务 + plugin/v1 2 服务）
├── gen/                           # buf generate 自动生成产物（.pb.go 与 _grpc.pb.go，严禁手改）
├── pkg/pluginsdk/                 # 外部 go-grpc-plugins 自包含 SDK（零 internal/* 依赖）与跨端黄金夹具（fixtures/）
├── plugins/                       # 随单二进制内置的官方插件仓（零 internal/* 与 os/exec，首置 verdor-github v2 与 26 Ability / 56 RPC 合规套件）
├── examples/plugins/              # 参考插件示例（demo-grpc-plugin / demo-wasm-plugin）
├── docs/architecture/             # 四层架构边界细则文档（由 ARCHITECTURE.md 索引）
├── deploy/                        # Docker Hub 发行说明模板
└── internal/
    ├── contracts/                 # 纯领域模型、哨兵错误、121 项 ErrorReason、Origin/权限契约与跨模块接口
    ├── app/                       # bamboo-base 装配、HostLock、DirectTLS/HubRelay 控制器、自动化/插件接线、锁接力重启与 CLI
    ├── config/                    # ~/.verdor/daemon/ 布局、0700/0600 权限、snake_case、多账号/第三方模型配置、诊断导出与 ConfigService
    ├── storage/                   # 单连接 SQLite WAL 持久化、writeMu 串行写与 v1–v35 向前迁移（38+ 业务表）
    ├── transport/                 # 原子 UDS / Named Pipe、C3 本机对端校验、Direct TLS 1.3、Hub Noise NK/yamux/Connect 与独立 Webhook 监听
    ├── supervisor/                # PGID / Job Object 进程树隔离、跨代际孤儿防误杀回收与 FD 计数
    ├── background/                # 用户交互 PTY、会话后台 PTY、ACP 强只读受管终端、4 MiB 滚存日志库与三层只读门禁
    ├── daemon/                    # DaemonCorePool、SessionActor、权威运行态、跨渠道接续、归档 v2、CallbackBus/NoticeBus、ApprovalBroker 与 gRPC 适配
    ├── harness/                   # 多引擎 Registry/策略路由、delivery/、bgtrack/ 10s 晋升采尾、bamboo/ 与 external/（含 24 款精选 ACP）
    ├── artifact/                  # 产物 SHA-256 CAS（0700/0600 拒软链）、分片上传、内置类型、真实 Diff、Turn 占用锁与评论跨版本重锚
    ├── automation/                # 纯 Go 自动化调度（at/every/5 段 cron+DST）、公平源、非阻塞执行器、零 Hook Git 触发与独立 HMAC Webhook
    ├── browser/                   # Browser Use 双向控制枢纽（ClientBridgeHub）与受控唯一共享 Cookie Store
    ├── computer/                  # 本机单窗口 Computer Use 仲裁中枢（BridgeHub、C1/C2/C3/C5 租约状态机）
    ├── usage/                     # 多账号订阅配额调度（QuotaManager）、防 429 三重护栏、五档有界窗口与跨设备去重哈希
    ├── mcpbridge/                 # 127.0.0.1:0 内嵌聚合 MCP 网关（32B Token）、防碰撞路由、7 组内建工具与 ExternalMCPPool
    ├── plugin/                    # 开放插件 API v2 多运行时宿主（gRPC/WASM/MCP/Assets/Builtin）、56 RPC 回调中心、market/ 与 importer/
    ├── preview/                   # 零豁免四重 SSRF 防护链接预览、OpenGraph 解析、魔数图片代理与 opt-in Cookie 复用
    ├── project/                   # 虚拟项目投影（p/<project_hash>/）、原子挂载、ScopeArbiter、工作区预设、归档与仓库探测
    ├── skills/                    # 四级 Skill 发现、通道 A 软链/Junction 投射、通道 B 增量索引与 os.OpenRoot 256 KiB 安全读取
    ├── platformai/                # 7 项无污染流式平台内置高阶 AI 能力、授权令牌、回合后合并整理与诊断台账
    ├── modelcatalog/              # models.dev 目录拉取（ETag + 24h TTL）、0600 精简缓存与四级模型 ID 匹配
    ├── modelid/                   # 供应商前缀剥离与跨驱动共享模型标识规则（无状态）
    ├── runtimesnapshot/           # 实时事件与持久化回放共用的会话快照投影辅助（无状态）
    ├── i18n/                      # 纯 Go embed 双语（zh-CN / en-US）词典与防 SSTI 字面插值底座
    ├── rpcerr/                    # 跨模块无环结构化 gRPC ErrorInfo/LocalizedMessage 编码器与语言协商拦截器
    ├── redact/                    # 全仓幂等凭据/邮箱脱敏与用户目录 ~ 掩码（零外部依赖）
    ├── updater/                   # 纯标准库多源下载、SHA-256 + Ed25519 验签与跨平台原子二进制替换
    ├── utility/                   # 通用字符串、路径、有限 I/O、Windows 隐藏子进程与重解析点辅助
    └── workspace/                 # 工作区/外部文件只读预览、@mention、Git 历史/对比/Worktree、检查点、归档 v2、Diff 回调与技能导入
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改 CLI 子命令、运行时装配、Direct TLS / Hub 热控或锁接力重启 | [`internal/app/INITDEEP.md`](./internal/app/INITDEEP.md) + `cmd/verdor/` | `daemon`/`once`/`identity`/`ctl`/`mcp-bridge`/`update`/`version` |
| 增改跨模块纯契约、领域接口或 121 项 `ErrorReason` | [`internal/contracts/INITDEEP.md`](./internal/contracts/INITDEEP.md) | 零内部实现依赖红线 |
| 调整配置布局、多账号隔离、第三方模型解析、诊断导出或 `ConfigService` | [`internal/config/INITDEEP.md`](./internal/config/INITDEEP.md) | `0700`/`0600`、`snake_case`、`direct.client_tokens[]` 哈希 |
| 修改 SQLite 表结构（v1–v35）或并发写入事务 | [`internal/storage/INITDEEP.md`](./internal/storage/INITDEEP.md) | 单连接 SQLite WAL + `writeMu` 串行写 |
| 调整 UDS/Named Pipe、C3 本机校验、Direct TLS、Hub 中继或独立 Webhook 监听 | [`internal/transport/INITDEEP.md`](./internal/transport/INITDEEP.md) | 13 项公共服务 + 本机独占 `ComputerService` |
| 修改进程树隔离、跨代际孤儿回收或 FD 采样 | [`internal/supervisor/INITDEEP.md`](./internal/supervisor/INITDEEP.md) | Unix `Setsid` / Windows Job Object + 启动时间防误杀 |
| 调整交互/后台 PTY、ACP 受管终端或 4 MiB 滚存日志库 | [`internal/background/INITDEEP.md`](./internal/background/INITDEEP.md) | `TaskLogStore`、三层只读门禁、`ClaimViewport` 视口仲裁 |
| 修改会话 Actor、接续、归档 v2、投递队列、自更新或 gRPC 适配 | [`internal/daemon/INITDEEP.md`](./internal/daemon/INITDEEP.md) | `SessionActor`、权威运行态、`CallbackBus`、`ApprovalBroker` |
| 接入或调试内生 Bamboo、外部引擎、24 款精选 ACP 或 `bgtrack` | [`internal/harness/INITDEEP.md`](./internal/harness/INITDEEP.md) | `bamboo/` + `bgtrack/` + `delivery/` + `external/` |
| 修改产物 CAS、分片上传、Diff、Turn 占用锁或评论重锚 | [`internal/artifact/INITDEEP.md`](./internal/artifact/INITDEEP.md) | `CASStore`（`0700`/`0600` 拒软链）、5 分钟锁 TTL |
| 修改定时/Git/Webhook 自动化计划调度或会话只读投影 | [`internal/automation/INITDEEP.md`](./internal/automation/INITDEEP.md) | 纯 Go `cron`/DST、零 Hook Git 监听、独立 HMAC Webhook |
| 修改 Browser Use 双向控制桥或共享 Cookie 存储 | [`internal/browser/INITDEEP.md`](./internal/browser/INITDEEP.md) | `ClientBridgeHub` 与 `allow_internal_cookies` 精确域名过滤 |
| 修改 Computer Use 本机单窗口租约仲裁 | [`internal/computer/INITDEEP.md`](./internal/computer/INITDEEP.md) | 仅本机 UDS、120s 闲置 / 10m 硬限 / 6s 心跳 |
| 修改多账号订阅配额调度、防 429 护栏或五档用量窗口 | [`internal/usage/INITDEEP.md`](./internal/usage/INITDEEP.md) | `QuotaManager`、30s/60s 冷却、85%/95% 阈值通知 |
| 调整内嵌聚合 MCP 网关、7 组内建工具或外部 MCP 池 | [`internal/mcpbridge/INITDEEP.md`](./internal/mcpbridge/INITDEEP.md) | `127.0.0.1:0`、32B 会话 Token、审批守卫 |
| 修改插件宿主 v2、56 RPC 回调、市场引擎或外部插件导入 | [`internal/plugin/INITDEEP.md`](./internal/plugin/INITDEEP.md) | `Broker`、`HostCallbackHub`、`market/`、`importer/` |
| 调整四重 SSRF 链接预览、OG 解析或图片代理 | [`internal/preview/INITDEEP.md`](./internal/preview/INITDEEP.md) | 插件 3s → 内置实体 → 网页抓取与 `anon:`/`auth:` 隔离 |
| 修改虚拟项目空间、工作区预设、归档投影或仓库元数据 | [`internal/project/INITDEEP.md`](./internal/project/INITDEEP.md) | 软链 / NTFS Junction 热切、`ScopeArbiter` |
| 修改动态 Skill 四级发现、双通道投射或 `os.OpenRoot` 读取 | [`internal/skills/INITDEEP.md`](./internal/skills/INITDEEP.md) | 零污染真实仓库、256 KiB 单文件硬限 |
| 调整 7 项平台内置高阶 AI 能力或回合后合并整理 | [`internal/platformai/INITDEEP.md`](./internal/platformai/INITDEEP.md) | 流式 `bamboo-messages`、`ToolChoice="none"` |
| 调整工作区预览、Git 历史/对比/Worktree、检查点或归档 v2 | [`internal/workspace/INITDEEP.md`](./internal/workspace/INITDEEP.md) | `--no-optional-locks`、`CheckpointManager`、`diff_callback.go` |
| 调整双语本地化、结构化错误编码、全局脱敏、模型目录或自更新 | `internal/{i18n,rpcerr,redact,modelcatalog,modelid,runtimesnapshot,updater,utility}/` | 轻量化跨层共享支撑包，均坚守零 CGO 纯 Go 基线 |
| 开发外部 Go 插件或维护跨端 SDUI 黄金夹具 | [`pkg/pluginsdk/INITDEEP.md`](./pkg/pluginsdk/INITDEEP.md) + `examples/plugins/` | 严格零 `internal/*` 依赖 |
| 维护官方内置插件（`verdor-github`）或 26 Ability 合规套件 | [`plugins/INITDEEP.md`](./plugins/INITDEEP.md) | 默认关闭、AST 强拦截 `internal/*` 与 `os/exec` |
| 变更 gRPC 契约或容器发版流水线 | `proto/` (`buf.gen.yaml`) / `Dockerfile` / `.github/workflows/` | 修改 `.proto` 后重新生成 `gen/` 并同步 CLI/Desktop |

## 代码地图

| 符号 | 类型 | 位置 | 作用 |
| --- | --- | --- | --- |
| `app.RunCLI` / `app.Runtime` / `app.DirectTLSController` | 函数 / 结构体 | `internal/app/` | CLI 分发、`bamboo-base` 全子系统装配与按需 Direct TLS / Hub 热控 |
| `daemon.DaemonCorePool` / `SessionActor` / `CallbackBus` | 结构体 | `internal/daemon/` | 多会话池、单协程循环、跨渠道接续、归档 v2 与纯内存瞬时回调总线 |
| `daemon.ApprovalBroker` / `NoticeBus` | 结构体 | `internal/daemon/` | First-Decision-Wins 审批仲裁与全局通知总线 |
| `config.Manager` / `ConfigServiceHandler` | 结构体 | `internal/config/` | `~/.verdor/daemon/` 配置/凭据/多账号/第三方模型/日志导出与 `ConfigService` |
| `storage.Open` / `SQLiteStore` | 函数 / 结构体 | `internal/storage/sqlite.go` | 单连接 SQLite WAL 持久化（Schema v35）与写串行化事务入口 |
| `transport.Services` / `HubConnector` / `ConnectHTTP1Handler` / `WebhookServerController` | 结构体 | `internal/transport/` | 13 项公共服务注册、Hub Noise NK/yamux/Connect 桥与独立 Webhook 监听 |
| `harness.Registry` / `StrategyDriver` / `bgtrack.Tracker` | 结构体 | `internal/harness/` | 多引擎探测/多账号路由、策略分发与后台任务 10s 晋升采尾 |
| `artifact.Service` / `artifact.CASStore` | 结构体 | `internal/artifact/` | 产物 SHA-256 CAS 存储、Diff、Turn 占用锁与跨版本评论重锚 |
| `automation.Service` / `GitTriggerWatcher` / `WebhookHandler` | 结构体 | `internal/automation/` | 定时/Git/Webhook 自动化计划管理、公平源与非阻塞执行器 |
| `background.BackgroundManager` / `TaskLogStore` | 结构体 | `internal/background/` | 多态 PTY / ACP 受管终端托管、4 MiB 滚存脱敏日志与只读硬门禁 |
| `browser.ClientBridgeHub` / `computer.BridgeHub` | 结构体 | `internal/browser/` / `internal/computer/` | 在线桌面端 Browser Use 双向控制桥与本机单窗口 Computer Use 租约中枢 |
| `usage.QuotaManager` / `platformai.Runner` / `modelcatalog.Catalog` | 结构体 | `internal/usage/` / `internal/platformai/` / `internal/modelcatalog/` | 防 429 配额调度、7 项平台高阶 AI 能力与 `models.dev` 目录缓存 |
| `mcpbridge.Server` / `Router` / `ExternalMCPPool` | 结构体 | `internal/mcpbridge/` | `127.0.0.1:0` 聚合 MCP 网关、7 组内建工具路由与外部 MCP 复用池 |
| `plugin.Broker` / `market.Service` / `pluginsdk.Serve` | 结构体 / 函数 | `internal/plugin/` / `pkg/pluginsdk/` | 开放插件 API v2 宿主、多源市场、外部导入与自包含 Go 插件 SDK |
| `rpcerr.ToStatus` / `i18n.T` / `redact.SanitizeText` / `updater.SelfUpdate` | 函数 | `internal/{rpcerr,i18n,redact,updater}/` | 双语结构化错误、防 SSTI 本地化、凭据脱敏与 Ed25519 验签自更新 |

## 模块架构

本仓采用严格的单向分层架构：顶层 `cmd/verdor` 与 `internal/app` 作为唯一装配枢纽串联全部业务包；底层 `internal/contracts`（零内部依赖）与 `gen/` 固定跨层契约；核心运行时（`daemon`、`storage`、`artifact`、`automation`、`usage`）、宿主机接入与进程治理（`config`、`transport`、`supervisor`、`background`、`browser`、`computer`）、引擎与工作区（`harness`、`mcpbridge`、`skills`、`project`、`workspace`）以及插件与预览（`plugin`、`pkg/pluginsdk`、`plugins`、`preview`）相互隔离、仅经契约协作。详细分层约束与跨层不变量见 [架构总览](./ARCHITECTURE.md)。

## 常用命令

```bash
go test ./...                                       # 运行全仓单元测试与集成测试
go vet ./...                                        # 静态代码检查
CGO_ENABLED=0 go build ./cmd/verdor                 # 编译纯 Go 零 CGO verdor 单二进制
buf generate proto                                  # 修改 proto/*.proto 后重新生成 gen/（须同步至 CLI/Desktop）
```

## 约定

- **契约与依赖分层**：`internal/contracts` 严禁引入任何 `internal/*`；`pkg/pluginsdk` 与 `plugins/` 严禁引入 `internal/*`（`plugins/` 另禁 `os/exec`）；坚守 `CGO_ENABLED=0` 纯 Go 基线与 `spec/0009` / `spec/0010` 依赖库治理红线；
- **协议单一真源**：禁止手改 `gen/` 下 `.pb.go` / `_grpc.pb.go`；`proto/verdor/core/v1/*.proto` 变更后须生成 `gen/` 并同步至 `VerdorCLI` 与 `VerdorDesktop`；
- **路径与权限红线**：`~/.verdor/daemon/` 私有目录 `0700`、敏感文件 `0600`（Windows 施加受保护 NTFS DACL）、拒绝符号链接与 Reparse Point；UDS 路径及临时接管路径严格 `< 100` UTF-8 字节；
- **物理隔离与最小权限**：`ComputerService` 仅暴露于带 C3 内核校验的本机端点；独立 Webhook 监听物理隔离于 `verdor.core.v1`；`--ephemeral` 跳过 `daemon.lock`、`endpoint.json`、Direct TLS、Hub 中继与常驻触发器；
- **诚实降级与零猜测**：引擎不可用时不静默切换其他引擎；`mcpbridge` 仅信任 32B Token 映射出的 `sessionID`；`preview` 四重 SSRF 防护零豁免；`UpdateDaemon` / `InstallHarness` 严格受本地远端开关与签名校验约束。

## 反模式

- 手工编辑 `gen/` 下自动生成的 `.pb.go` / `_grpc.pb.go` 文件；
- 在 `internal/contracts`、`pkg/pluginsdk` 或 `plugins/` 中导入 `internal/*` 业务包，或在 `internal/daemon` 直接导入同级实现包；
- 绕过 `internal/supervisor` 派生不受进程组/Job Object 监管的长生命周期子进程；
- 将 `ComputerService` 或通用 Webhook 路由混入远端可访问的 `verdor.core.v1` 监听器；
- 修改 `internal/config` 主机指纹/路径布局而不同步 `VerdorCLI/src/host.rs` 与 `VerdorDesktop`。

## 调试路径

1. **Daemon 启动锁、端点、直连或自更新异常** → 检查 `~/.verdor/daemon/hosts/<hosthash>/` 下的 `daemon.lock`、`endpoint.json`、`direct_state.json`，并运行 `verdor ctl doctor --json` 与 `verdor identity --json`；
2. **执行引擎探测、预热或对话调用异常** → 运行 `verdor ctl harnesses --force --json` 复核探测结果，并用 `verdor once "..."` 做纯内存隔离复现；
3. **测试与边界校验定位** → 按子包运行 `go test ./internal/<pkg>/...`、`go test ./plugins/...`、`go vet ./...` 与 `CGO_ENABLED=0 go build ./cmd/verdor`。

## 引用

- [app 知识索引](./internal/app/INITDEEP.md) — 运行时装配、CLI 分发、`HostLock`、`DirectTLSController`、`hubRelayController` 与锁接力重启
- [contracts 知识索引](./internal/contracts/INITDEEP.md) — 纯领域契约、哨兵错误、121 项 `ErrorReason` 与跨模块抽象接口
- [daemon 知识索引](./internal/daemon/INITDEEP.md) — 多会话池、`SessionActor`、权威运行态、接续、归档 v2、`CallbackBus`、`ApprovalBroker` 与 gRPC 适配
- [config 知识索引](./internal/config/INITDEEP.md) — 宿主机布局、权限校验、`snake_case`、多账号隔离、第三方模型解析、诊断导出与 `ConfigService`
- [storage 知识索引](./internal/storage/INITDEEP.md) — 单连接 SQLite WAL、Schema v1–v35、序列号事务与全业务仓储
- [transport 知识索引](./internal/transport/INITDEEP.md) — UDS/Named Pipe、C3 本机校验、Direct TLS 1.3、Hub Noise NK/yamux/Connect 桥与独立 Webhook 监听
- [supervisor 知识索引](./internal/supervisor/INITDEEP.md) — PGID / Job Object 进程树隔离、跨代际孤儿防误杀回收与 FD 采样
- [background 知识索引](./internal/background/INITDEEP.md) — 交互/后台 PTY、ACP 强只读受管终端、4 MiB 滚存日志库与视口仲裁
- [harness 知识索引](./internal/harness/INITDEEP.md) — 驱动注册表、策略路由、`delivery/`、`bgtrack/`、`bamboo/` 与 24 款精选 ACP / 外部原生引擎
- [artifact 知识索引](./internal/artifact/INITDEEP.md) — 产物 SHA-256 CAS、分片上传、内置类型、真实 Diff、Turn 占用锁与评论跨版本重锚
- [automation 知识索引](./internal/automation/INITDEEP.md) — 纯 Go 定时/Git/Webhook 自动化计划调度、公平认领源、非阻塞执行器与会话只读投影
- [browser 知识索引](./internal/browser/INITDEEP.md) — Browser Use 在线桌面端双向控制桥与受控唯一共享 Cookie 存储
- [computer 知识索引](./internal/computer/INITDEEP.md) — 本机单窗口 Computer Use 仲裁中枢与 C1/C2/C3/C5 安全租约状态机
- [usage 知识索引](./internal/usage/INITDEEP.md) — 多账号订阅配额调度、防 429 三重护栏、五档有界用量窗口与脱敏守卫
- [mcpbridge 知识索引](./internal/mcpbridge/INITDEEP.md) — `127.0.0.1:0` 聚合 MCP 网关、32B 会话 Token、7 组内建工具与 `ExternalMCPPool`
- [plugin 知识索引](./internal/plugin/INITDEEP.md) — 开放插件 API v2 多运行时宿主、56 RPC 回调中心、`market/` 多源市场与 `importer/` 导入
- [preview 知识索引](./internal/preview/INITDEEP.md) — 零豁免四重 SSRF 防护链接预览、OpenGraph 解析、魔数图片代理与受控 Cookie 复用
- [project 知识索引](./internal/project/INITDEEP.md) — 虚拟项目投影空间、原子挂载、`ScopeArbiter`、工作区预设、归档与仓库探测
- [skills 知识索引](./internal/skills/INITDEEP.md) — 四级动态 Skill 发现、双通道投射与 `os.OpenRoot` 256 KiB 安全读取
- [platformai 知识索引](./internal/platformai/INITDEEP.md) — 7 项无污染流式平台内置高阶 AI 能力、授权令牌与诊断台账
- [workspace 知识索引](./internal/workspace/INITDEEP.md) — 工作区/外部文件预览、`@mention`、Git 历史/对比/Worktree、检查点、归档 v2、Diff 回调与技能导入
- [pluginsdk 知识索引](./pkg/pluginsdk/INITDEEP.md) — 零内部依赖外部 Go gRPC 插件 SDK、26 项 Ability 与跨端黄金夹具
- [plugins 知识索引](./plugins/INITDEEP.md) — 内置官方插件仓（`verdor-github` v2）、AST 公开边界守卫与 56 RPC 合规套件
