# VerdorDaemon · 架构总览

## 系统边界

以 Go 1.26 纯 Go 零 CGO 单二进制（基于 `bamboo-base-go` v2）运行，对外经跨平台本机端点（Unix `< 100` 字节原子 UDS / Windows Named Pipe）、按需热启停 Direct TLS 1.3 及 `VerdorHub` 零知识中继（Noise NK + `yamux` + Connect HTTP/1.1 JSON 桥接）接收 `VerdorCLI`、`VerdorDesktop`（含纯 Web）与 `VerdorMobile` 请求，并读取 `~/.verdor/daemon/` 配置及独立 Webhook 投递；CLI 分发支持 `daemon`、`once`、`identity`、`ctl`、`mcp-bridge`、`update`、`version` 七类主模式。内部编排内生 `Bamboo`、四款外部原生引擎（Antigravity / Pi / Claude Code / Codex）、通用 ACP 与 24 款精选原生态 ACP 目录、聚合 MCP 网关、多运行时开放插件宿主 v2、持久化自动化、Browser/Computer Use 控制枢纽、多账号配额调度与产物 CAS，产出 13 项公共 `verdor.core.v1` 服务与仅限本机挂载的 `ComputerService`、单连接 SQLite WAL（Schema v35）持久化状态、流式事件与瞬时回调、工作区 Git/检查点/归档快照及受管后台终端输出。

## 层级与依赖方向

下表依赖方向均以 `go list` 实测的包级 `Imports` 为准，全仓保持有向无环（DAG）：

| 层级 | 职责 | 依赖方向 | 详细约束 |
| --- | --- | --- | --- |
| 入口与运行时装配（`cmd/verdor`、`internal/app`） | CLI 七模式分发、`bamboo-base` 生命周期装配、`HostLock`、`endpoint.json` 发布、锁接力重启与热控枢纽 | `cmd/verdor` → `app` 与默认工厂构造包；`internal/app` → 全部业务包、`gen/`、`pkg/pluginsdk`、`plugins`（唯一全量装配枢纽） | [核心运行时与持久化层](./docs/architecture/core-runtime.md) |
| 核心运行时、持久化与平台智能（`internal/daemon`、`internal/storage`、`internal/contracts`、`internal/usage`、`internal/platformai`） | 多会话 Actor、权威快照、审批仲裁、`CallbackBus`/`NoticeBus`、跨渠道接续、归档 v2、单连接 SQLite WAL（v35）、纯领域契约、防 429 配额调度与无污染平台 AI | `contracts` → `gen/core/v1`；`storage` → `contracts` + 支撑包；`usage` → `contracts`、`redact`；`platformai` → `config`、`contracts` + 支撑包；`daemon` → `contracts` + 支撑包 + 窄范围同级能力（`background`/`browser`/`harness` 辅助/`harness/delivery`/`platformai`/`preview`/`project` 路径辅助/`usage`/`workspace` 归档辅助），严禁直引 `storage`/`config`/`plugin`/`skills`/`mcpbridge`/`artifact`/`automation`/`computer`/`transport`/`supervisor` 及具体引擎驱动 | [核心运行时与持久化层](./docs/architecture/core-runtime.md) |
| 接入、宿主机控制与持久化自动化（`internal/config`、`internal/transport`、`internal/supervisor`、`internal/background`、`internal/browser`、`internal/computer`、`internal/automation`） | 宿主布局/多账号隔离、`0700`/`0600` 权限、多监听器/Direct TLS/Hub 中继/独立 Webhook、PGID/Job 进程树、多态后台终端与滚存日志、Browser 桥、本机单窗口 Computer Use 租约与纯 Go 自动化调度 | 均仅向下依赖 `contracts`、`gen/core/v1` 与支撑包（`background` 另依赖 `supervisor`；`supervisor` 零内部依赖）；全层严禁反向引入 `app`/`daemon`/`storage` | [接入与宿主机控制层](./docs/architecture/transport-access.md) |
| 执行引擎、MCP 网关、工作区与产物（`internal/harness`、`internal/mcpbridge`、`internal/skills`、`internal/project`、`internal/workspace`、`internal/artifact`） | 内生 `bamboo/`、`external/` 四原生引擎 + 24 款精选 ACP、`bgtrack/`、`delivery/`、聚合 MCP 网关、四级双通道 Skill、虚拟项目投影、Git/检查点/归档快照与独立 SHA-256 CAS 产物/统一评论内核 | 向下依赖 `contracts`、`gen/core/v1` 与支撑包；`harness` 另依赖 `supervisor`；`bamboo` 复用 `platformai`；`external` 复用 `config`（Claude/Codex 原生配置净化）、`harness/{bgtrack,delivery}` 与 `supervisor`；`project` 复用 `platformai`；`bgtrack` 严禁反引 `background`/`daemon`/`storage`/`automation`；`artifact` 严禁反引 `daemon`/`plugin`/`mcpbridge`/`storage` | [执行引擎、MCP 网关与工作区层](./docs/architecture/harness-mcp-skills.md) |
| 插件宿主与链接预览（`internal/plugin`、`pkg/pluginsdk`、`plugins/`、`internal/preview`） | 四类运行时插件宿主 v2、56 RPC 统一鉴权代理、多源市场 `market/`、外部导入 `importer/`、自包含外部 SDK、内置官方插件仓（`verdor-github`）与四重 SSRF 链接预览 | `plugin` → `contracts`、`plugin/{market,importer}`、`preview`、`pluginsdk`、`gen/{core,plugin}/v1` + 支撑包；`preview` → `gen/core/v1`、`redact`、`rpcerr`、`utility`（禁反引 `plugin`/`browser`）；`pluginsdk` 仅依赖 `gen/plugin/v1`；`plugins/` 仅依赖 `pluginsdk`、`gen/plugin/v1`（及单文件受限 `go-gh/v2/pkg/api`），零 `internal/*` 与 `os/exec` | [插件宿主与链接预览层](./docs/architecture/plugin-preview.md) |
| 内部共享支撑层（`internal/utility`、`internal/redact`、`internal/modelid`、`internal/updater`、`internal/runtimesnapshot`、`internal/i18n`、`internal/rpcerr`、`internal/modelcatalog`） | 通用路径/I/O、全仓幂等脱敏、模型前缀剥离、Ed25519 自更新、无状态快照投影、双语本地化、结构化 gRPC `ErrorInfo` 与 `models.dev` 目录缓存 | `utility`/`redact`/`modelid`/`updater` 零内部依赖；`runtimesnapshot` → `gen/core/v1`；`i18n` → `contracts`；`rpcerr` → `contracts`、`i18n`、`redact`；`modelcatalog` → `gen/core/v1`、`contracts`、`utility`；均严禁反向依赖上层业务包 | — |
| 协议生成层（`proto/`、`gen/`） | 唯一 Protobuf 契约源（`verdor.core.v1` 14 服务、`verdor.plugin.v1` 2 服务：22 + 56 RPC）与 `buf generate` 产物 | 零运行时实现依赖（被上层消费） | — |

## 跨层不变量

- **纯契约、开放边界与无环依赖**：`internal/contracts` 仅依赖 `gen/verdor/core/v1`（含 121 项 `ErrorReason`）；`pkg/pluginsdk` 与 `plugins/` 严禁导入任何 `internal/*`（`plugins/` 另禁 `os/exec`，由 `plugins/import_boundary_test.go` AST 静态拦截）；跨层装配与反转接线统一归口 `internal/app`（如 `plugin_adapters.go`、`automation_wiring.go`），禁止通过业务包互引制造环路。
- **协议单一真源与零 CGO 基线**：禁止手改 `gen/` 下 `.pb.go` / `_grpc.pb.go`；变更 `proto/` 后须用 `buf generate proto` 重新生成并同步至 `VerdorCLI`、`VerdorDesktop` 与 `VerdorMobile`；全仓坚守 `CGO_ENABLED=0` 纯 Go 基线与依赖库治理红线。
- **宿主机安全、路径上限与物理隔离**：`~/.verdor/daemon/` 私有目录 `0700`、敏感文件 `0600`（Windows 施加受保护 NTFS DACL），全链路拒绝符号链接与 Reparse Point；Unix UDS 及其临时接管路径严格 `< 100` UTF-8 字节；`ComputerService` 仅挂带 C3 内核对端校验的本机端点，严禁暴露给 Direct TLS 或 Hub Relay；通用 Webhook HTTP 监听与 `verdor.core.v1` 物理隔离；`internal/preview` 四重 SSRF 防护零豁免。
- **诚实降级、单写者持久化与防伪造身份**：`harness.Registry` 绝不静默切换其他引擎；`SQLiteStore` 固定单连接 + `writeMu` 串行写（Schema v35 只升不降），审批遵循 `WHERE status = 'pending'` 先决胜出；`mcpbridge` 仅监听 `127.0.0.1:0` 且仅信任 32 字节 Bearer Token 映射的 `sessionID`；`DirectTLSController` 与 `hubRelayController` 脱离 `publisherRequires`，远端异常绝不阻塞本机 UDS 启动。
- **常驻与 `--ephemeral` 边车分流**：常驻模式抢占 `HostLock` 后方发布 `endpoint.json` 并收敛陈旧后台任务；`--ephemeral` 强制非空 `--socket`，跳过主机锁、`endpoint.json`、Direct TLS、Hub 中继、常驻 Git 触发器与 Webhook 监听，并在 stdin EOF 或父 PID 变更时自动停机。

## 修改导航

- 改 CLI 分发、运行时装配、多会话 Actor、归档 v2、跨渠道接续、SQLite（v35）、配额调度或平台 AI：先读 [核心运行时与持久化层](./docs/architecture/core-runtime.md)。
- 改宿主机配置/多账号、UDS/Direct TLS/Hub 中继/独立 Webhook、进程树监管、后台终端、Browser/Computer Use 或持久化自动化：先读 [接入与宿主机控制层](./docs/architecture/transport-access.md)。
- 改内生 Bamboo、外部原生引擎与 24 款精选 ACP、`bgtrack`、MCP 网关、Skill 投射、虚拟项目、工作区 Git/检查点或产物 CAS/评论：先读 [执行引擎、MCP 网关与工作区层](./docs/architecture/harness-mcp-skills.md)。
- 改插件宿主 v2（gRPC/WASM/MCP/Assets/Builtin）、56 RPC 回调、多源市场、外部导入、`pkg/pluginsdk`、`plugins/` 或链接预览 SSRF 防护：先读 [插件宿主与链接预览层](./docs/architecture/plugin-preview.md)。
