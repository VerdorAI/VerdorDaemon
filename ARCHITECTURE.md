# VerdorDaemon · 架构总览

## 系统边界

接收来自 `VerdorCLI`、`VerdorDesktop`（含纯 Web）的 `verdor.core.v1` gRPC 请求与本机 `~/.verdor/daemon/` 配置，内部编排外部 AI 执行引擎（ACP / Antigravity / Pi）、MCP 服务与插件，产出持久化会话状态、流式事件、工作区变更、虚拟项目投影与受管 PTY 输出。

## 层级与依赖方向

| 层级 | 职责 | 依赖方向 | 详细约束 |
| --- | --- | --- | --- |
| 入口与运行时装配（`cmd/verdor`、`internal/app`） | CLI 四模式分发、生命周期装配、`daemon.lock` 与 `endpoint.json` | → 核心运行时、接入控制、引擎扩展、插件预览、纯契约 | [核心运行时与持久化层](./docs/architecture/core-runtime.md) |
| 核心运行时与持久化（`internal/daemon`、`internal/storage`、`internal/contracts`） | 单会话 Actor、HITL 审批仲裁、通知总线与单连接 SQLite WAL | `daemon`/`storage` → `contracts`（`daemon` 不直接依赖其余实现包） | [核心运行时与持久化层](./docs/architecture/core-runtime.md) |
| 接入与宿主机控制（`internal/config`、`internal/transport`、`internal/supervisor`、`internal/background`） | 宿主配置/权限、UDS/TLS1.3 监听、PGID/Job 进程树与 PTY 宿主 | → `contracts`（`supervisor` 零内部依赖） | [接入与宿主机控制层](./docs/architecture/transport-access.md) |
| 引擎、MCP 与工作区（`internal/harness`、`internal/mcpbridge`、`internal/skills`、`internal/project`、`internal/workspace`、`internal/artifact`） | 外部驱动路由、内嵌 MCP 网关、Skill 双通道、虚拟项目、Git/FS 与独立 SHA-256 CAS 产物/统一评论领域内核 | → `contracts`（`harness` / `external` 另依赖 `supervisor`；`artifact` 严禁反向引入 `daemon`/`plugin`/`mcpbridge`） | [执行引擎、MCP 网关与工作区层](./docs/architecture/harness-mcp-skills.md) |
| 插件宿主与链接预览（`internal/plugin`、`pkg/pluginsdk`、`plugins/`、`internal/preview`） | gRPC/WASM/MCP/Builtin 插件宿主、外部 Go SDK、内置插件仓（如 `verdor-github`）与 SSRF 链接预览 | `plugin` → `contracts`、`preview`、`pluginsdk`；`plugins/` 与 `pluginsdk` 零 `internal/*` 依赖 | [插件宿主与链接预览层](./docs/architecture/plugin-preview.md) |
| 内部共享能力（`internal/utility`、`internal/modelid`、`internal/runtimesnapshot`） | 通用字符串、路径与有限 I/O；模型标识规则；实时事件与回放的快照投影 | `utility` 和 `modelid` 不依赖业务包；`utility` 的 Windows 系统调用单独按平台编译。`runtimesnapshot` 仅依赖协议及 protobuf 运行时，不持有会话状态 | — |
| 协议生成层（`proto/`、`gen/`） | 唯一 Protobuf 契约源与 `buf generate` 产物 | 零运行时实现依赖（被上层消费） | — |

## 跨层不变量

- **契约与 SDK 单向隔离**：`internal/contracts` 仅依赖 `gen/verdor/core/v1`；`pkg/pluginsdk` 仅依赖 `gen/verdor/plugin/v1`，严禁引入 `internal/*`；`internal/daemon` 仅经 `contracts` 接口与 `storage`/`config`/`harness`/`plugin`/`project`/`skills`/`mcpbridge` 协作（由 `internal/app` 装配）。
- **协议单一真源**：禁止手改 `gen/` 下 `.pb.go` / `_grpc.pb.go`；修改 `proto/` 后须用 `buf generate proto` 重生并同步 `VerdorCLI` 与 `VerdorDesktop`。
- **宿主机安全与路径边界**：`~/.verdor/daemon/` 私有目录 `0700`、敏感文件 `0600`、拒绝符号链接；UDS 路径及临时接管路径严格 `< 100` UTF-8 字节；`internal/preview` 四重 SSRF 防护无豁免。
- **诚实降级与无竞态**：`harness.Registry` 绝不静默切换其他引擎；`SQLiteStore` 固定单连接 + `writeMu` 串行写，审批裁决遵循 `WHERE status = 'pending'` 先决胜出；`mcpbridge` 仅信任每会话 32 字节 Bearer Token 映射的 `sessionID`。

## 修改导航

- 改多会话 Actor、审批仲裁、`--ephemeral` 装配或 SQLite 存储：先读 [核心运行时与持久化层](./docs/architecture/core-runtime.md)。
- 改宿主机目录布局、权限检查、UDS/TLS 传输、进程树回收或 PTY：先读 [接入与宿主机控制层](./docs/architecture/transport-access.md)。
- 改 ACP/Antigravity/Pi 引擎、MCP 网关、Skill 投射、虚拟项目挂载或 Git Worktree：先读 [执行引擎、MCP 网关与工作区层](./docs/architecture/harness-mcp-skills.md)。
- 改插件宿主（gRPC/WASM/MCP）、`pkg/pluginsdk` 或链接预览 SSRF 防护：先读 [插件宿主与链接预览层](./docs/architecture/plugin-preview.md)。
