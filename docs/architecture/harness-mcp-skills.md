# 执行引擎、MCP 网关、工作区与产物层

## 职责与入口

承担多执行引擎驱动路由与隔离适配（`internal/harness`：`Registry` / `StrategyDriver` / `RollbackCoordinator`；`internal/harness/delivery`；`internal/harness/bgtrack`：`Tracker` / `SafeFileTailer`；`internal/harness/bamboo` 内生引擎；`internal/harness/external` 四款外部原生引擎 Antigravity / Pi / Claude Code / Codex + 通用 ACP + 24 款精选原生态 ACP 目录/托管安装/认证 + 订阅配额只读探针）、单进程内嵌聚合 MCP 网关（`internal/mcpbridge`：`Server` / `Router` / `ExternalMCPPool` + 7 组内建工具）、四级双通道动态 Skill 发现与安全读取（`internal/skills`：`Registry`）、虚拟项目投影空间与工作区预设（`internal/project`：`Manager` / `ScopeArbiter` / `PathTranslator`）、工作区文件/Git/检查点/归档快照服务（`internal/workspace`：`Manager` / `CheckpointManager` / `WorkspaceServiceHandler`）以及独立 SHA-256 CAS 产物与统一评论领域内核（`internal/artifact`：`Service` / `CASStore` / `turnLockManager`）。

## 依赖与数据流

- 允许依赖方向（经 `go list` 实测验证）：
  - `internal/harness` → `gen/verdor/core/v1`、`internal/contracts`、`internal/supervisor`、`internal/utility`；
  - `internal/harness/delivery`、`internal/harness/bgtrack` → **仅** `gen/verdor/core/v1`、`internal/contracts`（零第三方运行时依赖）；
  - `internal/harness/bamboo` → `gen/verdor/core/v1`、`internal/contracts`、`internal/harness`、`internal/i18n`、`internal/modelcatalog`、`internal/platformai`、`internal/utility`（及 `bamboo-agent`、`bamboo-messages`）；
  - `internal/harness/external` → `gen/verdor/core/v1`、`internal/config`（仅复用 Claude/Codex 原生配置模型提取与白名单/TOML 净化辅助）、`internal/contracts`、`internal/harness`、`internal/harness/bgtrack`、`internal/harness/delivery`、`internal/i18n`、`internal/modelid`、`internal/supervisor`、`internal/utility`（及 `coder/acp-go-sdk`）；
  - `internal/mcpbridge` → `gen/verdor/core/v1`、`internal/contracts`、`internal/utility`；
  - `internal/skills` → `internal/contracts`、`internal/utility`；
  - `internal/project` → `gen/verdor/core/v1`、`internal/contracts`、`internal/i18n`、`internal/platformai`（只读命名/简介建议）、`internal/utility`；
  - `internal/workspace` → `gen/verdor/core/v1`、`internal/contracts`、`internal/redact`、`internal/rpcerr`、`internal/utility`（及 `go-gitdiff`、`fsnotify`、`gitignore`）；
  - `internal/artifact` → `gen/verdor/core/v1`、`internal/contracts`、`internal/i18n`、`internal/rpcerr`。
- 禁止反向依赖：上述模块互不形成同级强耦合与环路——`internal/harness/bgtrack` 严禁引入 `internal/background`、`internal/daemon`、`internal/storage` 或 `internal/automation`；`internal/artifact` 严禁反向引入 `internal/daemon`、`internal/plugin`、`internal/mcpbridge` 或 `internal/storage`；`internal/mcpbridge` 不直接依赖 `plugin`/`daemon`/`artifact`/`automation`/`browser`/`computer`；`internal/skills` 不直接依赖 `project`/`plugin`；跨模块协作均经 `internal/contracts` 接口在 `internal/app` 装配。
- 数据流：`SessionActor` → `harness.Registry.OpenSession` → 内生 Bamboo 或外部引擎（携带 `mcpbridge.Server` 每会话 32 字节临时 Bearer Token 连回 `127.0.0.1:0/mcp`）→ `mcpbridge.Router` 分发至 7 组内建工具（Skill、会话标签、产物与评论、自动化、Browser Use、Computer Use、项目改名提案）、插件 `plugin__*` 工具或跨会话单实例复用的 `ExternalMCPPool`；后台命令观测经 `bgtrack.Tracker` 归约上报，产物/评论读写直落 `artifact.Service` + `CASStore`。

## 边界约束

- **零静默降级、原生隔离与 24 款精选 ACP 白名单**：`harness.Registry.OpenSession` 严格按 `HarnessKind` 与 `providerID` 路由，不可用或被 `settings.json` 禁用时显式报错，绝不私自切换其他引擎；Claude Code、Codex 与 Pi 必须走各自原生协议适配器，严禁收录进 `external/acp_catalog.go` 的 24 款精选原生态 ACP 目录；托管安装仅消费白名单载体且绝不静默后台下载；长 JSON/SSE 帧必须用 `ReadLineFrames`/`ReadSSEFrames` 禁默认 64 KiB `bufio.Scanner`；违反可在 `internal/harness/registry_test.go`、`internal/harness/external/acp_catalog_test.go`、`acp_installer_test.go` 检出。
- **ACP 复用池锁序与子代理沙箱交集**：共享 ACP 进程池仅允许 `ACPBucketKey` 不可热变属性完全一致的会话复用，严格遵守 `acpMuxPool.mu -> acpMuxConnection.mu -> acpSession.mu` 锁序且持锁期禁发 RPC/启进程；外部子代理每次 FS 回调须实时与父会话最新 `sandboxAllowedRoots` 求交集；违反可在 `internal/harness/external/acp_pool_rotation_test.go`、`acp_driver_test.go` 检出。
- **`bgtrack` 分层红线、10s 晋升与安全采尾**：`internal/harness/bgtrack` 严禁依赖 `background`/`daemon`/`storage`/`automation`；常规命令默认经 64 KiB 预缓冲 + 10s 晋升门禁防刷屏，遵循 `SourceACPManaged > SourceProtocolNative > SourceToolObserved` 三级去重并严格排除子代理；外部观测任务强制只读（仅活跃绑定 `ExternalTaskId` 的 Claude Code 开放协议直停 `stop_task`）；`SafeFileTailer` 经 `os.OpenRoot` 逐段 `Lstat` 确认常规文件并阻断软链逃逸/FIFO/设备文件；违反可通过 `go list -f '{{.Imports}}' ./internal/harness/bgtrack` 及 `internal/harness/bgtrack/tracker_test.go`、`safe_tail_test.go` 检出。
- **MCP 网关防伪身份与审批无逃逸**：`mcpbridge.Server` 固定监听 `127.0.0.1:0`、单请求硬限 4 MiB，缺失/无效 32 字节 Bearer Token 未读体即返 HTTP 401，`Router` 仅信任 Token 映射的 `sessionID`（及可选轮次 Token）并忽略模型自报 `session_id`；带 `RequiresApproval` 的工具在 `Router` 与 `ExternalMCPPool` 均强制经过 `ToolApprovalHook`；`verdor_artifact_*`/`verdor_comment_*` 强校验会话/项目归属，`verdor_manage_session_tags` 固定 `origin="ai"` 防自激；违反可在 `internal/mcpbridge/mcpbridge_test.go`、`artifact_tools_security_test.go`、`dmn02_artifact_isolation_test.go` 检出。
- **Skill 沙盒读取与通道分离**：按「会话覆盖 > 活跃挂载仓 > 全局目录 > 已启用插件」四级发现；通道 A 仅向虚拟投影 `.agents/skills/<name>` 投射单层软链/免提权 NTFS Junction 并经 `Lstat` 单层摘除，绝不污染真实仓库；通道 B 增量索引上限 32 条禁塞正文；`ReadSkill` 经 `os.OpenRoot` 仅放行已启用项且单次硬限 256 KiB；违反可在 `internal/skills/skills_test.go` 检出。
- **虚拟项目投影、防自环与写锁保护**：`~/.verdor/daemon/p/<project_hash>/` 始终保持真实目录稳定 inode，仅子挂载为原子软链/NTFS Junction；严禁登记/挂载 `~/.verdor/` 内部或其祖先目录；`SwitchMountWorktree`/`DetachProjectMount` 在 `force=false` 时受活跃 Turn 写锁拦截，归档与工作区追加遵循固定锁序 `topoMu -> SessionBindingGuard` 且禁止 SubSession 套用工作区预设；违反可在 `internal/project/scope_arbiter_test.go`、`project_test.go`、`archive_test.go`、`presets_test.go` 检出。
- **Git 无交互、内部引用隔离与检查点/归档安全**：`internal/workspace` 所有 `git` 子进程强制 `GIT_TERMINAL_PROMPT=0` + `LC_ALL=C`，只读历史/对比加 `--no-optional-locks`；严禁移除主 Worktree，严禁外部暴露或访问 `refs/verdor/*` 及 `-` 选项注入；`CheckpointManager` 经临时 `GIT_INDEX_FILE` 实现零暂存区污染双树快照；外部文件读取与本机技能扫描经 `os.OpenRoot` 拒绝软链与非常规文件；macOS 目录监听对齐 `/tmp ↔ /private/tmp`；违反可在 `internal/workspace/git_ops_test.go`、`git_history_test.go`、`git_compare_test.go`、`checkpoint_test.go`、`archive_v2_test.go`、`watcher_test.go` 检出。
- **产物 CAS 隔离、Turn 锁与评论永不丢失**：`internal/artifact` 严禁反引 `daemon`/`plugin`/`mcpbridge`/`storage`；`CASStore` 强制 `0700`/`0600` 与 `os.OpenRoot` 拒软链，路径与体量受单文件 20 MiB / 总版本 64 MiB / 256 文件及禁 `_verdor` 前缀限制；内置 `document` 仅放行魔数校验图片并拦截外链与危险 HTML；Turn 占用锁（5 分钟惰性过期）仅阻断他端/直编覆盖永不阻塞读评；评论跨版本重锚全失配时保留原文并标记 `missing=true`；违反可通过 `go list -f '{{.Imports}}' ./internal/artifact` 及 `internal/artifact/artifact_test.go`、`security_regression_test.go` 检出。

## 验证

- 执行 `go test ./internal/harness/... ./internal/mcpbridge/... ./internal/skills/... ./internal/project/... ./internal/workspace/... ./internal/artifact/...` 及 `go list -f '{{.Imports}}' ./internal/harness/bgtrack ./internal/artifact`，预期全部通过且无任何违禁反向依赖。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [harness 知识索引](../../internal/harness/INITDEEP.md)
- [mcpbridge 知识索引](../../internal/mcpbridge/INITDEEP.md)
- [skills 知识索引](../../internal/skills/INITDEEP.md)
- [project 知识索引](../../internal/project/INITDEEP.md)
- [workspace 知识索引](../../internal/workspace/INITDEEP.md)
- [artifact 知识索引](../../internal/artifact/INITDEEP.md)
