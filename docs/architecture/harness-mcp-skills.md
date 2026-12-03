# 执行引擎、MCP 网关与工作区层

## 职责与入口

承担外部执行引擎驱动调度（`internal/harness` + `internal/harness/external`）、内嵌聚合 MCP 网关（`internal/mcpbridge`）、双通道动态 Skill 发现与安全读取（`internal/skills`）、虚拟项目投影空间（`internal/project`）及工作区 Git/文件服务（`internal/workspace`）。

## 依赖与数据流

- 允许依赖方向：`internal/harness` → `internal/contracts`、`internal/supervisor`、`gen/verdor/core/v1`；`internal/harness/external` → `internal/contracts`、`internal/harness`、`internal/supervisor`；`internal/mcpbridge`、`internal/skills` → `internal/contracts`；`internal/project`、`internal/workspace` → `internal/contracts`、`gen/verdor/core/v1`。
- 禁止反向依赖：上述模块不互相直接强耦合（如 `skills` 不直接依赖 `project`，`mcpbridge` 不直接依赖 `plugin` 或 `daemon`），跨模块能力通过 `internal/contracts` 接口在 `internal/app` 装配。
- 数据流：`SessionActor` → `harness.Registry.OpenSession` → 外部驱动（ACP / Antigravity / Pi）携带 `mcpbridge.Server` 每会话临时 Bearer Token 连回 `127.0.0.1:0/mcp` → `mcpbridge.Router` 分发至内置 Skill 工具、插件工具或复用外部 MCP 池（`ExternalMCPPool`）。

## 边界约束

- **零静默引擎降级**：`harness.Registry.OpenSession` 严格按请求的 `HarnessKind` 路由，目标引擎不可用或被 `settings.json` 禁用时显式报错，绝不私自切换其他引擎；违反可在 `internal/harness/registry_test.go` 检出。
- **MCP 会话令牌防伪造**：`mcpbridge.Server` 仅监听 `127.0.0.1:0` 且强制校验每会话 32 字节 Bearer Token（缺失/无效直接 HTTP 401，不读取请求体），`Router` 仅信任 Token 映射的 `sessionID` 并忽略模型自报 `session_id`；违反可在 `internal/mcpbridge/mcpbridge_test.go` 检出。
- **Skill 沙盒读取与通道分离**：`skills.Registry.ReadSkill` 仅放行当前会话启用项并经 Go `os.OpenRoot(skillDir)` 读取，单次上限 256 KiB；通道 A 仅向虚拟项目投影 `.agents/skills/<name>` 投射单层软链/NTFS Junction，绝不污染真实仓库；违反可在 `internal/skills/skills_test.go` 检出。
- **虚拟项目投影与写锁保护**：`~/.verdor/daemon/p/<project_hash>/` 父目录始终为真实目录，子挂载使用原子软链或 NTFS Directory Junction；禁止登记/挂载 `~/.verdor/` 内部或包含它的祖先目录；`SwitchMountWorktree`/`DetachProjectMount` 在 `force=false` 时受活跃 Turn 写锁拦截；违反可在 `internal/project/scope_arbiter_test.go` 与 `project_test.go` 检出。
- **Git 无交互与 Worktree 隔离**：`internal/workspace` 所有 `git` 子进程强制 `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C`，禁止移除主 Worktree，且 `WatchWorkspaceDirs` 在 macOS 对路径别名做规范化对齐；违反可在 `internal/workspace/git_ops_test.go` 与 `watcher_test.go` 检出。

## 验证

- 执行 `go test ./internal/harness/... ./internal/mcpbridge/... ./internal/skills/... ./internal/project/... ./internal/workspace/...`，预期全部通过。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [harness 知识索引](../../internal/harness/INITDEEP.md)
- [project 知识索引](../../internal/project/INITDEEP.md)
- [workspace 知识索引](../../internal/workspace/INITDEEP.md)
