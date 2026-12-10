<!-- init-deep:synced@03c201b -->

# workspace · 知识索引

## 概述

负责工作区根目录路径校验、`@mention` 文件模糊补全、工作区目录浏览及受控文件/工作区外临时文件只读预览（`ReadWorkspaceFile` / `ReadExternalFile`）、Git 状态查询与 Worktree 生命周期隔离管理、单飞合并与 TTL 缓存的 Git 异步预热（`gitCache`）、宿主统一工作区文件双树检查点引擎（`CheckpointManager`，零暂存区污染快照、外部手改漂移检测、集合差安全还原与 Unified Diff）、基础技能目录扫描、目录变更监听（含 macOS Darwin 别名规范化）以及 `WorkspaceService` gRPC 处理器。

## 目录结构

```text
internal/workspace/
├── doc.go              # 包级契约：路径验证、补全上限与 Git/Worktree 隔离边界
├── manager.go          # Manager：ValidateRoot、目录监听与核心服务组合
├── fs.go               # CompleteMention、ListDirectory、ReadWorkspaceFile 与 ReadExternalFile
├── git.go              # GitStatus / IsDirty / CreateWorktree / RemoveWorktree
├── git_cache.go        # gitCache：活跃监听工作区的单飞合并、TTL 快照缓存与变更失效重热
├── checkpoint.go       # CheckpointManager：三拓扑双树检查点、外部漂移检测、os.OpenRoot 集合差还原与 Unified Diff
├── watcher.go          # 目录变更监听调度（watcher_darwin.go / watcher_fsnotify.go）
├── grpc_handler.go     # WorkspaceServiceHandler 与按能力过滤 ListCommands / Skill 映射
└── *_test.go           # 文件系统、外部文件读取、Git 缓存、项目根、技能 RPC 与监听测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改根目录校验或符号链接解析 | `manager.go` | `ValidateRoot` 拒绝相对路径，不存在返回 `ErrNotFound` |
| 调整 `@mention`、目录列举或文件预览 | `fs.go` | 跳过噪声目录；256 KiB UTF-8 安全分页与 2 MiB 位图上限；`ReadExternalFile` 只读外部常规文件 |
| 调整 Git Worktree 创建与移除 | `git.go` | 强制 `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C` |
| 调整 Git 状态/Worktree 缓存与重热 | `git_cache.go` | 仅对存在活跃监听的工作区启用短期 TTL（3s/5s），变更即时失效 |
| 调整工作区文件检查点、集合差还原或 Diff | `checkpoint.go` | 临时 `GIT_INDEX_FILE` 零污染双树冻结、`os.OpenRoot` 安全还原与 `refs/verdor/checkpoints/*` GC |
| 排查 macOS 路径别名通知不一致 | `watcher_darwin.go` / `watcher.go` | 如 `/tmp` 与 `/private/tmp` 规范路径对齐并触发缓存失效 |
| 调整工作区 gRPC 接口 | `grpc_handler.go` | 注入 `CapabilitiesResolver` 与 `SessionSkillContextResolver` |

## 约定

- 所有 Git 命令必须携带 `ctx` 并注入 `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C`；非 Git 目录调用 `GitStatus` 优雅返回 `IsGitRepo=false`；
- `CreateWorktree` 拒绝空分支名、含 `..` 或 `-` 开头分支名，默认创建于主仓库父目录 `.verdor-worktrees/<repo>-<branch>`；
- `RemoveWorktree` 禁止移除主 Worktree，且 `force=false` 遇未提交/未追踪改动时返回 `contracts.ErrDirtyWorktree`；
- `ReadExternalFile` 支持宿主机绝对路径与 `~/` 展开，通过 `os.OpenRoot(filepath.Dir(resolved))` 打开常规文件并严格拒绝目录、设备与 FIFO 等特殊文件；
- `gitCache` 仅向处于活跃监听态的工作区提供 TTL 缓存；未监听目录每次实时计算以防漏感知外部变动。

## 反模式

- 未经 `ValidateRoot` 规范化路径直接建立 `WatchWorkspaceDirs` 监听——在 macOS `/tmp` 等软链别名下会导致通知路径与客户端不匹配；
- 执行 `git` 命令时不禁用终端交互提示，导致守护进程协程在认证弹窗处永久挂起；
- 对未开启监听的工作区强行返回过期的 `gitCache` 快照。

## 调试路径

1. **macOS 下文件监听未触发前端刷新** → 核查 `watcher_darwin.go` 是否将输入路径规范化为真实路径并与回包对齐；
2. **`@mention` 候选缺失** → 检查是否被 `fs.go` 噪声目录清单跳过或超出 20000 条目遍历预算；
3. **Git 状态疑似延迟刷新** → 检查 `watcher.go` 通知是否触发了 `gitCache` 代次失效重热；
4. **测试验证** → 运行 `go test ./internal/workspace/...`。
