<!-- init-deep:synced@34d452a -->

# workspace · 知识索引

## 概述

负责工作区根目录规范校验、`@mention` 文件模糊补全、工作区目录浏览与受控文件/外部文件只读预览（`ReadWorkspaceFile` / `ReadExternalFile`）、Git 状态与 Worktree 安全生命周期管理、单飞合并与短 TTL `gitCache` 异步预热、只读 Git 提交历史分页与引用三点对比（`ListGitCommits` / `CompareGitRefs`）、宿主统一工作区文件双树检查点引擎（`CheckpointManager`）、会话归档 v2 四阶段风险预检与 30 天快照安全封装/恢复（`archive*.go`）、文件级 Diff 增量实时回调（`diff_callback.go`）、本机与 Git 技能安全扫描导入（`skill_import.go`）、多客户端并集隔离目录监听（含 macOS Darwin 规范路径对齐）以及 `WorkspaceService` gRPC 处理器。

## 目录结构

```text
internal/workspace/
├── doc.go                                # 包级契约：路径校验、补全上限、Git 无交互与检查点红线
├── manager.go                            # Manager：ValidateRoot、目录监听调度与核心子模块组合
├── fs.go                                 # CompleteMention、ListDirectory、ReadWorkspaceFile 与 ReadExternalFile
├── git.go / git_cache.go                 # GitStatus（含未推送提交与 Worktree 拓扑标志）、Create/RemoveWorktree 与单飞 TTL gitCache
├── git_history.go / git_compare.go       # ListGitCommits（--no-optional-locks、排 refs/verdor/*）与 CompareGitRefs（三点对比）
├── checkpoint.go                         # CheckpointManager：临时 GIT_INDEX_FILE 零污染双树快照、外部漂移检测、os.OpenRoot 集合差还原与影子裸库长路径压缩
├── archive.go / archive_inspect.go / archive_store.go / archive_restore.go / archive_verify.go
│                                         # 会话归档 v2 四阶段风险预检、受控 ArchiveSnapshotError 分类、补丁/快照落盘验证与恢复
├── diff_callback.go                      # NotifyDiffChanged：工作区文件/Git 变更防抖合并计算单文件 Diff 经 CallbackService 推送
├── skill_import.go / skill_perm_unix.go / skill_perm_windows.go
│                                         # ScanLocalSkills（~/.agents/claude/codex/workspace 拒软链 os.OpenRoot）与 Git 技能安全导入
├── watcher.go / watcher_darwin.go / watcher_fsnotify.go
│                                         # 多客户端并集目录监听隔离、macOS /tmp -> /private/tmp 规范路径对齐与缓存失效
├── grpc_handler.go                       # WorkspaceServiceHandler、CapabilitiesResolver 命令过滤与 Skill RPC
└── *_test.go                             # 文件预览、Git 历史/对比/Worktree 安全、检查点、归档 v2、Diff 回调、技能导入与监听隔离测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改根目录校验或符号链接解析 | `manager.go` | `ValidateRoot` 拒绝相对路径，不存在返回 `ErrNotFound` |
| 调整 `@mention`、目录列举或文件预览 | `fs.go` | 跳噪声目录，上限深度 12 / 20000 条目；`ReadExternalFile` 经 `os.OpenRoot` 只读常规文件 |
| 调整 Git 状态、Worktree 参数安全边界或缓存 | `git.go` / `git_cache.go` | 强制 `GIT_TERMINAL_PROMPT=0` + `LC_ALL=C`；仅活跃监听目录启用短 TTL |
| 调整只读 Git 提交历史或三点引用对比 | `git_history.go` / `git_compare.go` | 强制 `--no-optional-locks`、拦截 `-` 选项注入与 `refs/verdor/*` 内部命名空间 |
| 调整工作区文件检查点、还原或 Windows 长路径 | `checkpoint.go` | 临时 `GIT_INDEX_FILE` 零暂存区污染、压缩影子裸库路径 + `core.longpaths` |
| 调整会话归档 v2 预检、快照封装或恢复 | `archive*.go` | 单文件 2 MiB / 补丁 16 MiB 上限、`ArchiveSnapshotError` 映射统一 `ErrorReason` |
| 调整文件级 Diff 增量推送 | `diff_callback.go` | 无订阅端零开销短路，防抖合并异步推送 `WorkspaceDiffChangedCallback` |
| 调整本机/Git 技能扫描与安全导入 | `skill_import.go` / `skill_perm_*.go` | 256 KiB 单文件 / 4 MiB 总量 / 256 文件上限，逐层 `Lstat` 拒软链 |
| 排查多端目录监听隔离或 macOS 路径别名 | `watcher*.go` | 多客户端并集隔离，macOS 规范化 `/tmp` ↔ `/private/tmp` |

## 约定

- **Git 无交互与只读锁隔离**：所有 `git` 命令携带 `ctx` 并注入 `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C`；历史与对比只读命令强制使用 `--no-optional-locks`；非 Git 目录 `GitStatus` 优雅返回 `IsGitRepo=false`；
- **Worktree 与引用安全边界**：`CreateWorktree` 校验参数与路径边界、拒绝空/`..`/`-` 开头分支；`RemoveWorktree` 禁止移除主 Worktree，且 `force=false` 遇脏工作树返回 `contracts.ErrDirtyWorktree`；对外历史/对比严禁暴露或访问 `refs/verdor/*` 内部检查点与归档引用；
- **文件读取与导入防逃逸**：`ReadExternalFile` 与 `ScanLocalSkills` 经 `os.OpenRoot` 打开常规文件并拒绝符号链接、Reparse Point、目录、FIFO 与设备文件；
- **归档快照结构化归因**：归档预检与捕获失败统一返回携带受控分类的 `*ArchiveSnapshotError`，映射为标准 `ErrorReason`（嵌套仓库、超限补丁、冲突、未出生 HEAD 等），绝不依赖英文文案匹配；
- **缓存新鲜度守卫**：`gitCache` 仅向存在活跃监听的工作区提供短 TTL 快照，未监听目录每次实时计算。

## 反模式

- 未经 `ValidateRoot` 规范化路径直接建立 `WatchWorkspaceDirs` 监听（在 macOS `/tmp` 别名下导致路径失配）；
- 执行 `git` 命令时遗漏 `GIT_TERMINAL_PROMPT=0` 或在只读历史查询中遗漏 `--no-optional-locks`；
- 允许外部输入把 `refs/verdor/*` 或 `-` 开头参数传入 `CompareGitRefs` / `ListGitCommits` / `CreateWorktree`；
- 在无订阅端时为每次文件变动无条件计算全量单文件 Diff。

## 调试路径

1. **归档预检或快照失败** → 查看 `ArchiveSnapshotError.ErrorReason()` 定位嵌套仓库、符号链接父目录、超 16 MiB 补丁或合并冲突；
2. **macOS 下文件监听或 Diff 回调未刷新** → 核查 `watcher_darwin.go` 规范路径对齐及 `diff_callback.go` 订阅端注册状态；
3. **Windows 下检查点路径超长失败** → 核查 `checkpoint.go` 压缩影子裸库路径与 `core.longpaths` 配置；
4. **测试验证** → 运行 `go test ./internal/workspace/...`。
