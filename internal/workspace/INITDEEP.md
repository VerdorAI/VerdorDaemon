<!-- init-deep:synced@eeb7f31 -->

# workspace · 知识索引

## 概述

负责工作区根目录路径校验、`@mention` 文件模糊补全、Git 状态查询与 Worktree 生命周期隔离管理、基础技能目录扫描、目录变更监听（含 macOS Darwin 别名规范化）以及 `WorkspaceService` gRPC 处理器。

## 目录结构

```text
internal/workspace/
├── doc.go              # 包级契约：路径验证、补全上限与 Git/Worktree 隔离边界
├── manager.go          # Manager：ValidateRoot 与核心服务组合
├── fs.go               # CompleteMention（限深 12 / 20000 条 / 默认 50 上限 500）
├── git.go              # GitStatus / IsDirty / CreateWorktree / RemoveWorktree
├── watcher.go          # 目录变更监听调度（watcher_darwin.go / watcher_fsnotify.go）
├── grpc_handler.go     # WorkspaceServiceHandler 与按能力过滤 ListCommands
└── *_test.go           # 文件系统、Git、项目根、技能 RPC 与监听测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改根目录校验或符号链接解析 | `manager.go` | `ValidateRoot` 拒绝相对路径，不存在返回 `ErrNotFound` |
| 调整 `@mention` 过滤与排序 | `fs.go` | 跳过 `.git`/`node_modules`/`target` 等噪声目录 |
| 调整 Git Worktree 创建与移除 | `git.go` | 强制 `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C` |
| 排查 macOS 路径别名通知不一致 | `watcher_darwin.go` / `watcher.go` | 如 `/tmp` 与 `/private/tmp` 规范路径对齐 |
| 调整工作区 gRPC 接口 | `grpc_handler.go` | 注入 `CapabilitiesResolver` 过滤斜杠命令 |

## 约定

- 所有 Git 命令必须携带 `ctx` 并注入 `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C`；非 Git 目录调用 `GitStatus` 优雅返回 `IsGitRepo=false`；
- `CreateWorktree` 拒绝空分支名、含 `..` 或 `-` 开头分支名，默认创建于主仓库父目录 `.verdor-worktrees/<repo>-<branch>`；
- `RemoveWorktree` 禁止移除主 Worktree，且 `force=false` 遇未提交/未追踪改动时返回 `contracts.ErrDirtyWorktree`。

## 反模式

- 未经 `ValidateRoot` 规范化路径直接建立 `WatchWorkspaceDirs` 监听——在 macOS `/tmp` 等软链别名下会导致通知路径与客户端不匹配；
- 执行 `git` 命令时不禁用终端交互提示，导致守护进程协程在认证弹窗处永久挂起。

## 调试路径

1. **macOS 下文件监听未触发前端刷新** → 核查 `watcher_darwin.go` 是否将输入路径规范化为真实路径并与回包对齐；
2. **`@mention` 候选缺失** → 检查是否被 `fs.go` 噪声目录清单跳过或超出 20000 条目遍历预算；
3. **测试验证** → 运行 `go test ./internal/workspace/...`。
