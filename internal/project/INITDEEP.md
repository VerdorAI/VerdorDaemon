<!-- init-deep:synced@03c201b -->

# project · 知识索引

## 概述

实现 `VerdorDaemon` 的虚拟项目投影空间（`~/.verdor/daemon/p/<project_hash>/`）、设置项目库白名单管理（`registered_repos`）、跨平台原子挂载/热切 Worktree 原语、双向路径转义（`PathTranslator`）与范围仲裁（`ScopeArbiter`）。

## 目录结构

```text
internal/project/
├── doc.go              # 包级契约：投影布局、跨平台挂载原语与安全红线
├── manager.go          # Manager：Repo 登记、虚拟项目拓扑增删与活跃写锁检查
├── link_unix.go        # Unix 原子挂载/热切（os.Symlink + os.Rename，os.Lstat 校验摘除）
├── link_windows.go     # Windows NTFS Directory Junction 原地重解析点改写
├── scope_arbiter.go    # ScopeArbiter：防越权真根鉴权与挂载范围仲裁
├── translator.go       # PathTranslator：虚拟投影路径与真实仓库路径双向转义
├── health.go           # 挂载健康巡检
└── *_test.go           # 管理器、范围仲裁、路径转义与回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改 Repo 白名单与虚拟项目拓扑 | `manager.go` | SQLite 为唯一真源，`.verdor-project.json` 为只读快照 |
| 调整 Unix/Windows 挂载与热切 | `link_unix.go` / `link_windows.go` | 保持父 `<project_hash>/` inode 不变 |
| 修改路径权限判定与防穿越 | `scope_arbiter.go` | `ResolveAuthorizedMountPath` 配合 `os.OpenRoot` |
| 排查虚拟/真实路径映射 | `translator.go` | 双向路径转义与跨端展示映射 |

## 约定

- 父目录 `~/.verdor/daemon/p/<project_hash>/` 始终为真实目录，仅子目录 `<mount_alias>` 为软链或 NTFS Directory Junction，使会话中子进程握持的父目录 inode 稳定；
- 严禁登记或挂载 `~/.verdor/` 内部目录及包含 `RootDir` / `ProjectsDir` 的祖先目录（如 `$HOME` 或磁盘根），杜绝自环；
- `SwitchMountWorktree` 与 `DetachProjectMount` 在 `force=false` 时必须检查活跃 Turn 写锁回调，命中活跃写入返回 `contracts.ErrPreconditionFailed`；
- 投影根目录只维护只读诊断快照 `.verdor-project.json`，禁止生成 `.verdor-workspace.md`。

## 反模式

- 摘除挂载时未经 `os.Lstat`（或 `FILE_ATTRIBUTE_REPARSE_POINT`）检查而直接递归删除目录；
- 在非 NTFS/UNC 环境失败时静默拷贝仓库目录代替挂载。

## 调试路径

1. **挂载热切被拒绝** → 检查是否存在活跃 Turn 写锁或未传入 `force=true`；
2. **路径访问被 `ScopeArbiter` 拦截** → 确认路径位于 `status == "active"` 挂载内且无 `..` 穿越；
3. **测试验证** → 运行 `go test ./internal/project/...`。
