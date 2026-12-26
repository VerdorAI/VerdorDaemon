<!-- init-deep:synced@34d452a -->

# project · 知识索引

## 概述

实现 `VerdorDaemon` 的虚拟项目投影空间（`~/.verdor/daemon/p/<project_hash>/`）、设置项目库白名单管理（`registered_repos`）、跨平台原子挂载/热切 Worktree 原语、双向路径转义（`PathTranslator`）、SubSession 范围仲裁（`ScopeArbiter`）、工作区预设管理与独占主对话批量追加（`WorkspacePresetManager` / `WorkspaceAdder`）、项目归档与投影恢复、`.git` 元数据探测与 GitHub 组织图标安全缓存以及无工具平台 AI 项目命名/简介建议。

## 目录结构

```text
internal/project/
├── doc.go                  # 包级契约：投影布局、跨平台挂载原语、写锁与防自环红线
├── manager.go              # Manager：Repo 白名单登记、虚拟项目拓扑增删与活跃写锁检查
├── link_unix.go            # Unix 原子挂载/热切（os.Symlink + os.Rename，os.Lstat 校验单层摘除）
├── link_windows.go         # Windows NTFS Directory Junction 原地重解析点改写（FSCTL_SET_REPARSE_POINT）
├── scope_arbiter.go        # ScopeArbiter：可取消信号量锁、防越权真根鉴权与挂载范围仲裁
├── translator.go           # PathTranslator：虚拟投影路径与真实仓库路径双向转义
├── health.go               # CheckMountsHealth：挂载健康巡检
├── archive.go              # WithStableArchiveTopology、ArchiveProjectProjection 与 RestoreProjectProjection（失败逆序补偿）
├── presets.go              # ListWorkspacePresets / SaveWorkspacePreset（名称规范与乐观修订号互斥）
├── workspace_add.go        # AddWorkspaceToSession：向独占投影主对话原子追加工作区预设缺项
├── assistance.go / readme.go # SuggestRepoName / SuggestRepoDescription：只读脱敏 README/清单提取与无工具命名/简介建议
├── git_meta.go             # InspectRegisteredRepo：.git 元数据、规则文档白名单、技能探测与 64 KiB GitHub 组织图标单飞缓存
└── *_test.go               # 管理器、范围仲裁、并发 Worktree 挂载、归档、预设、元数据、双语辅助与回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改 Repo 白名单或虚拟项目拓扑 | `manager.go` | SQLite 为唯一真源，`.verdor-project.json` 为只读快照 |
| 调整 Unix/Windows 原子挂载与 Worktree 热切 | `link_unix.go` / `link_windows.go` | 保持父 `<project_hash>/` 真实目录 inode 不变 |
| 修改路径权限判定、防穿越或信号量锁 | `scope_arbiter.go` | `ResolveAuthorizedMountPath` 配合 `os.OpenRoot`，支持可取消锁 |
| 排查虚拟/真实路径双向映射 | `translator.go` | `TranslateProjectPath` / `TranslateAbsolutePathToProject` |
| 调整项目归档摘链或归档恢复补偿 | `archive.go` | `WithStableArchiveTopology` 固定锁序 `topoMu -> SessionBindingGuard` |
| 调整工作区预设或向主对话追加预设仓库 | `presets.go` / `workspace_add.go` | 仅限顶层独占未归档主对话，禁止 SubSession 直接套用预设 |
| 调整仓库 `.git` 探测或 GitHub 图标缓存 | `git_meta.go` | 单飞抓取、64 KiB 上限、5m 失败冷却、缓存于 `<RootDir>/cache/repo-icons` |
| 调整 AI 项目命名与简介建议 | `assistance.go` / `readme.go` | 严格只读不直写库，依赖 `platformai.Runner` 显式授权 |

## 约定

- **父目录稳定 inode**：`~/.verdor/daemon/p/<project_hash>/` 始终为真实目录，仅子项 `<mount_alias>` 为软链或 NTFS Directory Junction；仅维护只读快照 `.verdor-project.json`，禁止生成 `.verdor-workspace.md`；
- **白名单防自环**：严禁登记或挂载 `~/.verdor/` 内部目录及包含 `RootDir`/`ProjectsDir` 的祖先目录（如 `$HOME` 或磁盘根）；
- **活跃写锁保护**：`SwitchMountWorktree` 与 `DetachProjectMount` 在 `force=false` 时须经 `ActiveWriteChecker` 检查，命中活跃 Turn 写锁返回 `contracts.ErrPreconditionFailed`；
- **固定锁序与补偿事务**：`WithStableArchiveTopology` 与 `AddWorkspaceToSession` 严格遵守 `topoMu -> SessionBindingGuard` 锁序；`ArchiveProjectProjection`/`RestoreProjectProjection` 变更失败时逆序补偿，且不在锁内发外部通知；
- **非破坏摘链**：摘除挂载前须经 `os.Lstat`（或 `FILE_ATTRIBUTE_REPARSE_POINT`）核验单层链接，绝不递归删除真实仓库目录。

## 反模式

- 摘除挂载时未经 `os.Lstat` 或重解析点检查直接 `os.RemoveAll`；
- 在非 NTFS/UNC 环境失败时静默拷贝仓库目录代替挂载；
- 在 `WithStableArchiveTopology` 回调中重入获取 `topoMu`，或在未检查共享会话的情况下摘除多会话共享项目投影；
- 允许子会话（`SubSessionDepth > 0`）绕过父会话直接调用 `AddWorkspaceToSession`。

## 调试路径

1. **挂载热切或摘除被拒** → 检查活跃 Turn 写锁、是否多会话共享投影或是否传入 `force=true`；
2. **路径访问被 `ScopeArbiter` 拦截** → 确认路径位于 `status == "active"` 挂载内且无 `..` 穿越；
3. **项目详情页 GitHub 图标缺失** → 检查 `git_meta.go` 5 分钟失败冷却、64 KiB 体积上限与 `<RootDir>/cache/repo-icons` 权限；
4. **测试验证** → 运行 `go test ./internal/project/...`。
