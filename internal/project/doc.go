// Package project 实现 VerdorDaemon 的虚拟项目投影空间（`~/.verdor/daemon/p/<project_hash>/`）、
// 项目库白名单与元数据巡检（`registered_repos`）、虚拟工作区预设与独占主对话批量追加、
// 跨平台原子挂载/热切 Worktree 与归档投影重建原语、单次预加载双向路径转义、
// 项目命名与简介 AI 辅助、统一全局标签绑定以及 SubSession 作用域仲裁。
//
// 本包依据 spec/0006、design/0016、design/0020、design/0042、design/0051、design/0053、
// design/0067、design/0076、design/0080、design/0082 与 design/0089 向上实现 [contracts.ProjectManager]、
// [contracts.ProjectProjectionManager]、[contracts.WorkspacePresetManager]、[contracts.WorkspaceAdder]、
// [contracts.RepoNaming]、[contracts.RepoDescriptionSuggester]、[contracts.RepoInspector] 与 [contracts.ScopeArbiter] 契约，
// 向下依赖 [contracts.Store]（SQLite 持久化）、可选的 [contracts.WorkspaceManager] 与 [platformai.Runner]，
// 并严格遵守 incidents/0001、incidents/0002、incidents/0003、incidents/0009、incidents/0010 与 incidents/0016 的安全与并发回归防线。
//
// # 目录投影布局与核心设计
//
// 每个虚拟项目在 [contracts.Paths.ProjectsDir] 下拥有不可变的 16 位十六进制短哈希目录：
//
//	~/.verdor/daemon/p/<project_hash>/
//	├── .verdor-project.json            # 只读诊断元数据快照（SQLite 为唯一权威真源）
//	├── <mount_alias_1> -> /abs/repo-a  # Unix 软链或 Windows NTFS Directory Junction
//	└── <mount_alias_2> -> /abs/repo-b  # 动态增删与原子热切 Worktree 零拷贝
//
// 父目录 `<project_hash>/` 始终为真实目录而非软链，确保运行中的 Agent / ACP 子进程
// 握持的父目录 inode 稳定不变；通过原子替换子软链或原地改写 NTFS 重解析点，
// 可在不重启会话、不丢失上下文的前提下完成动态增删仓库、Worktree 热切换与归档投影摘除/恢复（design/0042）。
//
// # 扩展能力与核心入口
//
//   - 项目库元数据与 GitHub 图标缓存：[Manager.InspectRegisteredRepo]、[DetectGitRemoteIdentity] 与 [WithNetworkProxy] /
//     [Manager.SetNetworkProxy]（零子进程解析 `.git` 与远端坐标，单飞安全抓取 <= 64 KiB PNG/JPEG/WEBP 组织图标并缓存至 `cache/repo-icons`，遵循 design/0076 与 design/0089）；
//   - 虚拟工作区预设与批量追加：[Manager.ListWorkspacePresets]、[Manager.SaveWorkspacePreset]、
//     [Manager.DeleteWorkspacePreset] 与 [Manager.AddWorkspaceToSession]（乐观锁版本比对、仅允许向独占主对话追加缺项并在回滚失败时返回 [contracts.ErrMountOutcomeUnknown]，遵循 design/0051）；
//   - 归档投影生命周期：[Manager.WithStableArchiveTopology]、[Manager.ArchiveProjectProjection] 与
//     [Manager.RestoreProjectProjection]（支持多挂载校验与失败逆序补偿回滚，遵循 design/0042）；
//   - 统一全局标签与 AI 辅助：[Manager.BatchUpdateRepoTags]（同步维护 `tags_json` 镜像，遵循 design/0082）、
//     [Manager.SetRepoAssistance]、[Manager.SuggestRepoName]、[Manager.SuggestRepoDescription] 与 [Manager.ApplyRepoName]（遵循 design/0053 / design/0067 / design/0080）；
//   - 高性能路径转义与作用域仲裁：[Manager.NewVirtualPathResolver]（单次预加载项目挂载，避免快照水合 N+1 SQLite 查询，遵循 incidents/0016）、
//     [Manager.TranslateProjectPath]、[Manager.TranslateAbsolutePathToProject] 与 [ScopeArbiter]（[NewScopeArbiter]）。
//
// # 跨平台挂载原语
//
//   - Unix（`link_unix.go`，`//go:build !windows`）：创建使用 `os.Symlink`；原子热切在同目录创建
//     `.tmp-<alias>-<rand>` 临时软链后通过 `os.Rename` 原子覆盖；摘除前必须经 `os.Lstat`
//     确认 `os.ModeSymlink` 后仅执行 `os.Remove`，绝不追随或删除真实目录。
//   - Windows（`link_windows.go`，`//go:build windows`）：默认创建免提权 NTFS Directory Junction
//     （`IO_REPARSE_TAG_MOUNT_POINT`）；热切直接打开重解析点句柄调用 `DeviceIoControl`
//     （`FSCTL_SET_REPARSE_POINT`）原地改写目标路径；摘除前校验 `FILE_ATTRIBUTE_REPARSE_POINT`
//     并仅执行单层 `RemoveDirectoryW`；非 NTFS/UNC 失败时仅检测开发者模式 `os.Symlink`，绝不静默拷贝目录。
//
// # 安全红线与并发模型
//
//   - 白名单与防自环：[Manager.RegisterRepo] 与挂载入口严禁登记或挂载 `~/.verdor/` 内部目录，
//     同时拦截包含 `RootDir` 或 `ProjectsDir` 的祖先目录（如 `$HOME` 或磁盘根）以避免自环；
//   - 活跃写锁保护：[Manager.SwitchMountWorktree]、[Manager.DetachProjectMount] 与归档投影变更在 `force=false`
//     时查询经 [Manager.SetActiveWriteChecker] 注入的写锁回调，命中活跃 Turn 写入时返回 [contracts.ErrPreconditionFailed]；
//   - 真根鉴权：[Manager.ResolveAuthorizedMountPath] 仅放行严格落在已授权活跃挂载内的路径，
//     阻断 `..` 路径穿越与跨仓访问，供调用方对 `active_target_path` 独立开启 `os.OpenRoot`；
//   - 并发与锁序：[Manager] 对拓扑变更严格遵循 `topoMu -> WithStableSessionBindings -> 单次数据库写入` 锁序，可安全并发调用。
package project
