// Package project 实现 VerdorDaemon 的虚拟项目投影空间（~/.verdor/daemon/p/<project_hash>/）、
// 设置项目库白名单管理（registered_repos）、跨平台原子挂载/热切 Worktree 原语、
// 双向路径转义（TranslateProjectPath / TranslateAbsolutePathToProject）、SubSession 作用域仲裁（[Manager] 实现 [contracts.ScopeArbiter]）以及挂载健康巡检（[Manager.CheckMountsHealth]）。
//
// 本包依据 spec/0006、design/0016 与 design/0020 向上实现 [contracts.ProjectManager] 与 [contracts.ScopeArbiter] 契约，
// 向下依赖 [contracts.Store]（SQLite 单写者持久化）与可选的 [contracts.WorkspaceManager]（用于按需创建 Git Worktree），
// 并严格遵守 incidents/0001、incidents/0002、incidents/0003、incidents/0009 与 incidents/0010 的安全与并发不变量回归约束。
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
// 父目录 <project_hash>/ 始终为真实目录而非软链，确保运行中的 Agent / ACP 子进程
// 握持的父目录 inode 稳定不变；通过原子替换子软链或原地改写 NTFS 重解析点，
// 可在不重启会话、不丢失上下文的前提下完成动态增删仓库与 Worktree 热切换。
//
// 依据工程设计决议，投影根目录仅维护只读诊断快照 .verdor-project.json，
// 不额外生成 .verdor-workspace.md。
//
// # 跨平台挂载原语
//
//   - Unix（link_unix.go，//go:build !windows）：创建使用 os.Symlink；原子热切在同目录创建
//     .tmp-<alias>-<rand> 临时软链后通过 os.Rename 原子覆盖；摘除前必须经 os.Lstat
//     确认 os.ModeSymlink 后仅执行 os.Remove，绝不追随或删除真实目录。
//   - Windows（link_windows.go，//go:build windows）：默认创建免提权 NTFS Directory Junction
//     （IO_REPARSE_TAG_MOUNT_POINT）；热切直接打开重解析点句柄调用 DeviceIoControl
//     （FSCTL_SET_REPARSE_POINT）原地改写目标路径；摘除前校验 FILE_ATTRIBUTE_REPARSE_POINT
//     并仅执行单层 RemoveDirectoryW；非 NTFS/UNC 失败时仅检测开发者模式 os.Symlink，
//     绝不静默拷贝目录。
//
// # 安全红线与并发模型
//
//   - 白名单与防自环：[Manager.RegisterRepo] 与挂载入口严禁登记或挂载 ~/.verdor/ 内部目录，
//     同时拦截包含 RootDir 或 ProjectsDir 的祖先目录（如 $HOME 或磁盘根）以避免自环。
//   - 活跃写锁保护：[Manager.SwitchMountWorktree] 与 [Manager.DetachProjectMount] 在 force=false
//     时先查询经 [Manager.SetActiveWriteChecker] 注入的写锁回调，命中活跃 Turn 写入时返回
//     [contracts.ErrPreconditionFailed]。
//   - 真根鉴权：[Manager.ResolveAuthorizedMountPath] 仅放行严格落在已授权活跃挂载内的路径，
//     阻断 .. 路径穿越与跨仓访问，供调用方对 active_target_path 独立开启 Go 1.25 os.OpenRoot。
//   - 并发安全：[Manager] 内部对拓扑变更与写锁回调访问采用互斥保护，可安全被多 goroutine 并发调用。
package project
