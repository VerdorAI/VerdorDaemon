// Package workspace 实现 VerdorDaemon 的工作区边界校验、@mention 文件补全、
// Git 状态与隔离 Worktree 生命周期管理、SKILL.md 技能发现以及 WorkspaceService gRPC 适配器。
//
// 本包依据 spec/0010、design/0003、design/0016、design/0017 与 design/0043 向下依赖本地文件系统、`fsnotify` 与系统 `git` 可执行文件，
// 并遵守 incidents/0001 与 incidents/0002 对跨平台路径归一化与软链安全边界的回归约束，
// 向上实现 [contracts.WorkspaceManager] 与 [contracts.WorkspaceCheckpointer] 契约，并通过 [WorkspaceServiceHandler] 向传输层暴露 [corev1.WorkspaceServiceServer] 端点。
//
// # 核心组件与职责分工
//
//   - [Manager]：核心工作区管理器（由 [NewManager] 与 [Option] 构造），提供路径规范化验证
//     [Manager.ValidateRoot]、路径模糊补全 [Manager.CompleteMention]、外部或引用文件安全只读读取
//     [Manager.ReadExternalFile]、目录变更防抖监听 [Manager.WatchWorkspaceDirs]（在 macOS 上自动规范化 `/tmp` → `/private/tmp` 映射）、
//     用户级与项目级技能扫描 [Manager.ListSkills]，以及结合 `gitCache`（3s/5s TTL 与 singleflight 单飞防重击）的 Git 仓库检查与 Worktree 增删改查；
//   - [CheckpointManager]：宿主工作区文件检查点引擎（由 [NewCheckpointManager] 构造），基于临时 `GIT_INDEX_FILE`
//     提供零暂存区污染的双树快照捕获、对话后外部手改漂移检测、`os.OpenRoot` 集合差安全还原与 Unified Diff 对比；
//   - [WorkspaceServiceHandler]：gRPC 服务端点适配器（由 [NewWorkspaceServiceHandler] 构造），
//     校验入参并将错误统一映射为标准 gRPC 状态码；其中 ListCommands 可借助
//     [CapabilitiesResolver] 按会话实际能力过滤内置斜杠命令。
//
// # 典型用法
//
// 构造管理器、验证工作区目录并检索 @mention 候选路径与 Git 状态：
//
//	mgr := workspace.NewManager()
//	root, err := mgr.ValidateRoot(ctx, "/path/to/repo")
//	if err != nil {
//		return err
//	}
//	candidates, err := mgr.CompleteMention(ctx, root, "auth", 20)
//	if err != nil {
//		return err
//	}
//	status, err := mgr.GitStatus(ctx, root)
//
// 挂载 gRPC 处理器并按会话能力暴露斜杠命令：
//
//	handler := workspace.NewWorkspaceServiceHandler(mgr, resolver)
//	corev1.RegisterWorkspaceServiceServer(grpcServer, handler)
//
// # 路径边界与补全规则
//
// [Manager.ValidateRoot] 要求工作区路径为非空绝对路径，经 filepath.Clean 与符号链接解析后，
// 确认目标存在且为目录；空路径或相对路径返回 [contracts.ErrInvalidArgument]，
// 目录不存在返回 [contracts.ErrNotFound]。
//
// [Manager.CompleteMention] 默认限制返回 50 条候选，上限为 500；扫描时跳过 .git、
// node_modules、target、dist、build、vendor 等高噪声目录，并限制最大目录深度为 12、
// 最大遍历条目为 20000。不可读条目将被安全跳过而不中断整次补全。
// 候选结果按精确匹配、前缀匹配、子串匹配与模糊子序列匹配依次降序排列。
//
// # Git 与 Worktree 隔离契约
//
// 所有 Git 操作均在调用方提供的 ctx 约束下执行 `git -C <dir>`，并强制注入
// `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C` 以防止交互式提示阻塞与本地化输出差异。
//
//   - [Manager.GitStatus]：对非 Git 目录优雅返回 IsGitRepo=false 而非报错；
//   - [Manager.IsDirty] 与 [Manager.ListWorktrees]：要求目录处于 Git 工作树内，
//     否则返回 [contracts.ErrPreconditionFailed]；
//   - [Manager.CreateWorktree]：拒绝空分支名、包含 `..` 或以 `-` 开头的分支名；
//     未指定 targetPath 时默认创建于主仓库父目录下的 `.verdor-worktrees/<repo>-<branch>`，
//     若目标为非空目录或已存在非目录文件则返回 [contracts.ErrAlreadyExists]；
//   - [Manager.RemoveWorktree]：禁止移除主 Worktree（返回 [contracts.ErrPreconditionFailed]）；
//     当 force 为 false 且目标 Worktree 存在未提交或未追踪改动时，返回 [contracts.ErrDirtyWorktree]。
//
// # 技能发现与斜杠命令过滤
//
// [Manager.ListSkills] 依次扫描用户级（`<daemonDir>/skills/`，默认 `~/.verdor/daemon/skills/`）
// 与项目级（`<workspace>/.verdor/skills/`）目录中深度不超过 3 层的 SKILL.md 文件，
// 解析 YAML Frontmatter 中的 name 与 description 字段，并将项目级技能排在用户级之前。
//
// [WorkspaceServiceHandler.ListCommands] 在请求携带非空 session_id 且注入了
// [CapabilitiesResolver] 时查询会话能力：当 SupportsCheckpointUndo 或 SupportsConversationRollback
// 任一为 true 时保留对称的 `/undo` 与 `/redo`，仅当 UsesCoreModelCatalog 为 true 时保留 `/model`。
//
// # 错误语义与并发边界
//
// [WorkspaceServiceHandler] 将领域哨兵错误映射为 gRPC 状态码：
// [contracts.ErrInvalidArgument] 映射为 InvalidArgument，[contracts.ErrNotFound] 映射为
// NotFound，[contracts.ErrAlreadyExists] 映射为 AlreadyExists，[contracts.ErrDirtyWorktree] 与
// [contracts.ErrPreconditionFailed] 映射为 FailedPrecondition，[contracts.ErrUnsupported]
// 映射为 Unimplemented，其余错误映射为 Internal。
//
// [Manager] 与 [WorkspaceServiceHandler] 在构造完成后仅持有只读字段，
// 所有导出方法均可安全地被多 goroutine 并发调用，并在 ctx 取消时中止底层遍历或子进程。
package workspace
