// Package workspace 实现 VerdorDaemon 的工作区边界校验、`@mention` 文件补全、
// Git 状态/提交历史树/引用对比/隔离 Worktree 与归档快照生命周期管理、宿主文件检查点双轨回退、
// 跨平台防泄漏目录监听与 Diff 增量回调、`SKILL.md` 技能扫描与导入，以及 `WorkspaceService` gRPC 适配器。
//
// 本包依据 spec/0010、design/0003、design/0016、design/0017、design/0042、design/0043、
// design/0070、design/0078、design/0079 与 design/0089 向下依赖本地文件系统、`fsnotify`/macOS `kqueue`
// 与系统 `git` 可执行文件，并严格遵守 incidents/0001、incidents/0002、incidents/0007、
// incidents/0013、incidents/0016 与 incidents/0019 的跨平台软链边界、锁序与防 FD 泄漏回归防线；
// 向上实现 [contracts.WorkspaceManager] 与 [contracts.WorkspaceCheckpointer] 契约，
// 并通过 [WorkspaceServiceHandler] 向传输层暴露 [corev1.WorkspaceServiceServer] 端点。
//
// # 核心组件与职责分工
//
//   - [Manager]：核心工作区管理器（由 [NewManager] 与 [Option] 构造），提供路径规范化验证 [Manager.ValidateRoot]、
//     模糊补全 [Manager.CompleteMention]、外部文件只读安全读取 [Manager.ReadExternalFile]、
//     多端订阅隔离与 60s 主动 TTL 收割的目录监听 [Manager.WatchWorkspaceDirsWithSubscription]（macOS 经 `os.Root` 绑定 `kqueue` 并施加单仓 1024 / 全局 4096 FD 预算，非 Darwin 经 `fsnotify`；遵守 incidents/0016 `opMu -> state.mu` 锁序与 incidents/0019 `sync.Once` 防双关与主动收割）、
//     工作区 Diff 增量回调 [Manager.SetDiffCallbackPublisher] / [Manager.NotifyDiffChanged]、
//     本机与远端技能扫描导入 [Manager.ListSkills] / [Manager.ScanLocalSkills]（遵守 incidents/0007 与 incidents/0013），
//     以及结合 `gitCache`（TTL + singleflight 单飞防重击）的 Git 状态、只读提交历史树（design/0070）、
//     三点引用对比 [Manager.CompareGitRefs]（design/0078 v2）与 Worktree 增删改查；
//   - 归档快照原语（design/0042）：[InspectMainRepoStatus]、[InspectWorktreeReadiness]（零写盘只读预检）、
//     [CaptureArchiveRepo]、[CaptureArchiveMount]、[CapturedArchiveRepo.Stage]、[StagedArchiveMount]、
//     [RestoreArchiveMount]、[RestoreCleanWorktreeOnMain]、[ArchiveSnapshotError] 与 [ArchiveErrorKind]；
//   - [CheckpointManager]：宿主工作区文件检查点引擎（由 [NewCheckpointManager] 构造，遵循 design/0043），
//     基于临时 `GIT_INDEX_FILE` 提供零暂存区污染的双树快照捕获、对话后外部手改漂移检测、`os.OpenRoot` 集合差安全还原与 Unified Diff 对比；
//   - [WorkspaceServiceHandler]：gRPC 服务端点适配器（由 [NewWorkspaceServiceHandler] 构造），
//     校验入参并将领域哨兵错误统一经 `internal/rpcerr` 映射为结构化 gRPC 状态码；`ListCommands` 可借助
//     [CapabilitiesResolver] 按会话实际能力过滤内置斜杠命令。
//
// # 典型用法
//
// 构造管理器、验证工作区目录并检索 `@mention` 候选路径与 Git 状态：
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
// # 路径边界与补全规则
//
// [Manager.ValidateRoot] 要求工作区路径为非空绝对路径，经 `filepath.Clean` 与符号链接解析后确认目标存在且为目录；
// 空路径或相对路径返回 [contracts.ErrInvalidArgument]，目录不存在返回 [contracts.ErrNotFound]。
//
// [Manager.CompleteMention] 默认限制返回 50 条候选，上限为 500；扫描时跳过 `.git`、`node_modules`、`target`、
// `dist`、`build`、`vendor` 等高噪声目录，最大目录深度 12、最大遍历条目 20000，候选按精确/前缀/子串/模糊子序列降序排列。
//
// # Git、Worktree 与归档快照隔离契约
//
// 所有 Git 操作均在调用方提供的 `ctx` 约束下执行，强制注入 `GIT_TERMINAL_PROMPT=0` 与 `LC_ALL=C`（归档快照额外隔离 `GIT_*` 环境变量并使用 `--no-optional-locks` 与 `core.hooksPath=/dev/null`）；
// 远端 HTTP(S) Git 操作遵循注入的 [netproxy.Manager] 代理配置（design/0089）。
//
//   - [Manager.GitStatus]：对非 Git 目录优雅返回 `IsGitRepo=false` 而非报错；
//   - [Manager.CompareGitRefs]：严格拦截 `-` 前缀选项注入与 `refs/verdor/*` 内部归档快照引用；
//   - [Manager.CreateWorktree] / [Manager.RemoveWorktree]：拒绝非法分支名与移除主 Worktree；`force=false` 且存在未提交/未跟踪改动时返回 [contracts.ErrDirtyWorktree]，`force=true` 时采用双 `--force` 并在必要时执行安全兜底清理；
//   - 归档快照（design/0042）：[CaptureArchiveRepo] 对单文件施加 `2 MiB`、对总补丁施加 `16 MiB` 上限，识别合并冲突与 Unborn HEAD，并将受保护快照写入独立归档目录与 `refs/verdor/archives/*`。
//
// # 并发与资源释放保证
//
// [Manager]、[CheckpointManager] 与 [WorkspaceServiceHandler] 的所有导出方法均可多 goroutine 并发安全调用，
// 并在 `ctx` 取消时中止底层遍历或子进程；停机时应调用 [Manager.Close] 释放目录监听器、Diff 回调队列与后台收割协程。
package workspace
