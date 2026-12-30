package automation

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/fsnotify/fsnotify"
	"github.com/google/uuid"
)

// ==============================
// 常量与安全边界限制
// ==============================

const (
	// defaultGitTriggerDebounce 是 fsnotify 文件系统事件合并防抖时长，
	// 用于吸收 Git 原子更新引用时的 .lock 创建/重命名/删除连续事件。
	defaultGitTriggerDebounce = 100 * time.Millisecond

	// gitEventTTL 是 Git 分支推进事件在持久化收件箱中的默认有效期。
	gitEventTTL = 24 * time.Hour

	// maxGitPointerBytes 限制 .git 指针文件与 commondir 文件的最大读取字节数。
	maxGitPointerBytes = 4096

	// maxLooseRefBytes 限制松散引用文件的最大读取字节数。
	maxLooseRefBytes = 1024

	// maxPackedRefsBytes 限制 packed-refs 文件的最大读取字节数（16 MiB），防恶意超大文件。
	maxPackedRefsBytes = 16 * 1024 * 1024

	// maxSymRefDepth 限制符号引用（ref: refs/heads/...）的最大递归解引用深度，防止引用环。
	maxSymRefDepth = 5

	// maxGitTriggerWatchDirs 限制单个 GitTriggerWatcher 同时注册的 fsnotify 目录数上限。
	maxGitTriggerWatchDirs = 256
)

// ==============================
// 导出纯 Go Git 分支 OID 解析入口
// ==============================

// ResolveGitBranchOID 以纯 Go 只读方式解析本地 Git 仓库指定分支（refs/heads/<branch>）
// 的当前 commit OID，零子进程调用且绝不写入仓库 .git/hooks 或任何元数据文件。
//
// 解析规则依据 design/0065：
//   - 同时兼容普通仓库（.git 目录）与 Git Worktree（.git 文本指针 + <gitdir>/commondir）；
//   - 严格校验分支名合法性并拒绝路径穿越（..）及符号链接；
//   - 优先读取 <commonDir>/refs/heads/<branch> 松散引用，不存在时回退扫描 <commonDir>/packed-refs；
//   - 遇到符号引用（ref: refs/heads/...）时递归解引用，最多 5 层以防循环引用；
//   - 目标分支不存在时返回 ("", nil)。
func ResolveGitBranchOID(repoRoot, branch string) (string, error) {
	rootPath := strings.TrimSpace(repoRoot)
	if rootPath == "" {
		return "", fmt.Errorf("%w: repo_root is required", contracts.ErrInvalidArgument)
	}
	cleanBranch, err := normalizeAndValidateBranch(branch)
	if err != nil {
		return "", err
	}
	_, commonDir, err := resolveGitDirs(rootPath)
	if err != nil {
		return "", err
	}
	return resolveRefInCommonDir(commonDir, "refs/heads/"+cleanBranch, 0)
}

// ==============================
// 导出本地 Git 分支推进监听器（GitTriggerWatcher）
// ==============================

// GitTriggerWatcherOptions 配置 [GitTriggerWatcher] 所需的依赖与调度参数。
type GitTriggerWatcherOptions struct {
	Repo            contracts.AutomationRepository
	Wakeup          *Wakeup
	ResolveRepoPath func(ctx context.Context, repoID string) (string, error)
	Publish         NoticePublisher  // 可选：基线推进并入箱后广播轻量通知
	ScanInterval    time.Duration    // 默认 5s 兜底补偿扫描，防止事件溢出或漏报
	Debounce        time.Duration    // 可选：fsnotify 事件合并防抖窗口（默认 100ms）
	NowFn           func() time.Time // 可选：时钟函数，便于单测控制时间
}

// GitTriggerWatcher 常驻监听全部已启用 Git 类型自动化计划关联的本地仓库分支变更。
// 它结合 fsnotify 实时目录监听与周期兜底补偿重扫，在检测到 refs/heads/<branch> 推进时，
// 通过 [contracts.AutomationRepository.UpdateAutomationGitBaseline] 原子更新基线并将幂等事件入箱，
// 随后即时唤醒调度 Worker，全程零子进程、零 .git/hooks 写入，且桌面端断开后仍常驻存活。
type GitTriggerWatcher struct {
	repo            contracts.AutomationRepository
	wakeup          *Wakeup
	resolveRepoPath func(ctx context.Context, repoID string) (string, error)
	publish         NoticePublisher
	scanInterval    time.Duration
	debounce        time.Duration
	nowFn           func() time.Time

	scanMu sync.Mutex // 串行化 SyncAndScanOnce，避免并发重复推进同一计划基线

	mu      sync.Mutex
	running bool
	cancel  context.CancelFunc
	watcher *fsnotify.Watcher
	watched map[string]watchDirRole
	done    chan struct{}
}

// 编译期契约断言：确认 ResolveBaseline 可直接作为 Service.SetGitBaselineResolver 注入。
var _ GitBaselineResolver = (*GitTriggerWatcher)(nil).ResolveBaseline

// NewGitTriggerWatcher 构造本地 Git 分支推进触发监听器。
func NewGitTriggerWatcher(opts GitTriggerWatcherOptions) (*GitTriggerWatcher, error) {
	if opts.Repo == nil {
		return nil, fmt.Errorf("%w: automation repository is required", contracts.ErrInvalidArgument)
	}
	if opts.ResolveRepoPath == nil {
		return nil, fmt.Errorf("%w: resolve_repo_path callback is required", contracts.ErrInvalidArgument)
	}
	scanInterval := opts.ScanInterval
	if scanInterval <= 0 {
		scanInterval = contracts.DefaultAutomationPollInterval
	}
	debounce := opts.Debounce
	if debounce <= 0 {
		debounce = defaultGitTriggerDebounce
	}
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &GitTriggerWatcher{
		repo:            opts.Repo,
		wakeup:          opts.Wakeup,
		resolveRepoPath: opts.ResolveRepoPath,
		publish:         opts.Publish,
		scanInterval:    scanInterval,
		debounce:        debounce,
		nowFn:           nowFn,
	}, nil
}

// ResolveBaseline 实现 [GitBaselineResolver] 签名，供业务层在创建或切换 Git 计划分支时
// 预取当前分支 HEAD commit OID 建立初始基线，防止历史提交误触发。
func (w *GitTriggerWatcher) ResolveBaseline(ctx context.Context, repoID, branch string) (string, error) {
	if w == nil {
		return "", fmt.Errorf("%w: git trigger watcher is nil", contracts.ErrInvalidArgument)
	}
	rid := strings.TrimSpace(repoID)
	if rid == "" {
		return "", fmt.Errorf("%w: repo_id is required", contracts.ErrInvalidArgument)
	}
	repoPath, err := w.resolveRepoPath(ctx, rid)
	if err != nil {
		return "", err
	}
	return ResolveGitBranchOID(repoPath, branch)
}

var _ contracts.SubsystemGoroutineCounter = (*GitTriggerWatcher)(nil)

// IsRunning 返回当前 Git 分支监听循环是否正在运行（只读轻量检查，design/0101）。
func (w *GitTriggerWatcher) IsRunning() bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	running := w.running
	w.mu.Unlock()
	return running
}

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，
// 在常驻 Git 监听循环运行时返回 1（fsnotify + 周期补偿单循环协程），未启用时返回 0（design/0101）。
func (w *GitTriggerWatcher) EstimatedGoroutineCount() uint32 {
	if w.IsRunning() {
		return 1
	}
	return 0
}

// Start 启动后台 fsnotify 实时监听与周期兜底补偿扫描协程。
// 该方法线程安全且幂等：重复调用不会派生多余 goroutine；启动返回前会先同步建立当前监听目录并完成首轮基线核对。
func (w *GitTriggerWatcher) Start(ctx context.Context) error {
	if w == nil {
		return fmt.Errorf("%w: git trigger watcher is nil", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return nil
	}
	fw, err := fsnotify.NewWatcher()
	if err != nil {
		w.mu.Unlock()
		return fmt.Errorf("create git trigger fsnotify watcher: %w", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	w.running = true
	w.cancel = cancel
	w.watcher = fw
	w.watched = make(map[string]watchDirRole)
	w.done = done
	w.mu.Unlock()

	// 启动返回前先执行一次同步扫描，确保当前所有已启用计划的 .git / refs/heads 目录已挂入 fsnotify。
	_ = w.SyncAndScanOnce(runCtx)

	go w.loop(runCtx, fw, done)
	return nil
}

// Stop 停止后台监听协程并释放 fsnotify 资源，等待协程完全退出。
// 该方法线程安全且幂等，可重复调用或与 ctx 取消并发调用。
func (w *GitTriggerWatcher) Stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	if !w.running {
		done := w.done
		w.mu.Unlock()
		if done != nil {
			<-done
		}
		return
	}
	cancel := w.cancel
	fw := w.watcher
	done := w.done
	w.running = false
	w.cancel = nil
	w.watcher = nil
	w.watched = nil
	w.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if fw != nil {
		_ = fw.Close()
	}
	if done != nil {
		<-done
	}
}

// SyncAndScanOnce 同步所有已启用 Git 类型自动化计划的监听目录集合并扫描一次目标分支状态：
//   - 若 LastSeenOID 为空且分支存在：仅原子写入初始基线，不入队事件（零误触）；
//   - 若目标分支推进至新 OID：原子推进基线并写入幂等事件，随后唤醒调度 Worker；
//   - 若分支不存在或 OID 未变化：零写库、零触发。
func (w *GitTriggerWatcher) SyncAndScanOnce(ctx context.Context) error {
	if w == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	w.scanMu.Lock()
	defer w.scanMu.Unlock()

	schedules, err := w.repo.ListAutomationSchedules(ctx, contracts.AutomationScheduleFilter{
		TriggerKind: contracts.AutomationTriggerGit,
	})
	if err != nil {
		return err
	}

	type resolvedRepo struct {
		rootPath  string
		gitDir    string
		commonDir string
		err       error
	}
	repoCache := make(map[string]resolvedRepo)
	desiredDirs := make(map[string]watchDirRole)
	var scanErrs []error

	for _, sched := range schedules {
		if ctx.Err() != nil {
			scanErrs = append(scanErrs, ctx.Err())
			break
		}
		if !sched.Enabled || sched.DeletedUnixMs != 0 || sched.TriggerConfig.Git == nil {
			continue
		}
		gitCfg := sched.TriggerConfig.Git
		repoID := strings.TrimSpace(gitCfg.RepoID)
		rawBranch := strings.TrimSpace(gitCfg.Branch)
		if repoID == "" || rawBranch == "" {
			continue
		}

		cleanBranch, branchErr := normalizeAndValidateBranch(rawBranch)
		if branchErr != nil {
			scanErrs = append(scanErrs, fmt.Errorf("schedule %s: %w", sched.ScheduleID, branchErr))
			continue
		}

		cached, ok := repoCache[repoID]
		if !ok {
			rPath, rErr := w.resolveRepoPath(ctx, repoID)
			if rErr != nil {
				cached = resolvedRepo{err: rErr}
			} else {
				gDir, cDir, dErr := resolveGitDirs(rPath)
				cached = resolvedRepo{
					rootPath:  rPath,
					gitDir:    gDir,
					commonDir: cDir,
					err:       dErr,
				}
			}
			repoCache[repoID] = cached
		}
		if cached.err != nil {
			scanErrs = append(scanErrs, fmt.Errorf("schedule %s repo %s: %w", sched.ScheduleID, repoID, cached.err))
			continue
		}

		collectWatchDirsForBranch(desiredDirs, cached.gitDir, cached.commonDir, cleanBranch)

		newOID, oidErr := resolveRefInCommonDir(cached.commonDir, "refs/heads/"+cleanBranch, 0)
		if oidErr != nil {
			scanErrs = append(scanErrs, fmt.Errorf("schedule %s branch %s: %w", sched.ScheduleID, cleanBranch, oidErr))
			continue
		}
		if newOID == "" {
			continue
		}

		lastSeen := strings.TrimSpace(gitCfg.LastSeenOID)
		if newOID == lastSeen {
			continue
		}

		// 首次挂载或切分支基线未建：仅建立基线，不入队事件（零误触）。
		if lastSeen == "" {
			_, baseErr := w.repo.UpdateAutomationGitBaseline(
				ctx,
				sched.ScheduleID,
				sched.Revision,
				gitCfg.Branch,
				newOID,
				nil,
			)
			if baseErr != nil && !errors.Is(baseErr, contracts.ErrPreconditionFailed) {
				scanErrs = append(scanErrs, fmt.Errorf("schedule %s init baseline: %w", sched.ScheduleID, baseErr))
			}
			continue
		}

		// 分支真实推进：构造幂等事件并在同一写事务内原子推进基线与入箱。
		nowMs := w.nowFn().UTC().UnixMilli()
		triggerKey := fmt.Sprintf("git:%s:refs/heads/%s:%s", repoID, cleanBranch, newOID)
		payloadSummary := fmt.Sprintf("branch=refs/heads/%s commit=%s", cleanBranch, shortGitOID(newOID))
		evt := contracts.AutomationEvent{
			EventID:        "aevt_" + uuid.NewString(),
			ScheduleID:     sched.ScheduleID,
			Revision:       sched.Revision,
			Source:         contracts.AutomationTriggerGit,
			TriggerKey:     triggerKey,
			PayloadSummary: payloadSummary,
			State:          contracts.AutomationEventStatePending,
			ReceivedUnixMs: nowMs,
			ExpiresUnixMs:  nowMs + int64(gitEventTTL.Milliseconds()),
		}
		updated, updErr := w.repo.UpdateAutomationGitBaseline(
			ctx,
			sched.ScheduleID,
			sched.Revision,
			gitCfg.Branch,
			newOID,
			&evt,
		)
		if updErr != nil {
			if !errors.Is(updErr, contracts.ErrPreconditionFailed) {
				scanErrs = append(scanErrs, fmt.Errorf("schedule %s advance baseline: %w", sched.ScheduleID, updErr))
			}
			continue
		}
		if updated {
			if w.wakeup != nil {
				w.wakeup.Trigger()
			}
			if w.publish != nil {
				w.publish(&corev1.AutomationChangedNotice{
					ScheduleId: sched.ScheduleID,
					Action:     "git_triggered",
					Revision:   sched.Revision,
				})
			}
		}
	}

	w.syncWatchDirs(desiredDirs)
	return errors.Join(scanErrs...)
}

// ==============================
// 私有后台事件循环与 fsnotify 目录管理
// ==============================

type watchDirRole uint8

const (
	watchRoleCommonRoot watchDirRole = 1 // .git / commonDir 根目录，仅关注 packed-refs / refs / HEAD
	watchRoleRefsDir    watchDirRole = 2 // refs / refs/heads 及其分支父目录，关注任意增改重命名
)

func (w *GitTriggerWatcher) loop(ctx context.Context, fw *fsnotify.Watcher, done chan struct{}) {
	defer close(done)
	defer func() {
		var closeWatcher *fsnotify.Watcher
		w.mu.Lock()
		if w.watcher == fw {
			w.running = false
			w.cancel = nil
			w.watcher = nil
			w.watched = nil
			closeWatcher = fw
		}
		w.mu.Unlock()
		if closeWatcher != nil {
			_ = closeWatcher.Close()
		}
	}()

	ticker := time.NewTicker(w.scanInterval)
	defer ticker.Stop()

	debounceTimer := time.NewTimer(w.debounce)
	if !debounceTimer.Stop() {
		select {
		case <-debounceTimer.C:
		default:
		}
	}
	defer debounceTimer.Stop()

	debounceArmed := false
	armDebounce := func() {
		if debounceArmed {
			if !debounceTimer.Stop() {
				select {
				case <-debounceTimer.C:
				default:
				}
			}
		}
		debounceTimer.Reset(w.debounce)
		debounceArmed = true
	}

	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-fw.Events:
			if !ok {
				return
			}
			if ev.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename) == 0 {
				continue
			}
			if w.isRelevantWatchEvent(ev.Name) {
				armDebounce()
			}
		case err, ok := <-fw.Errors:
			if !ok {
				return
			}
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				armDebounce()
			}
		case <-debounceTimer.C:
			debounceArmed = false
			_ = w.SyncAndScanOnce(ctx)
		case <-ticker.C:
			_ = w.SyncAndScanOnce(ctx)
		}
	}
}

func (w *GitTriggerWatcher) isRelevantWatchEvent(eventPath string) bool {
	cleaned := filepath.Clean(eventPath)
	parent := filepath.Dir(cleaned)
	base := filepath.Base(cleaned)

	w.mu.Lock()
	role, ok := w.watched[parent]
	if !ok {
		role, ok = w.watched[cleaned]
	}
	w.mu.Unlock()

	if !ok {
		return true
	}
	if role == watchRoleRefsDir {
		return true
	}
	switch base {
	case "packed-refs", "refs", "HEAD":
		return true
	default:
		return strings.HasPrefix(base, "packed-refs.")
	}
}

func (w *GitTriggerWatcher) syncWatchDirs(desired map[string]watchDirRole) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.running || w.watcher == nil {
		return
	}
	if w.watched == nil {
		w.watched = make(map[string]watchDirRole)
	}

	for dir := range w.watched {
		if _, keep := desired[dir]; !keep {
			_ = w.watcher.Remove(dir)
			delete(w.watched, dir)
		}
	}

	for dir, role := range desired {
		if prevRole, exists := w.watched[dir]; exists {
			if role > prevRole {
				w.watched[dir] = role
			}
			continue
		}
		if len(w.watched) >= maxGitTriggerWatchDirs {
			break
		}
		if err := w.watcher.Add(dir); err == nil {
			w.watched[dir] = role
		}
	}
}

func collectWatchDirsForBranch(dst map[string]watchDirRole, gitDir, commonDir, cleanBranch string) {
	addIfSafeDir := func(dir string, role watchDirRole) {
		if len(dst) >= maxGitTriggerWatchDirs {
			return
		}
		cleaned := filepath.Clean(dir)
		if cleaned == "" {
			return
		}
		st, err := os.Lstat(cleaned)
		if err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return
		}
		if prev, exists := dst[cleaned]; !exists || role > prev {
			dst[cleaned] = role
		}
	}

	addIfSafeDir(commonDir, watchRoleCommonRoot)
	if gitDir != "" && gitDir != commonDir {
		addIfSafeDir(gitDir, watchRoleCommonRoot)
	}

	refsDir := filepath.Join(commonDir, "refs")
	addIfSafeDir(refsDir, watchRoleRefsDir)

	headsDir := filepath.Join(refsDir, "heads")
	addIfSafeDir(headsDir, watchRoleRefsDir)

	// 支持多段分支（如 feat/sub/topic），逐级将已存在的父目录纳入 fsnotify 监听。
	parts := strings.Split(cleanBranch, "/")
	cur := headsDir
	for i := 0; i < len(parts)-1; i++ {
		cur = filepath.Join(cur, parts[i])
		addIfSafeDir(cur, watchRoleRefsDir)
	}
}

// ==============================
// 私有 Git 元数据安全解析（纯 Go、零子进程）
// ==============================

func normalizeAndValidateBranch(branch string) (string, error) {
	raw := strings.TrimSpace(branch)
	if raw == "" {
		return "", fmt.Errorf("%w: git branch name is required", contracts.ErrInvalidArgument)
	}
	raw = strings.TrimPrefix(raw, "refs/heads/")
	if err := validateBranchSegments(raw); err != nil {
		return "", err
	}
	return raw, nil
}

func validateBranchSegments(branch string) error {
	if branch == "" {
		return fmt.Errorf("%w: git branch name is empty", contracts.ErrInvalidArgument)
	}
	if strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") {
		return fmt.Errorf("%w: invalid git branch name %q", contracts.ErrInvalidArgument, branch)
	}
	if strings.Contains(branch, "\\") || strings.Contains(branch, "..") || strings.Contains(branch, "//") || strings.Contains(branch, "@{") {
		return fmt.Errorf("%w: unsafe git branch name %q", contracts.ErrInvalidArgument, branch)
	}
	for _, r := range branch {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("%w: git branch name contains invalid whitespace or control character", contracts.ErrInvalidArgument)
		}
		switch r {
		case '~', '^', ':', '?', '*', '[':
			return fmt.Errorf("%w: git branch name %q contains forbidden character %q", contracts.ErrInvalidArgument, branch, r)
		}
	}
	parts := strings.Split(branch, "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: unsafe git branch segment in %q", contracts.ErrInvalidArgument, branch)
		}
		if strings.HasPrefix(seg, ".") || strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, ".lock") {
			return fmt.Errorf("%w: invalid git branch segment %q", contracts.ErrInvalidArgument, seg)
		}
	}
	return nil
}

func resolveGitDirs(repoRoot string) (gitDir string, commonDir string, err error) {
	cleanedRoot := filepath.Clean(repoRoot)
	dotGitPath := filepath.Join(cleanedRoot, ".git")
	info, err := os.Lstat(dotGitPath)
	if err != nil {
		return "", "", fmt.Errorf("inspect .git in %q: %w", cleanedRoot, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", "", fmt.Errorf("%w: .git symlink is not allowed in %q", os.ErrPermission, cleanedRoot)
	}
	if info.IsDir() {
		return dotGitPath, dotGitPath, nil
	}
	if !info.Mode().IsRegular() {
		return "", "", fmt.Errorf("%w: unsupported .git entry in %q", contracts.ErrInvalidArgument, cleanedRoot)
	}

	rawPointer, err := readBoundedRegularFile(dotGitPath, maxGitPointerBytes)
	if err != nil {
		return "", "", fmt.Errorf("read .git pointer in %q: %w", cleanedRoot, err)
	}
	firstLine := strings.TrimSpace(strings.SplitN(rawPointer, "\n", 2)[0])
	if !strings.HasPrefix(firstLine, "gitdir:") {
		return "", "", fmt.Errorf("%w: invalid .git pointer in %q", contracts.ErrInvalidArgument, cleanedRoot)
	}
	target := strings.TrimSpace(strings.TrimPrefix(firstLine, "gitdir:"))
	if target == "" {
		return "", "", fmt.Errorf("%w: empty gitdir pointer in %q", contracts.ErrInvalidArgument, cleanedRoot)
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(cleanedRoot, target)
	}
	gitDir = filepath.Clean(target)
	gInfo, err := os.Lstat(gitDir)
	if err != nil {
		return "", "", fmt.Errorf("inspect worktree gitdir %q: %w", gitDir, err)
	}
	if gInfo.Mode()&os.ModeSymlink != 0 || !gInfo.IsDir() {
		return "", "", fmt.Errorf("%w: invalid worktree gitdir %q", contracts.ErrInvalidArgument, gitDir)
	}

	commonDir = gitDir
	commonFile := filepath.Join(gitDir, "commondir")
	cInfo, cErr := os.Lstat(commonFile)
	if cErr == nil {
		if cInfo.Mode()&os.ModeSymlink != 0 || !cInfo.Mode().IsRegular() {
			return "", "", fmt.Errorf("%w: unsafe commondir file in %q", os.ErrPermission, gitDir)
		}
		rawCommon, rErr := readBoundedRegularFile(commonFile, maxGitPointerBytes)
		if rErr != nil {
			return "", "", fmt.Errorf("read commondir in %q: %w", gitDir, rErr)
		}
		commonLine := strings.TrimSpace(strings.SplitN(rawCommon, "\n", 2)[0])
		if commonLine != "" {
			if !filepath.IsAbs(commonLine) {
				commonLine = filepath.Join(gitDir, commonLine)
			}
			commonCandidate := filepath.Clean(commonLine)
			cdInfo, cdErr := os.Lstat(commonCandidate)
			if cdErr != nil {
				return "", "", fmt.Errorf("inspect commondir %q: %w", commonCandidate, cdErr)
			}
			if cdInfo.Mode()&os.ModeSymlink != 0 || !cdInfo.IsDir() {
				return "", "", fmt.Errorf("%w: invalid commondir %q", contracts.ErrInvalidArgument, commonCandidate)
			}
			commonDir = commonCandidate
		}
	} else if !errors.Is(cErr, os.ErrNotExist) {
		return "", "", fmt.Errorf("inspect commondir in %q: %w", gitDir, cErr)
	}

	return gitDir, commonDir, nil
}

func resolveRefInCommonDir(commonDir, refName string, depth int) (string, error) {
	if depth > maxSymRefDepth {
		return "", fmt.Errorf("%w: symbolic ref resolution exceeded max depth %d", contracts.ErrInvalidArgument, maxSymRefDepth)
	}
	if !strings.HasPrefix(refName, "refs/heads/") {
		return "", fmt.Errorf("%w: unsupported git ref %q (must stay within refs/heads/)", contracts.ErrInvalidArgument, refName)
	}
	branchPart := strings.TrimPrefix(refName, "refs/heads/")
	if err := validateBranchSegments(branchPart); err != nil {
		return "", err
	}

	root, err := os.OpenRoot(commonDir)
	if err != nil {
		return "", fmt.Errorf("open git commonDir %q: %w", commonDir, err)
	}
	defer func() { _ = root.Close() }()

	// 1. 优先读取松散引用 <commonDir>/refs/heads/<branch>，逐级拒绝符号链接。
	looseContent, found, err := readLooseRefInRoot(root, refName)
	if err != nil {
		return "", err
	}
	if found {
		line := strings.TrimSpace(strings.SplitN(looseContent, "\n", 2)[0])
		if line == "" {
			return "", nil
		}
		if strings.HasPrefix(line, "ref:") {
			targetRef := strings.TrimSpace(strings.TrimPrefix(line, "ref:"))
			return resolveRefInCommonDir(commonDir, targetRef, depth+1)
		}
		if !isValidGitOID(line) {
			return "", fmt.Errorf("%w: malformed git oid in %q", contracts.ErrInvalidArgument, refName)
		}
		return strings.ToLower(line), nil
	}

	// 2. 松散引用不存在时回退读取 <commonDir>/packed-refs。
	return lookupPackedRefInRoot(root, refName)
}

func readLooseRefInRoot(root *os.Root, refName string) (string, bool, error) {
	parts := strings.Split(path.Clean(refName), "/")
	cur := ""
	for i, part := range parts {
		if cur == "" {
			cur = part
		} else {
			cur = cur + "/" + part
		}
		info, err := root.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return "", false, nil
			}
			return "", false, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", false, fmt.Errorf("%w: symlink ref path %q is not allowed", os.ErrPermission, cur)
		}
		if i < len(parts)-1 {
			if !info.IsDir() {
				return "", false, nil
			}
		} else if !info.Mode().IsRegular() {
			return "", false, nil
		}
	}

	f, err := root.Open(refName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, maxLooseRefBytes))
	if err != nil {
		return "", false, err
	}
	return string(raw), true, nil
}

func lookupPackedRefInRoot(root *os.Root, refName string) (string, error) {
	info, err := root.Lstat("packed-refs")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: symlink packed-refs is not allowed", os.ErrPermission)
	}
	if !info.Mode().IsRegular() {
		return "", nil
	}

	f, err := root.Open("packed-refs")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(io.LimitReader(f, maxPackedRefsBytes))
	scanner.Buffer(make([]byte, 4096), 256*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "^") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		if fields[1] != refName {
			continue
		}
		if !isValidGitOID(fields[0]) {
			return "", fmt.Errorf("%w: malformed oid in packed-refs for %q", contracts.ErrInvalidArgument, refName)
		}
		return strings.ToLower(fields[0]), nil
	}
	if err := scanner.Err(); err != nil {
		return "", fmt.Errorf("scan packed-refs: %w", err)
	}
	return "", nil
}

func readBoundedRegularFile(filePath string, limit int64) (string, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func isValidGitOID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func shortGitOID(oid string) string {
	if len(oid) > 7 {
		return oid[:7]
	}
	return oid
}
