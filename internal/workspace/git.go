package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
	"weak"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/bluekeyes/go-gitdiff/gitdiff"
)

// ==============================
// 导出工作区网络代理注入选项与方法（design/0089 §4.1）
// ==============================

var (
	workspaceProxyMu  sync.RWMutex
	workspaceProxyMap = make(map[weak.Pointer[Manager]]*netproxy.Manager)
)

// WithNetworkProxy 在构造工作区 [Manager] 时注入统一网络代理管理器（nil-safe）。
func WithNetworkProxy(mgr *netproxy.Manager) Option {
	return func(m *Manager) {
		m.SetNetworkProxy(mgr)
	}
}

// SetNetworkProxy 并发安全地为工作区 [Manager] 注入或替换统一网络代理管理器（nil-safe）。
// 仅对涉及远端 HTTP/HTTPS 网络交互的 Git 子命令（clone/fetch/pull/push/ls-remote/submodule）按 ScopeTerminal 注入代理，
// 对技能 Git 导入按 ScopeApp 注入代理；高频本地 Git 命令恒定免注入且绝不触碰 GIT_SSH_COMMAND。
func (m *Manager) SetNetworkProxy(mgr *netproxy.Manager) {
	if m == nil {
		return
	}
	key := weak.Make(m)
	workspaceProxyMu.Lock()
	if mgr == nil {
		delete(workspaceProxyMap, key)
		workspaceProxyMu.Unlock()
		return
	}
	_, existed := workspaceProxyMap[key]
	workspaceProxyMap[key] = mgr
	workspaceProxyMu.Unlock()
	if !existed {
		runtime.AddCleanup(m, func(k weak.Pointer[Manager]) {
			workspaceProxyMu.Lock()
			delete(workspaceProxyMap, k)
			workspaceProxyMu.Unlock()
		}, key)
	}
}

func (m *Manager) networkProxy() *netproxy.Manager {
	if m == nil {
		return nil
	}
	key := weak.Make(m)
	workspaceProxyMu.RLock()
	mgr := workspaceProxyMap[key]
	workspaceProxyMu.RUnlock()
	return mgr
}

// ==============================
// 导出 Git 状态与 Worktree 管理方法
// ==============================

// GitStatus 通过 `git status --porcelain=v2 --branch` 获取工作区的分支名、HEAD 提交、
// 领先/落后提交数、脏状态标志与变更文件明细。
//
// 若 workspaceRoot 为合法目录但非 Git 仓库，该方法不报错，而是优雅返回 IsGitRepo=false。
func (m *Manager) GitStatus(ctx context.Context, workspaceRoot string) (*corev1.GetGitStatusResponse, error) {
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}
	resp, err := m.gitCache.getStatus(ctx, root, m.isRootWatched(root), false, func(callCtx context.Context) (*corev1.GetGitStatusResponse, error) {
		return m.computeGitStatus(callCtx, root)
	})
	if err == nil && resp != nil && resp.GetIsGitRepo() {
		m.diffCallbacks.seedBaselineStatus(root, resp)
	}
	return resp, err
}

// gitStatusFresh 绕过展示层长缓存执行强一致 Git 状态查询，供破坏性操作或变更兜底使用。
func (m *Manager) gitStatusFresh(ctx context.Context, root string) (*corev1.GetGitStatusResponse, error) {
	return m.gitCache.getStatus(ctx, root, false, true, func(callCtx context.Context) (*corev1.GetGitStatusResponse, error) {
		return m.computeGitStatus(callCtx, root)
	})
}

func (m *Manager) isGitRepoCached(ctx context.Context, root string) (bool, string) {
	if isGit, topLevel, hit := m.gitCache.lookupRepoCheck(root); hit {
		return isGit, topLevel
	}
	ok, topLevel := isGitRepo(ctx, root)
	if ctx.Err() == nil {
		m.gitCache.storeRepoCheck(root, ok, topLevel)
	}
	return ok, topLevel
}

func (m *Manager) computeGitStatus(ctx context.Context, root string) (*corev1.GetGitStatusResponse, error) {
	ok, topLevel := m.isGitRepoCached(ctx, root)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ok {
		return &corev1.GetGitStatusResponse{
			IsGitRepo: false,
		}, nil
	}

	stdout, stderr, err := runGit(ctx, root, "--no-optional-locks", "status", "--porcelain=v2", "-z", "--branch", "--untracked-files=all", "--", ".")
	if err != nil {
		return nil, fmt.Errorf("git status failed: %w (%s)", err, strings.TrimSpace(stderr))
	}

	resp := parseGitStatusPorcelainV2(stdout)
	relPrefix := ""
	if prefix, err := filepath.Rel(topLevel, root); err == nil && prefix != "." {
		relPrefix = filepath.ToSlash(prefix) + "/"
		for _, change := range resp.Changes {
			change.Path = strings.TrimPrefix(change.Path, relPrefix)
			if strings.HasPrefix(change.OldPath, relPrefix) {
				change.OldPath = strings.TrimPrefix(change.OldPath, relPrefix)
			} else {
				change.OldPath = ""
			}
		}
	}
	if len(resp.Changes) > 0 {
		var conflicts, nonConflicts []*corev1.GitFileChange
		for _, ch := range resp.Changes {
			if ch == nil {
				continue
			}
			if isUnmergedStatus(ch.GetStatus()) {
				conflicts = append(conflicts, ch)
			} else {
				nonConflicts = append(nonConflicts, ch)
			}
		}
		if unified, ok := computeUnifiedWorktreeChanges(ctx, topLevel, relPrefix, resp.HeadCommit, nonConflicts); ok {
			if len(conflicts) > 0 {
				m.populateGitChangeStats(ctx, root, relPrefix, conflicts)
			}
			combined := make([]*corev1.GitFileChange, 0, len(conflicts)+len(unified))
			combined = append(combined, conflicts...)
			combined = append(combined, unified...)
			resp.Changes = combined
			resp.Dirty = len(resp.Changes) > 0
		} else {
			m.populateGitChangeStats(ctx, root, relPrefix, resp.Changes)
		}
	}
	// BUG 0114：由 Daemon 权威查询未推送提交列表（@{u}..HEAD），消除客户端从聊天时间线启发式拼凑。
	if resp.Ahead > 0 {
		resp.UnpushedCommits = listUnpushedCommits(ctx, root, int(resp.Ahead))
	}
	resp.IsGitRepo = true
	return resp, nil
}

func listUnpushedCommits(ctx context.Context, root string, ahead int) []*corev1.GitUnpushedCommit {
	limit := ahead
	if limit <= 0 {
		return nil
	}
	if limit > 25 {
		limit = 25
	}
	stdout, _, err := runGit(
		ctx,
		root,
		"--no-optional-locks",
		"log",
		fmt.Sprintf("-n%d", limit),
		"--format=%H\x1f%h\x1f%s",
		"@{u}..HEAD",
	)
	if err != nil || strings.TrimSpace(stdout) == "" {
		return nil
	}
	lines := strings.Split(strings.TrimRight(stdout, "\r\n"), "\n")
	out := make([]*corev1.GitUnpushedCommit, 0, len(lines))
	for _, line := range lines {
		parts := strings.SplitN(line, "\x1f", 3)
		if len(parts) < 3 {
			continue
		}
		hash := strings.TrimSpace(parts[0])
		shortHash := strings.TrimSpace(parts[1])
		summary := strings.TrimSpace(parts[2])
		if hash == "" && shortHash == "" {
			continue
		}
		out = append(out, &corev1.GitUnpushedCommit{
			Hash:      hash,
			ShortHash: shortHash,
			Summary:   summary,
		})
	}
	return out
}

// IsDirty 检测 dir 指向的 Git 工作树是否存在未提交或未追踪的文件变更。
//
// 当 dir 不存在或不是 Git 仓库时返回 [contracts.ErrPreconditionFailed] 或路径校验错误。
func (m *Manager) IsDirty(ctx context.Context, dir string) (bool, error) {
	resolved, err := m.ValidateRoot(ctx, dir)
	if err != nil {
		return false, err
	}
	ok, _ := isGitRepo(ctx, resolved)
	if !ok {
		return false, newNotGitRepoError(resolved)
	}
	stdout, stderr, err := runGit(ctx, resolved, "--no-optional-locks", "status", "--porcelain=v1")
	if err != nil {
		return false, fmt.Errorf("git status failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout) != "", nil
}

// ListWorktrees 解析 `git worktree list --porcelain` 输出，并逐项填充规范化路径与脏状态标志。
//
// 若 workspaceRoot 不属于 Git 仓库，返回 [contracts.ErrPreconditionFailed]。
func (m *Manager) ListWorktrees(ctx context.Context, workspaceRoot string) ([]*corev1.WorktreeInfo, error) {
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}
	return m.gitCache.getWorktrees(ctx, root, m.isRootWatched(root), false, func(callCtx context.Context) ([]*corev1.WorktreeInfo, error) {
		return m.computeListWorktrees(callCtx, root)
	})
}

// listWorktreesFresh 绕过展示层长缓存执行强一致 Worktree 列表查询，供删除/创建校验使用。
func (m *Manager) listWorktreesFresh(ctx context.Context, root string) ([]*corev1.WorktreeInfo, error) {
	return m.gitCache.getWorktrees(ctx, root, false, true, func(callCtx context.Context) ([]*corev1.WorktreeInfo, error) {
		return m.computeListWorktrees(callCtx, root)
	})
}

func (m *Manager) computeListWorktrees(ctx context.Context, root string) ([]*corev1.WorktreeInfo, error) {
	ok, _ := m.isGitRepoCached(ctx, root)
	if !ok {
		return nil, newNotGitRepoError(root)
	}

	stdout, stderr, err := runGit(ctx, root, "--no-optional-locks", "worktree", "list", "--porcelain")
	if err != nil {
		return nil, fmt.Errorf("git worktree list failed: %w (%s)", err, strings.TrimSpace(stderr))
	}

	wts := parseWorktreeListPorcelain(stdout)
	for _, wt := range wts {
		if resolved, rerr := filepath.EvalSymlinks(wt.Path); rerr == nil {
			wt.Path = resolved
		}
	}

	// 有界并发检查各 worktree 脏状态并设置单次超时保护，避免多 worktree 场景下串行阻塞。
	if len(wts) > 0 {
		sem := make(chan struct{}, gitWorktreeDirtyConcurrency)
		var wg sync.WaitGroup
		for _, wt := range wts {
			if wt == nil || strings.TrimSpace(wt.Path) == "" {
				continue
			}
			wg.Add(1)
			go func(target *corev1.WorktreeInfo) {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					return
				}
				defer func() { <-sem }()

				wtCtx, cancel := context.WithTimeout(ctx, gitWorktreeDirtyTimeout)
				defer cancel()
				if dirty, derr := isWorktreeDirtyFast(wtCtx, target.Path); derr == nil {
					target.Dirty = dirty
				}
			}(wt)
		}
		wg.Wait()
	}
	return wts, nil
}

// isWorktreeDirtyFast 直接对已由 `git worktree list` 返回的目录执行单次只读 status 检查，
// 跳过多余的 ValidateRoot 与 rev-parse 子进程开销。
func isWorktreeDirtyFast(ctx context.Context, dir string) (bool, error) {
	stdout, stderr, err := runGit(ctx, dir, "--no-optional-locks", "status", "--porcelain=v1")
	if err != nil {
		return false, fmt.Errorf("git status failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout) != "", nil
}

// CreateWorktree 为指定分支创建隔离的 Git worktree；若本地分支尚不存在，则基于 baseRef（为空时默认 HEAD）创建新分支。
//
// branch 不能为空且禁止包含 `..` 或以 `-` 开头，否则返回 [contracts.ErrInvalidArgument]。
// 当 targetPath 为空时默认生成至主仓库父目录下的 `.verdor-worktrees/<repo>-<sanitized>`；
// 若目标路径已存在非目录文件或非空目录，返回 [contracts.ErrAlreadyExists]。
func (m *Manager) CreateWorktree(ctx context.Context, workspaceRoot, branch, baseRef, targetPath string) (*corev1.WorktreeInfo, error) {
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}
	ok, topLevel := isGitRepo(ctx, root)
	if !ok {
		return nil, newNotGitRepoError(root)
	}

	branch = strings.TrimSpace(branch)
	if branch == "" {
		meta := map[string]string{"branch": ""}
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonGitBranchInvalidName,
			"branch is required",
			meta,
		).WithViolations(contracts.NewFieldViolation("branch", contracts.ReasonGitBranchInvalidName, meta))
	}
	if strings.Contains(branch, "..") || strings.HasPrefix(branch, "-") || hasGitRefUnsafeChars(branch) {
		meta := map[string]string{"branch": branch}
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonGitBranchInvalidName,
			fmt.Sprintf("invalid branch name %q", branch),
			meta,
		).WithViolations(contracts.NewFieldViolation("branch", contracts.ReasonGitBranchInvalidName, meta))
	}

	cleanBaseRef := strings.TrimSpace(baseRef)
	if cleanBaseRef != "" {
		if strings.HasPrefix(cleanBaseRef, "-") || hasGitRefUnsafeChars(cleanBaseRef) {
			meta := map[string]string{"branch": cleanBaseRef}
			return nil, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonGitBranchInvalidName,
				fmt.Sprintf("invalid base_ref %q", cleanBaseRef),
				meta,
			).WithViolations(contracts.NewFieldViolation("base_ref", contracts.ReasonGitBranchInvalidName, meta))
		}
	}

	managedWorktreesBase := filepath.Join(filepath.Dir(topLevel), ".verdor-worktrees")
	rawTarget := strings.TrimSpace(targetPath)
	var dest string
	if rawTarget == "" {
		repoName := filepath.Base(topLevel)
		sanitized := sanitizeBranchForPath(branch)
		dest = filepath.Join(managedWorktreesBase, fmt.Sprintf("%s-%s", repoName, sanitized))
		if resolved, rErr := resolveWorktreeTargetPath(dest); rErr == nil {
			dest = resolved
		} else {
			dest = filepath.Clean(dest)
		}
	} else {
		validatedDest, pathErr := m.validateWorktreeTargetPath(rawTarget, topLevel, root, managedWorktreesBase)
		if pathErr != nil {
			return nil, pathErr
		}
		dest = validatedDest
	}

	if info, statErr := os.Lstat(dest); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: target worktree path %q must not be a symlink", contracts.ErrPermissionDenied, dest)
		}
		meta := map[string]string{"branch": branch}
		if !info.IsDir() {
			return nil, contracts.NewCodedError(
				contracts.ErrAlreadyExists,
				contracts.ReasonGitBranchAlreadyExists,
				fmt.Sprintf("target path %s already exists", filepath.Base(dest)),
				meta,
			).WithViolations(contracts.NewFieldViolation("branch", contracts.ReasonGitBranchAlreadyExists, meta))
		}
		entries, readErr := os.ReadDir(dest)
		if readErr == nil && len(entries) > 0 {
			return nil, contracts.NewCodedError(
				contracts.ErrAlreadyExists,
				contracts.ReasonGitBranchAlreadyExists,
				fmt.Sprintf("target directory %s is not empty", filepath.Base(dest)),
				meta,
			).WithViolations(contracts.NewFieldViolation("branch", contracts.ReasonGitBranchAlreadyExists, meta))
		}
	}

	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return nil, fmt.Errorf("create worktree parent dir: %w", err)
	}

	// 检测目标本地分支是否已存在，已存在则直接检出而非 -b 新建；使用 `--` 阻断选项注入。
	_, _, refErr := runGit(ctx, topLevel, "show-ref", "--verify", "--quiet", "refs/heads/"+branch)
	var args []string
	if refErr == nil {
		args = []string{"worktree", "add", "--", dest, branch}
	} else {
		args = []string{"worktree", "add", "-b", branch, "--", dest}
		if cleanBaseRef != "" {
			args = append(args, cleanBaseRef)
		}
	}

	if _, stderr, err := runGit(ctx, topLevel, args...); err != nil {
		return nil, classifyGitWorktreeAddError(err, stderr, branch, cleanBaseRef)
	}

	resolvedDest := dest
	if r, rerr := filepath.EvalSymlinks(dest); rerr == nil {
		resolvedDest = r
	}

	// 失效同仓所有相关 worktree 缓存并强一致回查权威 worktree 列表以补齐提交与属性信息。
	m.gitCache.invalidateWorktreesForRepo(topLevel, root, resolvedDest)
	m.gitCache.invalidateStatus(root)
	m.gitCache.invalidateStatus(topLevel)
	wts, err := m.listWorktreesFresh(ctx, topLevel)
	if err == nil {
		for _, wt := range wts {
			if wt.Path == resolvedDest {
				return wt, nil
			}
		}
	}

	headOut, _, _ := runGit(ctx, resolvedDest, "rev-parse", "HEAD")
	return &corev1.WorktreeInfo{
		Path:       resolvedDest,
		Branch:     branch,
		HeadCommit: strings.TrimSpace(headOut),
		IsMain:     false,
		IsDetached: false,
		Dirty:      false,
	}, nil
}

// RemoveWorktree 安全移除非主 Git worktree。
//
// 始终拒绝移除主 worktree（返回 [contracts.ErrPreconditionFailed]）；若工作树未在仓库列表中则返回
// [contracts.ErrNotFound]。当 force 为 false 且存在未提交或未追踪改动时，拒绝移除并返回 [contracts.ErrDirtyWorktree]。
func (m *Manager) RemoveWorktree(ctx context.Context, workspaceRoot, worktreePath string, force bool) error {
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return err
	}
	ok, topLevel := isGitRepo(ctx, root)
	if !ok {
		return newNotGitRepoError(root)
	}

	wtPath := strings.TrimSpace(worktreePath)
	if wtPath == "" {
		return fmt.Errorf("%w: worktree_path is required", contracts.ErrInvalidArgument)
	}
	if !filepath.IsAbs(wtPath) {
		wtPath = filepath.Join(topLevel, wtPath)
	}
	wtPath = filepath.Clean(wtPath)
	if resolved, rerr := filepath.EvalSymlinks(wtPath); rerr == nil {
		wtPath = resolved
	} else if errors.Is(rerr, os.ErrNotExist) {
		if parentResolved, perr := filepath.EvalSymlinks(filepath.Dir(wtPath)); perr == nil {
			wtPath = filepath.Join(parentResolved, filepath.Base(wtPath))
		}
	}

	// 破坏性移除操作必须强一致查询权威 worktree 列表，绝不依赖展示层长缓存。
	wts, err := m.listWorktreesFresh(ctx, topLevel)
	if err != nil {
		return err
	}

	var target *corev1.WorktreeInfo
	for _, wt := range wts {
		if wt.Path == wtPath {
			target = wt
			break
		}
	}
	if target == nil {
		return fmt.Errorf("%w: worktree %q not found in repository %s", contracts.ErrNotFound, wtPath, topLevel)
	}
	if target.IsMain || wtPath == topLevel {
		return fmt.Errorf("%w: cannot remove main git worktree %s", contracts.ErrPreconditionFailed, wtPath)
	}

	if !force {
		dirty, derr := m.IsDirty(ctx, wtPath)
		if derr != nil && !errors.Is(derr, contracts.ErrNotFound) {
			return derr
		}
		if dirty {
			alias := filepath.Base(wtPath)
			return contracts.NewCodedError(
				contracts.ErrDirtyWorktree,
				contracts.ReasonWorktreeDirty,
				fmt.Sprintf("git worktree %q has uncommitted changes", alias),
				map[string]string{"mount_alias": alias},
			)
		}
	}

	args := []string{"worktree", "remove"}
	if force {
		// 双 --force 可稳定移除未干净、冲突态、空仓、已锁定或含子模块的异常独占工作树（design/0042）。
		args = append(args, "--force", "--force")
	}
	args = append(args, wtPath)

	if _, stderr, err := runGit(ctx, topLevel, args...); err != nil {
		if !force {
			return fmt.Errorf("git worktree remove failed: %w (%s)", err, strings.TrimSpace(stderr))
		}
		if fallbackErr := forceCleanupLinkedWorktree(ctx, topLevel, wtPath); fallbackErr != nil {
			return fmt.Errorf("git worktree remove failed: %w (%s); fallback cleanup failed: %v", err, strings.TrimSpace(stderr), fallbackErr)
		}
	}
	m.gitCache.invalidateWorktreesForRepo(topLevel, root, wtPath)
	m.gitCache.invalidateStatus(root)
	m.gitCache.invalidateStatus(topLevel)
	m.gitCache.evictRoot(wtPath)
	return nil
}

// forceCleanupLinkedWorktree 仅在已通过 git worktree list 验证为非主工作树且 force=true 时作为兜底：
// 严格核验目标目录非符号链接且顶层 `.git` 为常规链接工作树文件（绝非主仓 `.git` 目录），
// 修正只读条目权限后清理目录并执行 `git worktree prune`。
func forceCleanupLinkedWorktree(ctx context.Context, topLevel, wtPath string) error {
	if wtPath == "" || wtPath == topLevel || !filepath.IsAbs(wtPath) {
		return fmt.Errorf("%w: unsafe worktree path", contracts.ErrPreconditionFailed)
	}
	st, err := os.Lstat(wtPath)
	if errors.Is(err, os.ErrNotExist) {
		_, _, _ = runGit(ctx, topLevel, "worktree", "prune")
		return nil
	}
	if err != nil {
		return err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: refusing non-directory or symlink worktree target", contracts.ErrPreconditionFailed)
	}
	gitMeta, err := os.Lstat(filepath.Join(wtPath, ".git"))
	if err != nil || !gitMeta.Mode().IsRegular() {
		return fmt.Errorf("%w: refusing cleanup without linked worktree .git file", contracts.ErrPreconditionFailed)
	}
	_ = filepath.WalkDir(wtPath, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
		} else {
			_ = os.Chmod(p, 0o600)
		}
		return nil
	})
	if err := os.RemoveAll(wtPath); err != nil {
		return err
	}
	_, _, _ = runGit(ctx, topLevel, "worktree", "prune")
	return nil
}

// GetFileDiff 返回单个工作区文件的统一补丁与完整行数统计。contextLines 为零时使用
// 3 行上下文，maxBytes 为零时使用 512 KiB，超过上限的补丁只截断返回正文。
func (m *Manager) GetFileDiff(ctx context.Context, workspaceRoot, relativePath string, staged bool, contextLines, maxBytes uint32) (*corev1.GetFileDiffResponse, error) {
	root, resolvedRel, _, err := m.openWorkspaceForRelative(ctx, workspaceRoot, relativePath, false)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	// 优先复用带单飞合并与缓存的 GitStatus，直接完成 Git 仓判定与变更元信息查询，
	// 避免每次 GetFileDiff 额外 fork 一次 `git rev-parse` 子进程。
	status, err := m.GitStatus(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	if !status.GetIsGitRepo() {
		return nil, newNotGitRepoError(workspaceRoot)
	}
	paths, err := validateGitFiles(root, []string{resolvedRel})
	if err != nil {
		return nil, err
	}
	rel := paths[0]
	if contextLines == 0 {
		contextLines = 3
	}
	var change *corev1.GitFileChange
	for _, candidate := range status.GetChanges() {
		if candidate.GetPath() == rel {
			change = candidate
			break
		}
	}
	// 当展示层长缓存中未命中该路径且文件当前真实存在于工作区时，执行一次强一致刷新兜底，
	// 防止刚新建的未跟踪文件或刚产生冲突的文件因缓存尚未刷新而选错 diff 模式。
	if change == nil && !staged {
		if _, statErr := root.Lstat(rel); statErr == nil {
			if fresh, freshErr := m.gitStatusFresh(ctx, root.Name()); freshErr == nil && fresh.GetIsGitRepo() {
				for _, candidate := range fresh.GetChanges() {
					if candidate.GetPath() == rel {
						change = candidate
						break
					}
				}
			}
		}
	}

	args := []string{"--literal-pathspecs", "diff", "--no-ext-diff", "--no-textconv", "--no-color", "-U" + strconv.FormatUint(uint64(contextLines), 10)}
	noIndex := false
	switch {
	case staged:
		args = append(args, "--cached")
		if change.GetOldPath() != "" && strings.HasPrefix(change.GetStatus(), "R") {
			oldPaths, err := validateGitFiles(root, []string{change.GetOldPath()})
			if err != nil {
				return nil, err
			}
			args = append(args, "--find-renames")
			paths = append(paths, oldPaths...)
		}
	case isUnmergedStatus(change.GetStatus()):
		// 普通补丁格式保留工作区冲突标记，也可由 go-gitdiff 解析统计。
		args = append(args, "--ours")
	default:
		// 统一工作区视图（HEAD ↔ Worktree）：自动支持未暂存跨目录重命名与已暂存合并差异，
		// 全程不触碰用户真实的 `.git/index`。
		_, topLevel := m.isGitRepoCached(ctx, root.Name())
		if topLevel == "" {
			topLevel = root.Name()
		}
		relPrefix := computeTopLevelRelPrefix(topLevel, root.Name())
		headCommit := status.GetHeadCommit()
		if headCommit == "" {
			headCommit, _ = readHeadCommit(ctx, topLevel)
		}

		if change != nil && change.GetOldPath() != "" && strings.HasPrefix(change.GetStatus(), "R") {
			oldPaths, err := validateGitFiles(root, []string{change.GetOldPath()})
			if err != nil {
				return nil, err
			}
			patch, err := buildVirtualRenamePatch(
				ctx,
				topLevel,
				headCommit,
				joinTopLevelRel(relPrefix, oldPaths[0]),
				joinTopLevelRel(relPrefix, rel),
				contextLines,
			)
			if err != nil {
				return nil, err
			}
			return parsedFileDiff(patch, maxBytes)
		}

		isNewFile := headCommit == "" ||
			(change != nil && (change.GetStatus() == "??" || change.GetStatus() == "A")) ||
			!isPathPresentInHead(ctx, topLevel, headCommit, joinTopLevelRel(relPrefix, rel))
		if isNewFile {
			if _, statErr := root.Lstat(rel); errors.Is(statErr, os.ErrNotExist) {
				return parsedFileDiff("", maxBytes)
			}
			noIndex = true
			args = append(args, "--no-index")
			paths = []string{"/dev/null", filepath.Join(root.Name(), filepath.FromSlash(rel))}
		} else {
			args = append(args, "HEAD")
		}
	}
	args = append(append(args, "--"), paths...)
	patch, stderr, err := runGit(ctx, root.Name(), args...)
	var exitErr *exec.ExitError
	if err != nil && !(noIndex && errors.As(err, &exitErr) && exitErr.ExitCode() == 1) {
		return nil, fmt.Errorf("git diff failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return parsedFileDiff(patch, maxBytes)
}

// StageWorkspaceFiles 暂存或取消暂存指定文件，空 paths 应用于整个工作区。
// 未创建首个提交时，取消暂存只移除索引条目并保留磁盘文件。
func (m *Manager) StageWorkspaceFiles(ctx context.Context, workspaceRoot string, paths []string, unstage bool) (*corev1.GetGitStatusResponse, error) {
	m.gitWrites.Lock()
	defer m.gitWrites.Unlock()
	root, adjustedPaths, err := m.openWorkspaceForRelativeList(ctx, workspaceRoot, paths, false)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if ok, _ := isGitRepo(ctx, root.Name()); !ok || ctx.Err() != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, newNotGitRepoError(workspaceRoot)
	}
	files, err := validateGitFiles(root, adjustedPaths)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		files = []string{"."}
	}

	args := []string{"add", "-A"}
	if unstage {
		_, stderr, headErr := runGit(ctx, root.Name(), "rev-parse", "--verify", "--quiet", "HEAD")
		var exitErr *exec.ExitError
		switch {
		case headErr == nil:
			args = []string{"reset", "-q", "HEAD"}
		case errors.As(headErr, &exitErr) && exitErr.ExitCode() == 1:
			args = []string{"rm", "-r", "--cached", "-f", "--ignore-unmatch"}
		default:
			return nil, fmt.Errorf("git resolve HEAD failed: %w (%s)", headErr, strings.TrimSpace(stderr))
		}
	}
	if err := runGitWrite(ctx, root.Name(), args, files); err != nil {
		return nil, err
	}
	m.gitCache.invalidateStatus(root.Name())
	status, err := m.gitStatusFresh(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	var changedPaths []string
	if len(adjustedPaths) > 0 {
		changedPaths = files
	}
	m.NotifyDiffChanged(WorkspaceDiffChangeEvent{
		WorkspaceRoot:  root.Name(),
		ChangedPaths:   changedPaths,
		GitChanged:     true,
		GitMetaChanged: len(changedPaths) == 0,
	})
	m.notifyLocalMutation(root.Name())
	return status, nil
}

// DiscardWorkspaceFiles 按统一 HEAD ↔ Worktree 视图丢弃指定文件变更：
// 对存在于 HEAD 的文件恢复至 HEAD（含同步清理该路径在索引中的残余变更，绝不波及其他文件）；
// 对重命名文件恢复原路径并移除新路径；对新建/未跟踪文件移除索引记录（若存在）与磁盘文件。
// 未解决的合并冲突禁止直接丢弃并返回 [contracts.ErrPreconditionFailed]；空 paths 返回 [contracts.ErrInvalidArgument]。
func (m *Manager) DiscardWorkspaceFiles(ctx context.Context, workspaceRoot string, paths []string) (*corev1.GetGitStatusResponse, error) {
	if len(paths) == 0 {
		return nil, fmt.Errorf("%w: paths must contain at least one file", contracts.ErrInvalidArgument)
	}
	m.gitWrites.Lock()
	defer m.gitWrites.Unlock()
	root, adjustedPaths, err := m.openWorkspaceForRelativeList(ctx, workspaceRoot, paths, false)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	ok, topLevel := isGitRepo(ctx, root.Name())
	if !ok || ctx.Err() != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, newNotGitRepoError(workspaceRoot)
	}
	if topLevel == "" {
		topLevel = root.Name()
	}
	files, err := validateGitFiles(root, adjustedPaths)
	if err != nil {
		return nil, err
	}

	indexArgs := append([]string{"--literal-pathspecs", "ls-files", "--cached", "-z", "--"}, files...)
	index, stderr, err := runGit(ctx, root.Name(), indexArgs...)
	if err != nil {
		return nil, fmt.Errorf("git ls-files failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	tracked := make(map[string]bool)
	for _, file := range strings.Split(index, "\x00") {
		if file != "" {
			tracked[file] = true
		}
	}
	// 破坏性丢弃操作必须使用强一致 Git 状态识别冲突、重命名与新建文件，严禁消费展示层长缓存。
	status, err := m.gitStatusFresh(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	changeByPath := make(map[string]*corev1.GitFileChange, len(status.GetChanges()))
	for _, change := range status.GetChanges() {
		if change != nil && change.GetPath() != "" {
			changeByPath[change.GetPath()] = change
		}
	}

	relPrefix := computeTopLevelRelPrefix(topLevel, root.Name())
	headCommit := status.GetHeadCommit()
	if headCommit == "" {
		headCommit, _ = readHeadCommit(ctx, topLevel)
	}

	var (
		restoreFromHead  []string
		unstageAndRemove []string
		notifyPaths      []string
	)
	seenRestore := make(map[string]bool)
	seenRemove := make(map[string]bool)
	seenNotify := make(map[string]bool)
	addRestore := func(p string) {
		if !seenRestore[p] {
			seenRestore[p] = true
			restoreFromHead = append(restoreFromHead, p)
		}
	}
	addRemove := func(p string) {
		if !seenRemove[p] {
			seenRemove[p] = true
			unstageAndRemove = append(unstageAndRemove, p)
		}
	}
	addNotify := func(p string) {
		if !seenNotify[p] {
			seenNotify[p] = true
			notifyPaths = append(notifyPaths, p)
		}
	}

	for _, file := range files {
		ch := changeByPath[file]
		if ch != nil && isUnmergedStatus(ch.GetStatus()) {
			return nil, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonGitConflict,
				fmt.Sprintf("cannot discard unresolved conflict %q", file),
				nil,
			)
		}
		addNotify(file)

		if ch != nil && ch.GetOldPath() != "" && strings.HasPrefix(ch.GetStatus(), "R") {
			oldValidated, vErr := validateGitFiles(root, []string{ch.GetOldPath()})
			if vErr != nil {
				return nil, vErr
			}
			oldFile := oldValidated[0]
			addNotify(oldFile)
			if oldFile != file {
				addRemove(file)
			}
			addRestore(oldFile)
			continue
		}

		if isPathPresentInHead(ctx, topLevel, headCommit, joinTopLevelRel(relPrefix, file)) {
			addRestore(file)
			continue
		}
		if tracked[file] || (ch != nil && (ch.GetStatus() == "??" || ch.GetStatus() == "A")) {
			addRemove(file)
			continue
		}
		return nil, fmt.Errorf("%w: no tracked or untracked file at %q", contracts.ErrNotFound, file)
	}

	// 先移除新建或重命名新路径，再从 HEAD 恢复原路径，避免大小写不敏感文件系统（macOS APFS）
	// 在仅改大小写重命名时误删刚恢复的原文件。
	if len(unstageAndRemove) > 0 {
		if err := runGitUnstagePathsIfTracked(ctx, root.Name(), unstageAndRemove); err != nil {
			return nil, err
		}
		for _, file := range unstageAndRemove {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			info, err := root.Lstat(file)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, workspacePathError(err)
			}
			if info.IsDir() {
				return nil, fmt.Errorf("%w: %q became a directory", contracts.ErrPreconditionFailed, file)
			}
			if err := root.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, workspacePathError(err)
			}
		}
	}
	if len(restoreFromHead) > 0 {
		if err := runGitWrite(ctx, root.Name(), []string{"restore", "--source=HEAD", "--staged", "--worktree"}, restoreFromHead); err != nil {
			return nil, err
		}
	}

	m.gitCache.invalidateStatus(root.Name())
	nextStatus, err := m.gitStatusFresh(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	m.NotifyDiffChanged(WorkspaceDiffChangeEvent{
		WorkspaceRoot: root.Name(),
		ChangedPaths:  notifyPaths,
		GitChanged:    true,
	})
	m.notifyLocalMutation(root.Name())
	return nextStatus, nil
}

// CommitWorkspaceChanges 提交工作树的暂存区并返回新提交哈希及最新状态。
// amend 为 true 且 message 为空白时保留原提交说明。普通提交需要非空说明。
func (m *Manager) CommitWorkspaceChanges(ctx context.Context, workspaceRoot, message string, amend bool) (string, *corev1.GetGitStatusResponse, error) {
	emptyMessage := strings.TrimSpace(message) == ""
	if (!amend && emptyMessage) || strings.ContainsRune(message, 0) {
		return "", nil, fmt.Errorf("%w: invalid commit message", contracts.ErrInvalidArgument)
	}
	m.gitWrites.Lock()
	defer m.gitWrites.Unlock()
	root, topLevel, err := m.openGitWorkspace(ctx, workspaceRoot)
	if err != nil {
		return "", nil, err
	}
	defer root.Close()
	if root.Name() != topLevel {
		return "", nil, fmt.Errorf("%w: commit requires the Git worktree root", contracts.ErrPreconditionFailed)
	}

	args := []string{"commit"}
	if amend {
		args = append(args, "--amend")
	}
	if emptyMessage {
		args = append(args, "--no-edit")
	} else {
		args = append(args, "-m", message)
	}
	if err := runGitWrite(ctx, root.Name(), args, nil); err != nil {
		return "", nil, err
	}
	m.gitCache.invalidateStatus(root.Name())
	status, err := m.gitStatusFresh(ctx, root.Name())
	if err != nil {
		return "", nil, err
	}
	m.NotifyDiffChanged(WorkspaceDiffChangeEvent{
		WorkspaceRoot:  root.Name(),
		GitChanged:     true,
		GitMetaChanged: true,
	})
	m.notifyLocalMutation(root.Name())
	return status.GetHeadCommit(), status, nil
}

// ==============================
// 私有 Git 命令执行与输出解析
// ==============================

func (m *Manager) runGit(ctx context.Context, dir string, args ...string) (string, string, error) {
	return runGitWithProxy(ctx, dir, m.networkProxy(), args...)
}

func runGit(ctx context.Context, dir string, args ...string) (string, string, error) {
	return runGitWithProxy(ctx, dir, nil, args...)
}

func runGitWithProxy(ctx context.Context, dir string, proxyMgr *netproxy.Manager, args ...string) (string, string, error) {
	cmdArgs := append([]string{"-C", dir}, args...)
	cmd := utility.NewHiddenCommandContext(ctx, "git", cmdArgs...)
	cmd.Env = buildGitCommandEnv(proxyMgr, args)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	return stdout.String(), stderr.String(), err
}

// buildGitCommandEnv 为 Git 子进程构造环境变量：
//   - 仅当子命令命中远端网络 I/O 集合（clone/fetch/pull/push/ls-remote/submodule）且 proxyMgr 非空时，
//     经 ScopeTerminal 注入代理并执行 FinalizeChildEnv；
//   - 高频本地只读/写命令（status/diff/log/rev-parse/branch/worktree 等）保持零代理开销且不唤醒本地桥接；
//   - 始终保留 GIT_TERMINAL_PROMPT=0 与 LC_ALL=C，绝不修改 GIT_SSH_COMMAND。
func buildGitCommandEnv(proxyMgr *netproxy.Manager, args []string) []string {
	base := os.Environ()
	if proxyMgr != nil && isRemoteNetworkGitSubcommand(args) {
		env := proxyMgr.ApplyProcessEnv(base, netproxy.ScopeTerminal)
		env = append(env, "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
		return netproxy.FinalizeChildEnv(env)
	}
	return append(base, "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
}

// isRemoteNetworkGitSubcommand 判定给定的 git 参数列表（跳过前置全局选项）是否属于会发起远端网络交互的子命令。
func isRemoteNetworkGitSubcommand(args []string) bool {
	switch extractGitSubcommand(args) {
	case "clone", "fetch", "pull", "push", "ls-remote", "submodule":
		return true
	default:
		return false
	}
}

func extractGitSubcommand(args []string) string {
	for i := 0; i < len(args); i++ {
		a := strings.TrimSpace(args[i])
		if a == "" {
			continue
		}
		if a == "--" {
			return ""
		}
		if strings.HasPrefix(a, "-") {
			switch a {
			case "-C", "-c", "--git-dir", "--work-tree", "--namespace", "--super-prefix", "--config-env":
				i++
			}
			continue
		}
		return strings.ToLower(a)
	}
	return ""
}

func isGitRepo(ctx context.Context, dir string) (bool, string) {
	out, _, err := runGit(ctx, dir, "--no-optional-locks", "rev-parse", "--is-inside-work-tree", "--show-toplevel")
	if err != nil {
		return false, ""
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != "true" {
		return false, ""
	}
	if len(lines) < 2 || strings.TrimSpace(lines[1]) == "" {
		return true, dir
	}
	top := strings.TrimSpace(lines[1])
	if resolved, rerr := filepath.EvalSymlinks(top); rerr == nil {
		top = resolved
	}
	return true, top
}

func parseGitStatusPorcelainV2(output string) *corev1.GetGitStatusResponse {
	resp := &corev1.GetGitStatusResponse{}
	records := strings.Split(output, "\x00")
	for i := 0; i < len(records); i++ {
		line := records[i]
		if line == "" {
			continue
		}
		switch {
		case strings.HasPrefix(line, "# branch.oid "):
			oid := strings.TrimSpace(strings.TrimPrefix(line, "# branch.oid "))
			if oid != "(initial)" {
				resp.HeadCommit = oid
			}
		case strings.HasPrefix(line, "# branch.head "):
			head := strings.TrimSpace(strings.TrimPrefix(line, "# branch.head "))
			if head == "(detached)" {
				resp.Branch = "HEAD"
			} else {
				resp.Branch = head
			}
		case strings.HasPrefix(line, "# branch.ab "):
			ab := strings.Fields(strings.TrimPrefix(line, "# branch.ab "))
			for _, tok := range ab {
				if strings.HasPrefix(tok, "+") {
					if n, err := strconv.Atoi(tok[1:]); err == nil {
						resp.Ahead = int32(n)
					}
				} else if strings.HasPrefix(tok, "-") {
					if n, err := strconv.Atoi(tok[1:]); err == nil {
						resp.Behind = int32(n)
					}
				}
			}
		case strings.HasPrefix(line, "1 "):
			// 格式: 1 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <path>
			parts := strings.SplitN(line, " ", 9)
			if len(parts) == 9 {
				xy := parts[1]
				resp.Changes = append(resp.Changes, &corev1.GitFileChange{
					Path:   parts[8],
					Status: xy,
					Staged: len(xy) > 0 && xy[0] != '.',
				})
			}
		case strings.HasPrefix(line, "2 "):
			// -z 模式将原路径放在紧随当前路径的独立记录中。
			parts := strings.SplitN(line, " ", 10)
			if len(parts) == 10 && i+1 < len(records) {
				xy := parts[1]
				i++
				resp.Changes = append(resp.Changes, &corev1.GitFileChange{
					Path:    parts[9],
					OldPath: records[i],
					Status:  xy,
					Staged:  len(xy) > 0 && xy[0] != '.',
				})
			}
		case strings.HasPrefix(line, "u "):
			// 格式: u <XY> <sub> <m1> <m2> <m3> <mW> <h1> <h2> <h3> <path>
			parts := strings.SplitN(line, " ", 11)
			if len(parts) == 11 {
				xy := parts[1]
				resp.Changes = append(resp.Changes, &corev1.GitFileChange{
					Path:   parts[10],
					Status: xy,
					Staged: len(xy) > 0 && xy[0] != '.',
				})
			}
		case strings.HasPrefix(line, "? "):
			resp.Changes = append(resp.Changes, &corev1.GitFileChange{
				Path:   strings.TrimPrefix(line, "? "),
				Status: "??",
				Staged: false,
			})
		}
	}
	resp.Dirty = len(resp.Changes) > 0
	return resp
}

func parseWorktreeListPorcelain(output string) []*corev1.WorktreeInfo {
	var (
		result  []*corev1.WorktreeInfo
		current *corev1.WorktreeInfo
	)
	flush := func() {
		if current != nil && current.Path != "" {
			if len(result) == 0 {
				current.IsMain = true
			}
			result = append(result, current)
		}
		current = nil
	}

	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		if line == "" {
			flush()
			continue
		}
		switch {
		case strings.HasPrefix(line, "worktree "):
			flush()
			current = &corev1.WorktreeInfo{
				Path: strings.TrimSpace(strings.TrimPrefix(line, "worktree ")),
			}
		case current == nil:
			continue
		case strings.HasPrefix(line, "HEAD "):
			current.HeadCommit = strings.TrimSpace(strings.TrimPrefix(line, "HEAD "))
		case strings.HasPrefix(line, "branch "):
			ref := strings.TrimSpace(strings.TrimPrefix(line, "branch "))
			current.Branch = strings.TrimPrefix(ref, "refs/heads/")
		case line == "detached":
			current.IsDetached = true
		}
	}
	flush()
	return result
}

func hasGitRefUnsafeChars(ref string) bool {
	for _, r := range ref {
		if r == 0 || unicode.IsSpace(r) || unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func resolveWorktreeTargetPath(rawPath string) (string, error) {
	cleaned := filepath.Clean(rawPath)
	if !filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("%w: worktree path %q must be absolute", contracts.ErrInvalidArgument, rawPath)
	}
	if st, err := os.Lstat(cleaned); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: target worktree path %q must not be a symlink", contracts.ErrPermissionDenied, rawPath)
	}
	cur := cleaned
	var tail []string
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			out := resolved
			for i := len(tail) - 1; i >= 0; i-- {
				out = filepath.Join(out, tail[i])
			}
			return filepath.Clean(out), nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: resolve worktree path %q: %v", contracts.ErrPermissionDenied, rawPath, err)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
	return cleaned, nil
}

func (m *Manager) validateWorktreeTargetPath(rawTarget, topLevel, root, managedWorktreesBase string) (string, error) {
	if strings.ContainsRune(rawTarget, 0) {
		return "", fmt.Errorf("%w: target worktree path contains NUL byte", contracts.ErrInvalidArgument)
	}
	if utility.HasParentSegment(rawTarget) {
		return "", fmt.Errorf("%w: target worktree path %q contains parent traversal '..'", contracts.ErrPermissionDenied, rawTarget)
	}
	cand := rawTarget
	if !filepath.IsAbs(cand) {
		cand = filepath.Join(topLevel, cand)
	}
	resolvedDest, err := resolveWorktreeTargetPath(cand)
	if err != nil {
		return "", err
	}

	var allowedBases []string
	addBase := func(p string) {
		if strings.TrimSpace(p) == "" {
			return
		}
		if resolved, rErr := resolveWorktreeTargetPath(p); rErr == nil {
			allowedBases = append(allowedBases, resolved)
		} else {
			allowedBases = append(allowedBases, filepath.Clean(p))
		}
	}
	addBase(managedWorktreesBase)
	if m != nil && strings.TrimSpace(m.daemonDir) != "" {
		addBase(filepath.Join(m.daemonDir, "worktrees"))
	}
	addBase(topLevel)
	addBase(root)

	for _, base := range allowedBases {
		if base == "" || resolvedDest == base {
			continue
		}
		if utility.IsPathWithinBase(resolvedDest, base) {
			return resolvedDest, nil
		}
	}
	return "", fmt.Errorf("%w: target worktree path %q escapes managed worktree and authorized workspace boundaries", contracts.ErrPermissionDenied, rawTarget)
}

func sanitizeBranchForPath(branch string) string {
	var b strings.Builder
	for _, r := range branch {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	s := strings.Trim(b.String(), "-.")
	if s == "" {
		return "wt"
	}
	return s
}

const maxDiffBytes = 512 * 1024

func (m *Manager) openGitWorkspace(ctx context.Context, workspaceRoot string) (*os.Root, string, error) {
	root, err := m.openWorkspace(ctx, workspaceRoot)
	if err != nil {
		return nil, "", err
	}
	ok, topLevel := isGitRepo(ctx, root.Name())
	if !ok || ctx.Err() != nil {
		root.Close()
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		return nil, "", newNotGitRepoError(workspaceRoot)
	}
	return root, topLevel, nil
}

// validateGitFiles 检查 Git 路径字面量及其各级父目录，允许索引中仍存在的已删除文件。
func validateGitFiles(root *os.Root, paths []string) ([]string, error) {
	var files []string
	seen := make(map[string]bool)
	for _, input := range paths {
		rel, err := workspacePath(input, false)
		if err != nil {
			return nil, err
		}
		if seen[rel] {
			continue
		}
		if err := validateGitFile(root, rel); err != nil {
			return nil, err
		}
		seen[rel] = true
		files = append(files, rel)
	}
	return files, nil
}

func validateGitFile(root *os.Root, rel string) error {
	var current string
	parts := strings.Split(rel, "/")
	for _, part := range parts {
		if strings.EqualFold(part, ".git") {
			return fmt.Errorf("%w: Git metadata path %q", contracts.ErrInvalidArgument, rel)
		}
	}
	for i, part := range parts {
		current = path.Join(current, part)
		info, err := root.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return workspacePathError(err)
		}
		if i < len(parts)-1 {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: Git path crosses symlink %q", os.ErrPermission, current)
			}
			if !info.IsDir() {
				return fmt.Errorf("%w: %q is not a directory", contracts.ErrInvalidArgument, current)
			}
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			_, err := root.Stat(current)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return workspacePathError(err)
			}
		} else if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %q is not a regular file", contracts.ErrInvalidArgument, current)
		}
	}
	return nil
}

func runGitWrite(ctx context.Context, root string, args, paths []string) error {
	cmd := append([]string{"--literal-pathspecs"}, args...)
	if len(paths) > 0 {
		cmd = append(append(cmd, "--"), paths...)
	}
	_, stderr, err := runGit(ctx, root, cmd...)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return classifyGitWriteError(args[0], stderr, err)
}

func newNotGitRepoError(dir string) error {
	targetName := strings.TrimSpace(filepath.Base(filepath.Clean(dir)))
	if targetName == "" || targetName == "." || targetName == string(filepath.Separator) {
		targetName = "workspace"
	}
	return contracts.NewCodedError(
		contracts.ErrPreconditionFailed,
		contracts.ReasonProjectNotGitRepo,
		fmt.Sprintf("%s is not a git repository", targetName),
		map[string]string{"target_name": targetName},
	)
}

func classifyGitWorktreeAddError(cause error, stderr, branch, baseRef string) error {
	msg := strings.TrimSpace(stderr)
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "already exists") || strings.Contains(lower, "already checked out") || strings.Contains(lower, "already used by worktree"):
		meta := map[string]string{"branch": branch}
		return contracts.WrapCodedError(
			contracts.ErrAlreadyExists,
			contracts.ReasonGitBranchAlreadyExists,
			cause,
			fmt.Sprintf("git worktree add failed: branch %q already exists or is checked out", branch),
			meta,
		).WithViolations(contracts.NewFieldViolation("branch", contracts.ReasonGitBranchAlreadyExists, meta))
	case strings.Contains(lower, "is not a valid branch name") || strings.Contains(lower, "not a valid branch name"):
		meta := map[string]string{"branch": branch}
		return contracts.WrapCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonGitBranchInvalidName,
			cause,
			fmt.Sprintf("git worktree add failed: invalid branch name %q", branch),
			meta,
		).WithViolations(contracts.NewFieldViolation("branch", contracts.ReasonGitBranchInvalidName, meta))
	case strings.Contains(lower, "invalid reference") || strings.Contains(lower, "not a valid object name") || strings.Contains(lower, "unknown revision"):
		refName := baseRef
		if refName == "" {
			refName = branch
		}
		meta := map[string]string{"branch": refName}
		return contracts.WrapCodedError(
			contracts.ErrNotFound,
			contracts.ReasonGitBranchNotFound,
			cause,
			fmt.Sprintf("git worktree add failed: branch or ref %q not found", refName),
			meta,
		)
	case strings.Contains(lower, "conflict") || strings.Contains(lower, "unmerged"):
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonGitConflict,
			cause,
			"git worktree add failed due to conflict",
			nil,
		)
	case strings.Contains(lower, "could not read from remote") || strings.Contains(lower, "failed to connect") || strings.Contains(lower, "authentication failed"):
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonGitRemoteFailed,
			cause,
			"git worktree add failed communicating with remote",
			nil,
		)
	default:
		return fmt.Errorf("git worktree add failed: %w (%s)", cause, msg)
	}
}

func classifyGitWriteError(subcmd, stderr string, cause error) error {
	msg := strings.TrimSpace(stderr)
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "conflict") || strings.Contains(lower, "unmerged") || strings.Contains(lower, "unresolved conflict") || strings.Contains(lower, "merge_head"):
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonGitConflict,
			cause,
			fmt.Sprintf("git %s failed due to conflict", subcmd),
			nil,
		)
	case strings.Contains(lower, "could not read from remote") || strings.Contains(lower, "unable to access") || strings.Contains(lower, "failed to connect") || strings.Contains(lower, "authentication failed") || strings.Contains(lower, "rejected"):
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonGitRemoteFailed,
			cause,
			fmt.Sprintf("git %s failed communicating with remote", subcmd),
			nil,
		)
	default:
		return fmt.Errorf("%w: git %s failed: %w (%s)", contracts.ErrPreconditionFailed, subcmd, cause, msg)
	}
}

func isUnmergedStatus(code string) bool {
	switch code {
	case "DD", "AU", "UD", "UA", "DU", "AA", "UU":
		return true
	default:
		return false
	}
}

func parsedFileDiff(patch string, maxBytes uint32) (*corev1.GetFileDiffResponse, error) {
	files, _, err := gitdiff.Parse(strings.NewReader(patch))
	if err != nil {
		return nil, fmt.Errorf("parse git diff: %w", err)
	}
	resp := &corev1.GetFileDiffResponse{}
	for _, file := range files {
		resp.IsBinary = resp.IsBinary || file.IsBinary
		for _, fragment := range file.TextFragments {
			resp.HunkCount++
			resp.Additions += uint32(fragment.LinesAdded)
			resp.Deletions += uint32(fragment.LinesDeleted)
		}
	}
	limit := int(byteLimit(maxBytes, maxDiffBytes))
	if len(patch) > limit {
		resp.Truncated = true
		patch = patch[:limit]
		patch = patch[:utility.CompleteUTF8Prefix([]byte(patch))]
	}
	if !utf8.ValidString(patch) {
		resp.IsBinary = true
		return resp, nil
	}
	resp.UnifiedDiff = patch
	return resp, nil
}

type gitNumstatEntry struct {
	additions uint32
	deletions uint32
	isBinary  bool
}

const (
	maxUntrackedStatBytes      = 512 * 1024
	maxUntrackedStatFiles      = 100
	maxUntrackedStatTotalBytes = 8 * 1024 * 1024
	untrackedStatTimeBudget    = 1500 * time.Millisecond
	gitNumstatTimeout          = 4 * time.Second
)

// populateGitChangeStats 一次性并发计算全部变更文件的增删行数统计（numstat），
// 与重型单文件补丁读取（GetFileDiff）解耦，使列表秒显 +N/-M 而正文保持按需懒加载。
// 对子进程与未跟踪文件扫描均施加显式文件数、字节数与时间预算上限，避免大型产物目录拖挂守护进程。
func (m *Manager) populateGitChangeStats(ctx context.Context, root, relPrefix string, changes []*corev1.GitFileChange) {
	var needUnstaged, needStaged, needUntracked bool
	for _, change := range changes {
		if change.Status == "??" {
			needUntracked = true
			continue
		}
		if len(change.Status) == 2 {
			if change.Status[0] != '.' {
				needStaged = true
			}
			if change.Status[1] != '.' {
				needUnstaged = true
			}
		} else if change.Staged {
			needStaged = true
		} else {
			needUnstaged = true
		}
	}

	var (
		wg            sync.WaitGroup
		unstagedStats map[string]gitNumstatEntry
		stagedStats   map[string]gitNumstatEntry
	)
	if needUnstaged {
		wg.Add(1)
		go func() {
			defer wg.Done()
			numCtx, cancel := context.WithTimeout(ctx, gitNumstatTimeout)
			defer cancel()
			if out, _, err := runGit(numCtx, root, "--no-optional-locks", "diff", "--numstat", "-z", "--", "."); err == nil {
				unstagedStats = parseGitNumstatZ(out, relPrefix)
			}
		}()
	}
	if needStaged {
		wg.Add(1)
		go func() {
			defer wg.Done()
			numCtx, cancel := context.WithTimeout(ctx, gitNumstatTimeout)
			defer cancel()
			if out, _, err := runGit(numCtx, root, "--no-optional-locks", "diff", "--cached", "--numstat", "-z", "--", "."); err == nil {
				stagedStats = parseGitNumstatZ(out, relPrefix)
			}
		}()
	}

	var fsRoot *os.Root
	if needUntracked {
		if opened, err := os.OpenRoot(root); err == nil {
			fsRoot = opened
			defer fsRoot.Close()
		}
	}

	wg.Wait()

	untrackedCount := 0
	var untrackedBytes int64
	untrackedDeadline := time.Now().Add(untrackedStatTimeBudget)
	untrackedBudgetExhausted := false

	for _, change := range changes {
		if change.Status == "??" {
			if fsRoot == nil || untrackedBudgetExhausted {
				continue
			}
			if ctx.Err() != nil || untrackedCount >= maxUntrackedStatFiles || untrackedBytes >= maxUntrackedStatTotalBytes || time.Now().After(untrackedDeadline) {
				untrackedBudgetExhausted = true
				continue
			}
			if entry, bytesRead, ok := countUntrackedFileStat(fsRoot, change.Path, maxUntrackedStatTotalBytes-untrackedBytes); ok {
				untrackedCount++
				untrackedBytes += bytesRead
				change.Additions = entry.additions
				change.Deletions = 0
				change.IsBinary = entry.isBinary
				change.HasStats = true
			}
			continue
		}

		if st, ok := stagedStats[change.Path]; ok {
			change.StagedAdditions = st.additions
			change.StagedDeletions = st.deletions
			change.StagedIsBinary = st.isBinary
			change.HasStagedStats = true
		}
		if un, ok := unstagedStats[change.Path]; ok {
			change.Additions = un.additions
			change.Deletions = un.deletions
			change.IsBinary = un.isBinary
			change.HasStats = true
		} else if change.HasStagedStats {
			// 单侧仅暂存修改时镜像写入主统计字段，方便直接消费单侧字段的调用方。
			change.Additions = change.StagedAdditions
			change.Deletions = change.StagedDeletions
			change.IsBinary = change.StagedIsBinary
			change.HasStats = true
		}
	}
}

// parseGitNumstatZ 解析 `git diff --numstat -z` 输出（含普通路径、二进制 `-\t-` 与重命名三段记录）。
func parseGitNumstatZ(output, relPrefix string) map[string]gitNumstatEntry {
	stats := make(map[string]gitNumstatEntry)
	records := strings.Split(output, "\x00")
	for i := 0; i < len(records); i++ {
		rec := records[i]
		if rec == "" {
			continue
		}
		parts := strings.SplitN(rec, "\t", 3)
		if len(parts) < 3 {
			continue
		}
		filePath := parts[2]
		if filePath == "" {
			// -z 模式下重命名记录格式为: "<add>\t<del>\t\0<old_path>\0<new_path>\0"
			if i+2 >= len(records) {
				break
			}
			filePath = records[i+2]
			i += 2
		}
		if relPrefix != "" {
			filePath = strings.TrimPrefix(filePath, relPrefix)
		}
		if filePath == "" {
			continue
		}
		if parts[0] == "-" || parts[1] == "-" {
			stats[filePath] = gitNumstatEntry{isBinary: true}
			continue
		}
		add, errA := strconv.ParseUint(parts[0], 10, 32)
		del, errD := strconv.ParseUint(parts[1], 10, 32)
		if errA != nil || errD != nil {
			continue
		}
		stats[filePath] = gitNumstatEntry{
			additions: uint32(add),
			deletions: uint32(del),
		}
	}
	return stats
}

// countUntrackedFileStat 经由 os.Root 安全统计未跟踪普通文件的行数与二进制判定（零子进程 fork）。
// 返回统计结果、本次消耗的读取字节数与是否成功；若超出单文件或剩余总字节预算则安全跳过。
func countUntrackedFileStat(root *os.Root, relPath string, remainingBudget int64) (gitNumstatEntry, int64, bool) {
	if relPath == "" || strings.HasPrefix(relPath, "/") || strings.Contains(relPath, "..") {
		return gitNumstatEntry{}, 0, false
	}
	info, err := root.Lstat(relPath)
	if err != nil || !info.Mode().IsRegular() {
		return gitNumstatEntry{}, 0, false
	}
	if info.Size() == 0 {
		return gitNumstatEntry{additions: 0}, 0, true
	}
	if info.Size() > maxUntrackedStatBytes || (remainingBudget > 0 && info.Size() > remainingBudget) {
		return gitNumstatEntry{}, 0, false
	}
	f, err := root.Open(relPath)
	if err != nil {
		return gitNumstatEntry{}, 0, false
	}
	defer f.Close()

	readLimit := int64(maxUntrackedStatBytes)
	if remainingBudget > 0 && remainingBudget < readLimit {
		readLimit = remainingBudget
	}
	data, err := io.ReadAll(io.LimitReader(f, readLimit+1))
	if err != nil || int64(len(data)) > readLimit {
		return gitNumstatEntry{}, 0, false
	}
	probeLen := len(data)
	if probeLen > 8192 {
		probeLen = 8192
	}
	if bytes.IndexByte(data[:probeLen], 0) >= 0 {
		return gitNumstatEntry{isBinary: true}, int64(len(data)), true
	}
	lines := uint32(bytes.Count(data, []byte{'\n'}))
	if len(data) > 0 && data[len(data)-1] != '\n' {
		lines++
	}
	return gitNumstatEntry{additions: lines}, int64(len(data)), true
}
