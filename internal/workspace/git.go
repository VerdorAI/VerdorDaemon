package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bluekeyes/go-gitdiff/gitdiff"
)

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

	ok, topLevel := isGitRepo(ctx, root)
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
	if prefix, err := filepath.Rel(topLevel, root); err == nil && prefix != "." {
		prefix = filepath.ToSlash(prefix) + "/"
		for _, change := range resp.Changes {
			change.Path = strings.TrimPrefix(change.Path, prefix)
			if strings.HasPrefix(change.OldPath, prefix) {
				change.OldPath = strings.TrimPrefix(change.OldPath, prefix)
			} else {
				change.OldPath = ""
			}
		}
	}
	resp.IsGitRepo = true
	return resp, nil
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
		return false, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, resolved)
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
	ok, _ := isGitRepo(ctx, root)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, root)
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
		if dirty, derr := m.IsDirty(ctx, wt.Path); derr == nil {
			wt.Dirty = dirty
		}
	}
	return wts, nil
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
		return nil, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, root)
	}

	branch = strings.TrimSpace(branch)
	if branch == "" {
		return nil, fmt.Errorf("%w: branch is required", contracts.ErrInvalidArgument)
	}
	if strings.Contains(branch, "..") || strings.HasPrefix(branch, "-") {
		return nil, fmt.Errorf("%w: invalid branch name %q", contracts.ErrInvalidArgument, branch)
	}

	dest := strings.TrimSpace(targetPath)
	if dest == "" {
		repoName := filepath.Base(topLevel)
		sanitized := sanitizeBranchForPath(branch)
		dest = filepath.Join(filepath.Dir(topLevel), ".verdor-worktrees", fmt.Sprintf("%s-%s", repoName, sanitized))
	} else if !filepath.IsAbs(dest) {
		dest = filepath.Join(topLevel, dest)
	}
	dest = filepath.Clean(dest)

	if info, statErr := os.Stat(dest); statErr == nil {
		if !info.IsDir() {
			return nil, fmt.Errorf("%w: target path %s already exists", contracts.ErrAlreadyExists, dest)
		}
		entries, readErr := os.ReadDir(dest)
		if readErr == nil && len(entries) > 0 {
			return nil, fmt.Errorf("%w: target directory %s is not empty", contracts.ErrAlreadyExists, dest)
		}
	}

	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return nil, fmt.Errorf("create worktree parent dir: %w", err)
	}

	// 检测目标本地分支是否已存在，已存在则直接检出而非 -b 新建。
	_, _, refErr := runGit(ctx, topLevel, "show-ref", "--verify", "--quiet", "refs/heads/"+branch)
	var args []string
	if refErr == nil {
		args = []string{"worktree", "add", dest, branch}
	} else {
		args = []string{"worktree", "add", "-b", branch, dest}
		if ref := strings.TrimSpace(baseRef); ref != "" {
			args = append(args, ref)
		}
	}

	if _, stderr, err := runGit(ctx, topLevel, args...); err != nil {
		return nil, fmt.Errorf("git worktree add failed: %w (%s)", err, strings.TrimSpace(stderr))
	}

	resolvedDest := dest
	if r, rerr := filepath.EvalSymlinks(dest); rerr == nil {
		resolvedDest = r
	}

	// 回查权威 worktree 列表以补齐提交与属性信息。
	wts, err := m.ListWorktrees(ctx, topLevel)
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
		return fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, root)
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
	}

	wts, err := m.ListWorktrees(ctx, topLevel)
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
	if target.IsMain {
		return fmt.Errorf("%w: cannot remove main git worktree %s", contracts.ErrPreconditionFailed, wtPath)
	}

	if !force {
		dirty, derr := m.IsDirty(ctx, wtPath)
		if derr != nil && !errors.Is(derr, contracts.ErrNotFound) {
			return derr
		}
		if dirty {
			return fmt.Errorf("%w: %s", contracts.ErrDirtyWorktree, wtPath)
		}
	}

	args := []string{"worktree", "remove"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, wtPath)

	if _, stderr, err := runGit(ctx, topLevel, args...); err != nil {
		return fmt.Errorf("git worktree remove failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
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
	ok, _ := isGitRepo(ctx, root.Name())
	if !ok || ctx.Err() != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, workspaceRoot)
	}
	paths, err := validateGitFiles(root, []string{resolvedRel})
	if err != nil {
		return nil, err
	}
	rel := paths[0]
	if contextLines == 0 {
		contextLines = 3
	}

	status, err := m.GitStatus(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	var change *corev1.GitFileChange
	for _, candidate := range status.GetChanges() {
		if candidate.GetPath() == rel {
			change = candidate
			break
		}
	}

	args := []string{"--literal-pathspecs", "diff", "--no-ext-diff", "--no-textconv", "--no-color", "-U" + strconv.FormatUint(uint64(contextLines), 10)}
	noIndex := !staged && change.GetStatus() == "??"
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
	case noIndex:
		args = append(args, "--no-index")
		paths = []string{"/dev/null", filepath.Join(root.Name(), filepath.FromSlash(rel))}
	case isUnmergedStatus(change.GetStatus()):
		// 普通补丁格式保留工作区冲突标记，也可由 go-gitdiff 解析统计。
		args = append(args, "--ours")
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
		return nil, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, workspaceRoot)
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
	return m.GitStatus(ctx, root.Name())
}

// DiscardWorkspaceFiles 恢复指定文件的工作区内容，保留暂存区，移除未跟踪文件。
// 空 paths 返回 [contracts.ErrInvalidArgument]；执行前校验所有路径及索引归属。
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
	if ok, _ := isGitRepo(ctx, root.Name()); !ok || ctx.Err() != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, workspaceRoot)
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
		tracked[file] = true
	}
	status, err := m.GitStatus(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	untracked := make(map[string]bool)
	for _, change := range status.GetChanges() {
		if change.GetStatus() == "??" {
			untracked[change.GetPath()] = true
		}
	}

	var restore, remove []string
	for _, file := range files {
		switch {
		case tracked[file]:
			restore = append(restore, file)
		case untracked[file]:
			remove = append(remove, file)
		default:
			return nil, fmt.Errorf("%w: no tracked or untracked file at %q", contracts.ErrNotFound, file)
		}
	}
	if len(restore) > 0 {
		if err := runGitWrite(ctx, root.Name(), []string{"restore", "--worktree"}, restore); err != nil {
			return nil, err
		}
	}
	for _, file := range remove {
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
	return m.GitStatus(ctx, root.Name())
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
	status, err := m.GitStatus(ctx, root.Name())
	if err != nil {
		return "", nil, err
	}
	return status.GetHeadCommit(), status, nil
}

// ==============================
// 私有 Git 命令执行与输出解析
// ==============================

func runGit(ctx context.Context, dir string, args ...string) (string, string, error) {
	cmdArgs := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	return stdout.String(), stderr.String(), err
}

func isGitRepo(ctx context.Context, dir string) (bool, string) {
	out, _, err := runGit(ctx, dir, "rev-parse", "--is-inside-work-tree")
	if err != nil || strings.TrimSpace(out) != "true" {
		return false, ""
	}
	topOut, _, topErr := runGit(ctx, dir, "rev-parse", "--show-toplevel")
	if topErr != nil {
		return true, dir
	}
	top := strings.TrimSpace(topOut)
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
		return nil, "", fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, workspaceRoot)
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
	return fmt.Errorf("%w: git %s failed: %w (%s)", contracts.ErrPreconditionFailed, args[0], err, strings.TrimSpace(stderr))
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
		patch = patch[:completeUTF8Prefix([]byte(patch))]
	}
	if !utf8.ValidString(patch) {
		resp.IsBinary = true
		return resp, nil
	}
	resp.UnifiedDiff = patch
	return resp, nil
}
