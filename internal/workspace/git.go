package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func runGit(ctx context.Context, dir string, args ...string) (string, string, error) {
	cmdArgs := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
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

// GitStatus returns Git repository branch, HEAD commit, ahead/behind counts,
// dirty flag, and file changes via `git status --porcelain=v2 --branch`.
// Non-Git directories gracefully return IsGitRepo=false without error.
func (m *Manager) GitStatus(ctx context.Context, workspaceRoot string) (*corev1.GetGitStatusResponse, error) {
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}

	ok, _ := isGitRepo(ctx, root)
	if !ok {
		return &corev1.GetGitStatusResponse{
			IsGitRepo: false,
		}, nil
	}

	stdout, stderr, err := runGit(ctx, root, "status", "--porcelain=v2", "--branch")
	if err != nil {
		return nil, fmt.Errorf("git status failed: %w (%s)", err, strings.TrimSpace(stderr))
	}

	resp := parseGitStatusPorcelainV2(stdout)
	resp.IsGitRepo = true
	return resp, nil
}

func parseGitStatusPorcelainV2(output string) *corev1.GetGitStatusResponse {
	resp := &corev1.GetGitStatusResponse{}
	lines := strings.Split(output, "\n")
	for _, rawLine := range lines {
		line := strings.TrimRight(rawLine, "\r")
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
			// Format: 1 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <path>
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
			// Format: 2 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <X><score> <path><tab><origPath>
			parts := strings.SplitN(line, " ", 10)
			if len(parts) == 10 {
				xy := parts[1]
				pathPair := strings.SplitN(parts[9], "\t", 2)
				newPath := pathPair[0]
				oldPath := ""
				if len(pathPair) == 2 {
					oldPath = pathPair[1]
				}
				resp.Changes = append(resp.Changes, &corev1.GitFileChange{
					Path:    newPath,
					OldPath: oldPath,
					Status:  xy,
					Staged:  len(xy) > 0 && xy[0] != '.',
				})
			}
		case strings.HasPrefix(line, "u "):
			// Format: u <XY> <sub> <m1> <m2> <m3> <mW> <h1> <h2> <h3> <path>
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

// IsDirty checks whether the Git worktree at dir has any uncommitted or untracked changes.
func (m *Manager) IsDirty(ctx context.Context, dir string) (bool, error) {
	resolved, err := m.ValidateRoot(ctx, dir)
	if err != nil {
		return false, err
	}
	ok, _ := isGitRepo(ctx, resolved)
	if !ok {
		return false, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, resolved)
	}
	stdout, stderr, err := runGit(ctx, resolved, "status", "--porcelain=v1")
	if err != nil {
		return false, fmt.Errorf("git status failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout) != "", nil
}

// ListWorktrees parses `git worktree list --porcelain` and populates dirty status.
func (m *Manager) ListWorktrees(ctx context.Context, workspaceRoot string) ([]*corev1.WorktreeInfo, error) {
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}
	ok, _ := isGitRepo(ctx, root)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not a git repository", contracts.ErrPreconditionFailed, root)
	}

	stdout, stderr, err := runGit(ctx, root, "worktree", "list", "--porcelain")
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

// CreateWorktree creates an isolated Git worktree for branch (creating the branch
// from baseRef/HEAD if it does not already exist).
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
		dest = filepath.Join(filepath.Dir(topLevel), ".zephyr-worktrees", fmt.Sprintf("%s-%s", repoName, sanitized))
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

	// Check if local branch already exists.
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

	// Query authoritative worktree metadata.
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

// RemoveWorktree safely removes a non-main Git worktree.
// When force is false and the worktree has uncommitted or untracked changes,
// it refuses removal and returns contracts.ErrDirtyWorktree.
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
