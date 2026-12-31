// 虚拟全量工作区差异计算（HEAD ↔ Worktree）：在不改写真实 `.git/index` 的前提下，
// 经临时隔离索引统一合并已暂存/未暂存/未跟踪变更并自动识别跨目录重命名（R）。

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
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有常量与临时隔离索引执行器
// ==============================

const (
	// Git 规范空树 SHA-1，用于在尚未产生首次提交（unborn HEAD）时对比全部工作区文件。
	gitEmptyTreeHash = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	// 虚拟全量索引单次装载路径上限；超出时安全回退基础列表统计以防极端大仓耗时过长。
	maxVirtualIndexPaths = 2000
)

func runGitWithExtraEnv(
	ctx context.Context,
	dir string,
	extraEnv []string,
	stdinData []byte,
	args ...string,
) (string, string, error) {
	cmdArgs := append([]string{"-C", dir}, args...)
	cmd := utility.NewHiddenCommandContext(ctx, "git", cmdArgs...)
	env := append(buildGitCommandEnv(nil, args), "GIT_OPTIONAL_LOCKS=0")
	env = append(env, extraEnv...)
	cmd.Env = env
	if len(stdinData) > 0 {
		cmd.Stdin = bytes.NewReader(stdinData)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	return stdout.String(), stderr.String(), err
}

// ==============================
// 私有虚拟全量 HEAD ↔ Worktree 变更合并与重命名检测
// ==============================

type unifiedNameStatusEntry struct {
	status  string
	path    string
	oldPath string
}

// computeUnifiedWorktreeChanges 在临时隔离的 GIT_INDEX_FILE 中对本次脏路径执行一次只读全量对比，
// 返回合并后的 HEAD ↔ Worktree 单一变更列表（含未暂存跨目录 R 重命名检测与精确 numstat）。
// 全程绝不读写用户真实的 `.git/index`。
func computeUnifiedWorktreeChanges(
	ctx context.Context,
	topLevel, relPrefix, headCommit string,
	rawChanges []*corev1.GitFileChange,
) ([]*corev1.GitFileChange, bool) {
	if len(rawChanges) == 0 {
		return nil, true
	}
	if relPrefix != "" && !strings.HasSuffix(relPrefix, "/") {
		relPrefix += "/"
	}

	rawUntrackedTop := make(map[string]bool)
	seenPaths := make(map[string]struct{}, len(rawChanges)*2)
	topPaths := make([]string, 0, len(rawChanges)*2)

	addTopPath := func(rel string) {
		rel = strings.TrimSpace(rel)
		if rel == "" {
			return
		}
		topRel := joinTopLevelRel(relPrefix, rel)
		if topRel == "" {
			return
		}
		if _, dup := seenPaths[topRel]; dup {
			return
		}
		seenPaths[topRel] = struct{}{}
		topPaths = append(topPaths, topRel)
	}

	for _, ch := range rawChanges {
		if ch == nil || isUnmergedStatus(ch.GetStatus()) {
			continue
		}
		addTopPath(ch.GetPath())
		addTopPath(ch.GetOldPath())
		if ch.GetStatus() == "??" {
			rawUntrackedTop[joinTopLevelRel(relPrefix, ch.GetPath())] = true
		}
	}

	if len(topPaths) == 0 {
		return nil, true
	}
	if len(topPaths) > maxVirtualIndexPaths {
		return nil, false
	}

	vCtx, cancel := context.WithTimeout(ctx, gitNumstatTimeout)
	defer cancel()

	// 过滤出磁盘上仍存在或确在 HEAD 树中的路径，避免 AD/RD（暂存新增后又从磁盘删除）
	// 在空虚拟索引下触发 `git add` 的 pathspec 未命中错误。
	effectivePaths := make([]string, 0, len(topPaths))
	var missingOnDisk []string
	for _, p := range topPaths {
		if _, lstatErr := os.Lstat(filepath.Join(topLevel, filepath.FromSlash(p))); lstatErr == nil {
			effectivePaths = append(effectivePaths, p)
		} else {
			missingOnDisk = append(missingOnDisk, p)
		}
	}
	if len(missingOnDisk) > 0 && headCommit != "" {
		inHead, ok := filterPathsPresentInHead(vCtx, topLevel, headCommit, missingOnDisk)
		if !ok {
			return nil, false
		}
		effectivePaths = append(effectivePaths, inHead...)
	}
	if len(effectivePaths) == 0 {
		return nil, true
	}

	tmpDir, err := os.MkdirTemp("", "verdor-git-vidx-*")
	if err != nil {
		return nil, false
	}
	defer os.RemoveAll(tmpDir)

	tmpIdx := filepath.Join(tmpDir, "index")
	idxEnv := []string{"GIT_INDEX_FILE=" + tmpIdx}

	if headCommit != "" {
		if _, _, err := runGitWithExtraEnv(vCtx, topLevel, idxEnv, nil, "read-tree", headCommit); err != nil {
			return nil, false
		}
	}

	var pathspecBuf bytes.Buffer
	for _, p := range effectivePaths {
		pathspecBuf.WriteString(p)
		pathspecBuf.WriteByte(0)
	}
	if _, _, err := runGitWithExtraEnv(
		vCtx,
		topLevel,
		idxEnv,
		pathspecBuf.Bytes(),
		"--literal-pathspecs",
		"add",
		"-A",
		"-f",
		"--pathspec-from-file=-",
		"--pathspec-file-nul",
	); err != nil {
		return nil, false
	}

	baseTree := headCommit
	if baseTree == "" {
		baseTree = gitEmptyTreeHash
	}
	scopePath := "."
	if cleanPrefix := strings.TrimSuffix(relPrefix, "/"); cleanPrefix != "" {
		scopePath = cleanPrefix
	}

	var (
		wg            sync.WaitGroup
		nameStatusOut string
		nameStatusErr error
		numstatOut    string
		numstatErr    error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		nameStatusOut, _, nameStatusErr = runGitWithExtraEnv(
			vCtx,
			topLevel,
			idxEnv,
			nil,
			"--literal-pathspecs",
			"diff",
			"--cached",
			"--no-ext-diff",
			"--no-textconv",
			"--no-color",
			"-M",
			"--name-status",
			"-z",
			baseTree,
			"--",
			scopePath,
		)
	}()
	go func() {
		defer wg.Done()
		numstatOut, _, numstatErr = runGitWithExtraEnv(
			vCtx,
			topLevel,
			idxEnv,
			nil,
			"--literal-pathspecs",
			"diff",
			"--cached",
			"--no-ext-diff",
			"--no-textconv",
			"--no-color",
			"-M",
			"--numstat",
			"-z",
			baseTree,
			"--",
			scopePath,
		)
	}()
	wg.Wait()

	if nameStatusErr != nil {
		return nil, false
	}

	entries := parseGitNameStatusZ(nameStatusOut)
	var numstats map[string]gitNumstatEntry
	if numstatErr == nil {
		numstats = parseGitNumstatZ(numstatOut, relPrefix)
	}

	out := make([]*corev1.GitFileChange, 0, len(entries))
	for _, entry := range entries {
		topPath := entry.path
		relPath := topPath
		if relPrefix != "" {
			if !strings.HasPrefix(topPath, relPrefix) {
				continue
			}
			relPath = strings.TrimPrefix(topPath, relPrefix)
		}
		if relPath == "" {
			continue
		}

		oldRel := ""
		if entry.oldPath != "" {
			if relPrefix == "" {
				oldRel = entry.oldPath
			} else if strings.HasPrefix(entry.oldPath, relPrefix) {
				oldRel = strings.TrimPrefix(entry.oldPath, relPrefix)
			}
		}

		statusCode := normalizeUnifiedDiffStatus(entry.status, rawUntrackedTop[topPath])
		change := &corev1.GitFileChange{
			Path:    relPath,
			OldPath: oldRel,
			Status:  statusCode,
			Staged:  false,
		}
		if stat, ok := numstats[relPath]; ok {
			change.Additions = stat.additions
			change.Deletions = stat.deletions
			change.IsBinary = stat.isBinary
			change.HasStats = true
		}
		out = append(out, change)
	}
	return out, true
}

func parseGitNameStatusZ(output string) []unifiedNameStatusEntry {
	records := strings.Split(output, "\x00")
	out := make([]unifiedNameStatusEntry, 0, len(records)/2)
	for i := 0; i < len(records); i++ {
		code := records[i]
		if code == "" {
			continue
		}
		if (strings.HasPrefix(code, "R") || strings.HasPrefix(code, "C")) && i+2 < len(records) {
			oldP := records[i+1]
			newP := records[i+2]
			i += 2
			if newP != "" {
				out = append(out, unifiedNameStatusEntry{
					status:  code[:1],
					path:    newP,
					oldPath: oldP,
				})
			}
			continue
		}
		if i+1 >= len(records) {
			break
		}
		p := records[i+1]
		i++
		if p != "" {
			out = append(out, unifiedNameStatusEntry{
				status: code[:1],
				path:   p,
			})
		}
	}
	return out
}

func normalizeUnifiedDiffStatus(code string, wasUntracked bool) string {
	switch code {
	case "A":
		if wasUntracked {
			return "??"
		}
		return "A"
	case "M", "D", "R", "C", "T":
		return code
	default:
		return "M"
	}
}

// buildVirtualRenamePatch 在临时隔离索引中生成未暂存重命名文件（HEAD:oldTopRel ↔ Worktree:newTopRel）
// 的标准 Unified Diff 补丁（包含 `rename from` / `rename to` 头），绝不修改真实 `.git/index`。
func buildVirtualRenamePatch(
	ctx context.Context,
	topLevel, headCommit, oldTopRel, newTopRel string,
	contextLines uint32,
) (string, error) {
	tmpDir, err := os.MkdirTemp("", "verdor-git-rdiff-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpDir)

	tmpIdx := filepath.Join(tmpDir, "index")
	idxEnv := []string{"GIT_INDEX_FILE=" + tmpIdx}
	baseTree := headCommit
	if baseTree == "" {
		baseTree = gitEmptyTreeHash
	}
	if headCommit != "" {
		if _, stderr, err := runGitWithExtraEnv(ctx, topLevel, idxEnv, nil, "read-tree", headCommit); err != nil {
			return "", fmt.Errorf("virtual read-tree failed: %w (%s)", err, strings.TrimSpace(stderr))
		}
	}
	var pathspecBuf bytes.Buffer
	pathspecBuf.WriteString(oldTopRel)
	pathspecBuf.WriteByte(0)
	pathspecBuf.WriteString(newTopRel)
	pathspecBuf.WriteByte(0)
	if _, stderr, err := runGitWithExtraEnv(
		ctx,
		topLevel,
		idxEnv,
		pathspecBuf.Bytes(),
		"--literal-pathspecs",
		"add",
		"-A",
		"-f",
		"--pathspec-from-file=-",
		"--pathspec-file-nul",
	); err != nil {
		return "", fmt.Errorf("virtual add failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	patch, stderr, err := runGitWithExtraEnv(
		ctx,
		topLevel,
		idxEnv,
		nil,
		"--literal-pathspecs",
		"diff",
		"--cached",
		"--no-ext-diff",
		"--no-textconv",
		"--no-color",
		"-M",
		"-U"+strconv.FormatUint(uint64(contextLines), 10),
		baseTree,
		"--",
		oldTopRel,
		newTopRel,
	)
	if err != nil {
		return "", fmt.Errorf("virtual rename diff failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return patch, nil
}

// filterPathsPresentInHead 批量筛选哪些仓库顶层路径确实存在于 headCommit 树中。
func filterPathsPresentInHead(ctx context.Context, topLevel, headCommit string, topPaths []string) ([]string, bool) {
	if headCommit == "" || len(topPaths) == 0 {
		return nil, true
	}
	args := make([]string, 0, len(topPaths)+6)
	args = append(args, "--literal-pathspecs", "--no-optional-locks", "ls-tree", "--name-only", "-z", headCommit, "--")
	args = append(args, topPaths...)
	stdout, _, err := runGit(ctx, topLevel, args...)
	if err != nil {
		return nil, false
	}
	out := make([]string, 0, len(topPaths))
	for _, rec := range strings.Split(stdout, "\x00") {
		if rec != "" {
			out = append(out, rec)
		}
	}
	return out, true
}

// isPathPresentInHead 判断指定仓库顶层路径是否存在于当前 HEAD 树中（unborn HEAD 返回 false）。
func isPathPresentInHead(ctx context.Context, topLevel, headCommit, topRel string) bool {
	if headCommit == "" || topRel == "" {
		return false
	}
	stdout, _, err := runGit(ctx, topLevel, "--literal-pathspecs", "--no-optional-locks", "ls-tree", "--name-only", "-z", headCommit, "--", path.Clean(topRel))
	return err == nil && strings.Trim(stdout, "\x00\r\n") != ""
}

// runGitUnstagePathsIfTracked 从真实索引中移除指定新建路径（忽略本来就不在索引中的路径）。
func runGitUnstagePathsIfTracked(ctx context.Context, root string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	args := append([]string{"--literal-pathspecs", "rm", "--cached", "--force", "--ignore-unmatch", "--"}, paths...)
	_, stderr, err := runGit(ctx, root, args...)
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && ctx.Err() == nil {
			return classifyGitWriteError("rm", stderr, err)
		}
		return err
	}
	return nil
}
