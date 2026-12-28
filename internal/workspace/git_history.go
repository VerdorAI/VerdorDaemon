package workspace

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

const (
	// gitHistoryCmdTimeout 限制单次 Git 历史只读子命令的最长执行时间。
	gitHistoryCmdTimeout = 10 * time.Second
	// gitHistoryDefaultPageSize 与 gitHistoryMaxPageSize 控制提交列表分页大小默认与上限。
	gitHistoryDefaultPageSize = 80
	gitHistoryMaxPageSize     = 200
	// gitHistoryMaxSkip 限制提交历史跳页偏移上限，避免无界扫描。
	gitHistoryMaxSkip = 100_000
	// gitHistoryMaxSearchRunes 限制搜索词去空白后的最大字符数。
	gitHistoryMaxSearchRunes = 128
	// gitHistoryMaxSearchScan 限制单次流式搜索最多扫描的提交条数。
	gitHistoryMaxSearchScan = 50_000
	// gitHistoryMaxDetailFiles 限制单次提交详情返回的变更文件条数上限。
	gitHistoryMaxDetailFiles = 500
	// gitHistoryDefaultContextLines 与 gitHistoryMaxContextLines 控制历史文件 Diff 上下文行数。
	gitHistoryDefaultContextLines = 3
	gitHistoryMaxContextLines     = 100
	// gitHistoryMaxStderrBytes 限制流式子命令 stderr 错误摘录缓冲字节上限。
	gitHistoryMaxStderrBytes = 8 * 1024

	// gitLogRecordFormat 与 gitCommitDetailFormat 使用不可打印 ASCII 控制符避免提交正文碰撞。
	// git for-each-ref 不解释 %x1f 转义，因此使用字面量 0x1f 字节作为字段分隔符。
	gitLogRecordFormat    = "%x1e%H%x1f%h%x1f%P%x1f%D%x1f%an%x1f%ae%x1f%at%x1f%s"
	gitCommitDetailFormat = "%H%x1f%h%x1f%P%x1f%D%x1f%an%x1f%ae%x1f%at%x1f%cn%x1f%ce%x1f%ct%x1f%s%x1f%b"
	gitForEachRefFormat   = "%(refname)\x1f%(refname:short)\x1f%(HEAD)\x1f%(symref)"

	gitHiddenRefPrefix  = "refs/verdor/"
	gitHiddenRefExclude = "refs/verdor/*"
)

var (
	gitCommitHashPattern       = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)
	gitSearchHashPrefixPattern = regexp.MustCompile(`^[0-9a-fA-F]{4,64}$`)
)

// ==============================
// 导出 Git 提交历史与详情方法
// ==============================

// ListGitCommits 分页列出指定工作区所属 Git 仓库的提交历史、拓扑父关系、引用装饰及可选分支引用清单。
//
// 所有 Git 子命令均在仓库顶层目录（-C topLevel）下以顶层全局 --no-optional-locks 只读运行。
// 当工作区为合法目录但非 Git 仓库时，该方法不报错并返回 IsGitRepo=false。
// 无筛选 skip=0 首页会走短 TTL 缓存与 singleflight；提交或工作区状态失效时同步清空。
func (m *Manager) ListGitCommits(ctx context.Context, req *corev1.ListGitCommitsRequest) (*corev1.ListGitCommitsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, fmt.Errorf("%w: workspace_root is required", contracts.ErrInvalidArgument)
	}
	pageSize := normalizeCommitPageSize(req.GetPageSize())
	skip := req.GetSkip()
	if skip > gitHistoryMaxSkip {
		return nil, fmt.Errorf("%w: skip %d exceeds maximum %d", contracts.ErrInvalidArgument, skip, gitHistoryMaxSkip)
	}
	sortFlag, sortOrder, err := normalizeCommitSortOrder(req.GetSortOrder())
	if err != nil {
		return nil, err
	}
	refFilter, err := validateRefFilterInput(req.GetRefFilter())
	if err != nil {
		return nil, err
	}
	searchQuery, err := validateSearchQueryInput(req.GetSearchQuery())
	if err != nil {
		return nil, err
	}

	root, err := m.ValidateRoot(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, err
	}
	ok, topLevel := m.isGitRepoCached(ctx, root)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ok {
		return &corev1.ListGitCommitsResponse{IsGitRepo: false}, nil
	}
	if topLevel == "" {
		topLevel = root
	}

	if refFilter == "" && searchQuery == "" && skip == 0 {
		key := gitCommitHomeKey{
			topLevel:  topLevel,
			pageSize:  pageSize,
			sortOrder: sortOrder,
		}
		return m.gitCache.getCommitHome(ctx, key, func(callCtx context.Context) (*corev1.ListGitCommitsResponse, error) {
			return m.computeListGitCommits(callCtx, topLevel, "", "", pageSize, 0, sortFlag)
		})
	}
	return m.computeListGitCommits(ctx, topLevel, refFilter, searchQuery, pageSize, skip, sortFlag)
}

// GetGitCommitDetail 返回指定提交的完整元数据、提交说明正文与相对指定父提交的变更文件列表。
//
// 当工作区非 Git 仓库或父提交对象缺失（如未完整拉取的浅克隆）时返回 [contracts.ErrPreconditionFailed]；
// 当 commit_hash 格式非法、根提交指定非零 parent_index 或 parent_index 越界时返回 [contracts.ErrInvalidArgument]；
// 当提交不存在或哈希指向非提交对象时返回 [contracts.ErrNotFound]。
// 结果按 (topLevel, commitHash, parentIndex) 写入固定容量 64 条的不可变 LRU 缓存。
func (m *Manager) GetGitCommitDetail(ctx context.Context, req *corev1.GetGitCommitDetailRequest) (*corev1.GetGitCommitDetailResponse, error) {
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, fmt.Errorf("%w: workspace_root is required", contracts.ErrInvalidArgument)
	}
	commitHash, err := validateCommitHash(req.GetCommitHash())
	if err != nil {
		return nil, err
	}
	parentIndex := req.GetParentIndex()

	root, err := m.ValidateRoot(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, err
	}
	ok, topLevel := m.isGitRepoCached(ctx, root)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ok {
		return nil, newNotGitRepoError(root)
	}
	if topLevel == "" {
		topLevel = root
	}

	cacheKey := gitCommitDetailKey{
		topLevel:    topLevel,
		commitHash:  strings.ToLower(commitHash),
		parentIndex: parentIndex,
	}
	if cached, hit := m.gitCache.lookupCommitDetail(cacheKey); hit {
		return cached, nil
	}

	resp, err := m.computeGitCommitDetail(ctx, topLevel, commitHash, parentIndex)
	if err != nil {
		return nil, err
	}
	m.gitCache.storeCommitDetail(cacheKey, resp)
	return resp, nil
}

// GetGitCommitFileDiff 返回指定提交下单个文件相对指定父提交的统一补丁、行数统计与截断标记。
//
// 路径参数仅执行纯词法校验（拒绝绝对路径、.. 段、NUL 与反斜杠），不调用 os.Root.Lstat，
// 以支持查看已删除或历史重命名文件；所有 git 补丁命令均开启 --literal-pathspecs、
// --no-ext-diff、--no-textconv 与 --no-color，并在 64 条不可变 LRU 中按参数键缓存。
func (m *Manager) GetGitCommitFileDiff(ctx context.Context, req *corev1.GetGitCommitFileDiffRequest) (*corev1.GetFileDiffResponse, error) {
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, fmt.Errorf("%w: workspace_root is required", contracts.ErrInvalidArgument)
	}
	commitHash, err := validateCommitHash(req.GetCommitHash())
	if err != nil {
		return nil, err
	}
	relPath, err := validateCommitDiffPath(req.GetRelativePath())
	if err != nil {
		return nil, err
	}
	var oldRelPath string
	if req.GetOldRelativePath() != "" {
		oldRelPath, err = validateCommitDiffPath(req.GetOldRelativePath())
		if err != nil {
			return nil, err
		}
	}
	parentIndex := req.GetParentIndex()
	contextLines := normalizeCommitContextLines(req.GetContextLines())
	maxBytesLimit := byteLimit(req.GetMaxBytes(), maxDiffBytes)

	root, err := m.ValidateRoot(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, err
	}
	ok, topLevel := m.isGitRepoCached(ctx, root)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ok {
		return nil, newNotGitRepoError(root)
	}
	if topLevel == "" {
		topLevel = root
	}

	cacheKey := gitCommitFileDiffKey{
		topLevel:        topLevel,
		commitHash:      strings.ToLower(commitHash),
		parentIndex:     parentIndex,
		relativePath:    relPath,
		oldRelativePath: oldRelPath,
		contextLines:    contextLines,
		maxBytesLimit:   maxBytesLimit,
	}
	if cached, hit := m.gitCache.lookupCommitFileDiff(cacheKey); hit {
		return cached, nil
	}

	resp, err := m.computeGitCommitFileDiff(ctx, topLevel, commitHash, parentIndex, relPath, oldRelPath, contextLines, req.GetMaxBytes())
	if err != nil {
		return nil, err
	}
	m.gitCache.storeCommitFileDiff(cacheKey, resp)
	return resp, nil
}

// ==============================
// 私有提交历史查询与子进程管理
// ==============================

func (m *Manager) computeListGitCommits(
	ctx context.Context,
	topLevel, refFilter, searchQuery string,
	pageSize, skip uint32,
	sortFlag string,
) (*corev1.ListGitCommitsResponse, error) {
	headCommit, err := readHeadCommit(ctx, topLevel)
	if err != nil {
		return nil, err
	}
	currentBranch, err := readCurrentBranch(ctx, topLevel)
	if err != nil {
		return nil, err
	}
	isShallow, err := readIsShallowRepo(ctx, topLevel)
	if err != nil {
		return nil, err
	}

	var availableRefs []*corev1.GitRefDecoration
	if skip == 0 {
		availableRefs, err = readAvailableRefs(ctx, topLevel)
		if err != nil {
			return nil, err
		}
	}

	resp := &corev1.ListGitCommitsResponse{
		IsGitRepo:     true,
		HeadCommit:    headCommit,
		CurrentBranch: currentBranch,
		IsShallow:     isShallow,
		AvailableRefs: availableRefs,
	}

	if refFilter != "" {
		if headCommit == "" && refFilter == "HEAD" {
			return resp, nil
		}
		if _, stderr, refErr := runGitRead(ctx, topLevel, "check-ref-format", "--allow-onelevel", refFilter); refErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("%w: invalid ref_filter %q (%s)", contracts.ErrInvalidArgument, refFilter, strings.TrimSpace(stderr))
		}
	}

	args := []string{
		"log",
		sortFlag,
		"--decorate=full",
		"--format=" + gitLogRecordFormat,
	}
	if searchQuery == "" {
		if skip > 0 {
			args = append(args, "--skip="+strconv.FormatUint(uint64(skip), 10))
		}
		args = append(args, "-n"+strconv.FormatUint(uint64(pageSize)+1, 10))
	}
	if refFilter == "" {
		args = append(args,
			"--decorate-refs-exclude="+gitHiddenRefExclude,
			"--exclude="+gitHiddenRefExclude,
			"--branches",
			"--tags",
			"--remotes",
		)
		if headCommit != "" {
			args = append(args, "HEAD")
		}
	} else {
		args = append(args,
			"--decorate-refs-exclude="+gitHiddenRefExclude,
			refFilter,
			"--",
		)
	}

	var (
		commits []*corev1.GitCommitSummary
		hasMore bool
	)
	if searchQuery == "" {
		stdout, stderr, logErr := runGitRead(ctx, topLevel, args...)
		if logErr != nil {
			return nil, mapGitHistoryLogError(logErr, stderr, refFilter)
		}
		commits, hasMore = parseGitLogRecords(stdout, headCommit, int(pageSize))
	} else {
		commits, hasMore, err = streamSearchGitLog(ctx, topLevel, args, headCommit, refFilter, searchQuery, skip, pageSize)
		if err != nil {
			return nil, err
		}
	}

	resp.Commits = commits
	resp.HasMore = hasMore
	if hasMore {
		resp.NextSkip = skip + uint32(len(commits))
	}
	return resp, nil
}

func (m *Manager) computeGitCommitDetail(
	ctx context.Context,
	topLevel, commitHash string,
	parentIndex uint32,
) (*corev1.GetGitCommitDetailResponse, error) {
	stdout, stderr, err := runGitRead(
		ctx,
		topLevel,
		"show",
		"--no-patch",
		"--decorate=full",
		"--decorate-refs-exclude="+gitHiddenRefExclude,
		"--format="+gitCommitDetailFormat,
		commitHash,
		"--",
	)
	if err != nil {
		return nil, mapGitCommitLookupError(ctx, topLevel, err, stderr, commitHash)
	}

	detail, err := parseGitCommitDetail(stdout, commitHash)
	if err != nil {
		return nil, err
	}
	headCommit, headErr := readHeadCommit(ctx, topLevel)
	if headErr != nil {
		return nil, headErr
	}
	detail.Commit.IsHead = headCommit != "" && detail.Commit.Hash == headCommit

	parents := detail.Commit.ParentHashes
	parentHash, err := selectCommitParent(parents, parentIndex)
	if err != nil {
		return nil, err
	}

	var (
		nameStatusArgs []string
		numstatArgs    []string
	)
	if parentHash == "" {
		nameStatusArgs = []string{"diff-tree", "--root", "-r", "-M", "--no-commit-id", "--name-status", "-z", detail.Commit.Hash}
		numstatArgs = []string{"diff-tree", "--root", "-r", "-M", "--no-commit-id", "--numstat", "-z", detail.Commit.Hash}
	} else {
		if err := ensureParentCommitExists(ctx, topLevel, parentHash); err != nil {
			return nil, err
		}
		nameStatusArgs = []string{"diff-tree", "-r", "-M", "--no-commit-id", "--name-status", "-z", parentHash, detail.Commit.Hash}
		numstatArgs = []string{"diff-tree", "-r", "-M", "--no-commit-id", "--numstat", "-z", parentHash, detail.Commit.Hash}
	}

	nameStatusOut, nsStderr, err := runGitRead(ctx, topLevel, nameStatusArgs...)
	if err != nil {
		return nil, fmt.Errorf("git diff-tree name-status failed: %w (%s)", err, strings.TrimSpace(nsStderr))
	}
	files, truncated := parseGitCommitNameStatusZ(nameStatusOut, gitHistoryMaxDetailFiles)

	if len(files) > 0 {
		numstatOut, numStderr, numErr := runGitRead(ctx, topLevel, numstatArgs...)
		if numErr != nil {
			return nil, fmt.Errorf("git diff-tree numstat failed: %w (%s)", numErr, strings.TrimSpace(numStderr))
		}
		stats := parseGitNumstatZ(numstatOut, "")
		for _, ch := range files {
			if st, ok := stats[ch.Path]; ok {
				ch.Additions = st.additions
				ch.Deletions = st.deletions
				ch.IsBinary = st.isBinary
				ch.HasStats = true
			}
		}
	}

	detail.Files = files
	detail.FilesTruncated = truncated
	return detail, nil
}

func (m *Manager) computeGitCommitFileDiff(
	ctx context.Context,
	topLevel, commitHash string,
	parentIndex uint32,
	relPath, oldRelPath string,
	contextLines, maxBytes uint32,
) (*corev1.GetFileDiffResponse, error) {
	fullHash, parents, err := readCommitFullHashAndParents(ctx, topLevel, commitHash)
	if err != nil {
		return nil, err
	}
	parentHash, err := selectCommitParent(parents, parentIndex)
	if err != nil {
		return nil, err
	}

	args := []string{"--literal-pathspecs"}
	if parentHash == "" {
		args = append(args,
			"diff-tree",
			"--root",
			"-p",
			"--no-commit-id",
			"--no-ext-diff",
			"--no-textconv",
			"--no-color",
			"-U"+strconv.FormatUint(uint64(contextLines), 10),
		)
		if oldRelPath != "" {
			args = append(args, "-M")
		}
		args = append(args, fullHash, "--")
	} else {
		if err := ensureParentCommitExists(ctx, topLevel, parentHash); err != nil {
			return nil, err
		}
		args = append(args,
			"diff",
			"--no-ext-diff",
			"--no-textconv",
			"--no-color",
			"-U"+strconv.FormatUint(uint64(contextLines), 10),
		)
		if oldRelPath != "" {
			args = append(args, "-M")
		}
		args = append(args, parentHash, fullHash, "--")
	}

	if oldRelPath != "" {
		args = append(args, oldRelPath, relPath)
	} else {
		args = append(args, relPath)
	}

	patch, stderr, err := runGitRead(ctx, topLevel, args...)
	if err != nil {
		return nil, fmt.Errorf("git commit file diff failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return parsedFileDiff(patch, maxBytes)
}

func runGitRead(ctx context.Context, topLevel string, args ...string) (string, string, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, gitHistoryCmdTimeout)
	defer cancel()

	// --no-optional-locks 必须位于顶层子命令之前，避免只读查询写入索引锁。
	cmdArgs := make([]string, 0, len(args)+3)
	cmdArgs = append(cmdArgs, "--no-optional-locks", "-C", topLevel)
	cmdArgs = append(cmdArgs, args...)

	cmd := utility.NewHiddenCommandContext(cmdCtx, "git", cmdArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		return stdout.String(), stderr.String(), ctx.Err()
	}
	if cmdCtx.Err() != nil {
		return stdout.String(), stderr.String(), cmdCtx.Err()
	}
	return stdout.String(), stderr.String(), err
}

func streamSearchGitLog(
	ctx context.Context,
	topLevel string,
	logArgs []string,
	headCommit, refFilter, searchQuery string,
	skip, pageSize uint32,
) ([]*corev1.GitCommitSummary, bool, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, gitHistoryCmdTimeout)
	defer cancel()

	cmdArgs := make([]string, 0, len(logArgs)+3)
	cmdArgs = append(cmdArgs, "--no-optional-locks", "-C", topLevel)
	cmdArgs = append(cmdArgs, logArgs...)

	cmd := utility.NewHiddenCommandContext(cmdCtx, "git", cmdArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	stderr := &limitedBuffer{max: gitHistoryMaxStderrBytes}
	cmd.Stderr = stderr

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, false, fmt.Errorf("git log stdout pipe failed: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, false, fmt.Errorf("git log start failed: %w", err)
	}

	lowerQuery := strings.ToLower(searchQuery)
	isHexPrefix := gitSearchHashPrefixPattern.MatchString(searchQuery)
	target := int(skip) + int(pageSize) + 1
	matched := 0
	scanned := 0
	stoppedEarly := false
	commits := make([]*corev1.GitCommitSummary, 0, min(int(pageSize), 64))

	reader := bufio.NewReaderSize(stdout, 64*1024)
	for {
		rec, readErr := reader.ReadString('\x1e')
		if len(rec) > 0 {
			rec = strings.TrimSuffix(rec, "\x1e")
			rec = strings.TrimRight(rec, "\r\n")
			if rec != "" {
				scanned++
				if summary, ok := parseGitCommitSummaryRecord(rec, headCommit); ok {
					if matchesCommitSearch(summary, lowerQuery, isHexPrefix) {
						matched++
						if matched > int(skip) && len(commits) < int(pageSize) {
							commits = append(commits, summary)
						}
					}
				}
				if matched >= target || scanned >= gitHistoryMaxSearchScan {
					stoppedEarly = true
					break
				}
			}
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) && cmdCtx.Err() == nil {
				cancel()
				_ = stdout.Close()
				_ = cmd.Wait()
				return nil, false, fmt.Errorf("read git log stream failed: %w", readErr)
			}
			break
		}
	}

	if stoppedEarly {
		// 达到分页探测目标或扫描上限时立即终止子进程并回收句柄，杜绝僵尸进程。
		cancel()
		_ = stdout.Close()
		_ = cmd.Wait()
		return commits, matched >= target, nil
	}

	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if cmdCtx.Err() != nil {
		return nil, false, cmdCtx.Err()
	}
	if waitErr != nil {
		return nil, false, mapGitHistoryLogError(waitErr, stderr.String(), refFilter)
	}
	return commits, matched >= target, nil
}

func readHeadCommit(ctx context.Context, topLevel string) (string, error) {
	stdout, stderr, err := runGitRead(ctx, topLevel, "rev-parse", "--verify", "--quiet", "HEAD")
	if err == nil {
		return strings.TrimSpace(stdout), nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		// unborn HEAD / 空仓库返回退出码 1，视为无 HEAD 提交而非错误。
		return "", nil
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return "", fmt.Errorf("git rev-parse HEAD failed: %w (%s)", err, strings.TrimSpace(stderr))
}

func readCurrentBranch(ctx context.Context, topLevel string) (string, error) {
	stdout, stderr, err := runGitRead(ctx, topLevel, "symbolic-ref", "--short", "-q", "HEAD")
	if err == nil {
		return strings.TrimSpace(stdout), nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		// detached HEAD 时 symbolic-ref -q 退出码为 1。
		return "", nil
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return "", fmt.Errorf("git symbolic-ref HEAD failed: %w (%s)", err, strings.TrimSpace(stderr))
}

func readIsShallowRepo(ctx context.Context, topLevel string) (bool, error) {
	stdout, stderr, err := runGitRead(ctx, topLevel, "rev-parse", "--is-shallow-repository")
	if err != nil {
		return false, fmt.Errorf("git rev-parse --is-shallow-repository failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout) == "true", nil
}

func readAvailableRefs(ctx context.Context, topLevel string) ([]*corev1.GitRefDecoration, error) {
	stdout, stderr, err := runGitRead(
		ctx,
		topLevel,
		"for-each-ref",
		"--format="+gitForEachRefFormat,
		"refs/heads",
		"refs/remotes",
		"refs/tags",
	)
	if err != nil {
		return nil, fmt.Errorf("git for-each-ref failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return parseAvailableRefs(stdout), nil
}

func readCommitFullHashAndParents(ctx context.Context, topLevel, commitHash string) (string, []string, error) {
	stdout, stderr, err := runGitRead(ctx, topLevel, "show", "--no-patch", "--format=%H%x1f%P", commitHash, "--")
	if err != nil {
		return "", nil, mapGitCommitLookupError(ctx, topLevel, err, stderr, commitHash)
	}
	line := strings.TrimRight(stdout, "\r\n")
	parts := strings.SplitN(line, "\x1f", 2)
	if len(parts) != 2 || !gitCommitHashPattern.MatchString(parts[0]) {
		return "", nil, fmt.Errorf("%w: object %q is not a commit", contracts.ErrNotFound, commitHash)
	}
	return parts[0], strings.Fields(parts[1]), nil
}

func ensureParentCommitExists(ctx context.Context, topLevel, parentHash string) error {
	_, stderr, err := runGitRead(ctx, topLevel, "cat-file", "-e", parentHash+"^{commit}")
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%w: parent commit %s is unavailable (%s)", contracts.ErrPreconditionFailed, parentHash, strings.TrimSpace(stderr))
}

// ==============================
// 私有参数校验与输出解析辅助
// ==============================

func normalizeCommitPageSize(raw uint32) uint32 {
	if raw == 0 {
		return gitHistoryDefaultPageSize
	}
	if raw > gitHistoryMaxPageSize {
		return gitHistoryMaxPageSize
	}
	return raw
}

func normalizeCommitContextLines(raw uint32) uint32 {
	if raw == 0 {
		return gitHistoryDefaultContextLines
	}
	if raw > gitHistoryMaxContextLines {
		return gitHistoryMaxContextLines
	}
	return raw
}

func normalizeCommitSortOrder(order corev1.GitCommitSortOrder) (string, corev1.GitCommitSortOrder, error) {
	switch order {
	case corev1.GitCommitSortOrder_GIT_COMMIT_SORT_ORDER_UNSPECIFIED,
		corev1.GitCommitSortOrder_GIT_COMMIT_SORT_ORDER_TOPO:
		return "--topo-order", corev1.GitCommitSortOrder_GIT_COMMIT_SORT_ORDER_TOPO, nil
	case corev1.GitCommitSortOrder_GIT_COMMIT_SORT_ORDER_DATE:
		return "--date-order", corev1.GitCommitSortOrder_GIT_COMMIT_SORT_ORDER_DATE, nil
	default:
		return "", order, fmt.Errorf("%w: unsupported sort_order %v", contracts.ErrInvalidArgument, order)
	}
}

func validateRefFilterInput(raw string) (string, error) {
	ref := strings.TrimSpace(raw)
	if ref == "" {
		return "", nil
	}
	if strings.HasPrefix(ref, "-") || strings.Contains(ref, "..") {
		return "", fmt.Errorf("%w: invalid ref_filter %q", contracts.ErrInvalidArgument, ref)
	}
	for _, r := range ref {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: invalid control character in ref_filter", contracts.ErrInvalidArgument)
		}
	}
	if ref == "refs/verdor" || strings.HasPrefix(ref, gitHiddenRefPrefix) || strings.HasPrefix(ref, "verdor/") {
		return "", fmt.Errorf("%w: ref_filter %q targets reserved internal namespace", contracts.ErrInvalidArgument, ref)
	}
	return ref, nil
}

func validateSearchQueryInput(raw string) (string, error) {
	query := strings.TrimSpace(raw)
	if query == "" {
		return "", nil
	}
	if strings.ContainsRune(query, 0) {
		return "", fmt.Errorf("%w: invalid NUL byte in search_query", contracts.ErrInvalidArgument)
	}
	if utf8.RuneCountInString(query) > gitHistoryMaxSearchRunes {
		return "", fmt.Errorf("%w: search_query exceeds maximum length of %d characters", contracts.ErrInvalidArgument, gitHistoryMaxSearchRunes)
	}
	return query, nil
}

func validateCommitHash(raw string) (string, error) {
	hash := strings.TrimSpace(raw)
	if !gitCommitHashPattern.MatchString(hash) {
		return "", fmt.Errorf("%w: invalid commit_hash %q", contracts.ErrInvalidArgument, raw)
	}
	return hash, nil
}

func validateCommitDiffPath(raw string) (string, error) {
	if raw == "" || strings.ContainsAny(raw, "\\\x00") || strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: invalid commit diff path %q", contracts.ErrInvalidArgument, raw)
	}
	for _, seg := range strings.Split(raw, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: invalid commit diff path %q", contracts.ErrInvalidArgument, raw)
		}
	}
	return workspacePath(raw, false)
}

func selectCommitParent(parents []string, parentIndex uint32) (string, error) {
	if len(parents) == 0 {
		if parentIndex != 0 {
			return "", fmt.Errorf("%w: root commit has no parent at index %d", contracts.ErrInvalidArgument, parentIndex)
		}
		return "", nil
	}
	if int(parentIndex) >= len(parents) {
		return "", fmt.Errorf("%w: parent_index %d out of range (commit has %d parents)", contracts.ErrInvalidArgument, parentIndex, len(parents))
	}
	return parents[parentIndex], nil
}

func parseGitLogRecords(output, headCommit string, pageSize int) ([]*corev1.GitCommitSummary, bool) {
	rawRecords := strings.Split(output, "\x1e")
	commits := make([]*corev1.GitCommitSummary, 0, min(len(rawRecords), pageSize))
	hasMore := false
	for _, rec := range rawRecords {
		rec = strings.TrimRight(rec, "\r\n")
		if rec == "" {
			continue
		}
		summary, ok := parseGitCommitSummaryRecord(rec, headCommit)
		if !ok {
			continue
		}
		if len(commits) >= pageSize {
			hasMore = true
			break
		}
		commits = append(commits, summary)
	}
	return commits, hasMore
}

func parseGitCommitSummaryRecord(rec, headCommit string) (*corev1.GitCommitSummary, bool) {
	parts := strings.SplitN(rec, "\x1f", 8)
	if len(parts) < 8 {
		return nil, false
	}
	hash := parts[0]
	if !gitCommitHashPattern.MatchString(hash) {
		return nil, false
	}
	authorTime, _ := strconv.ParseInt(parts[6], 10, 64)
	return &corev1.GitCommitSummary{
		Hash:           hash,
		ShortHash:      parts[1],
		ParentHashes:   strings.Fields(parts[2]),
		Refs:           parseGitDecorations(parts[3]),
		AuthorName:     parts[4],
		AuthorEmail:    parts[5],
		AuthorTimeUnix: authorTime,
		Subject:        parts[7],
		IsHead:         headCommit != "" && hash == headCommit,
	}, true
}

func parseGitCommitDetail(output, requestedHash string) (*corev1.GetGitCommitDetailResponse, error) {
	raw := strings.TrimRight(output, "\r\n")
	parts := strings.SplitN(raw, "\x1f", 12)
	if len(parts) != 12 || !gitCommitHashPattern.MatchString(parts[0]) {
		return nil, fmt.Errorf("%w: object %q is not a commit", contracts.ErrNotFound, requestedHash)
	}
	authorTime, _ := strconv.ParseInt(parts[6], 10, 64)
	committerTime, _ := strconv.ParseInt(parts[9], 10, 64)
	return &corev1.GetGitCommitDetailResponse{
		Commit: &corev1.GitCommitSummary{
			Hash:           parts[0],
			ShortHash:      parts[1],
			ParentHashes:   strings.Fields(parts[2]),
			Refs:           parseGitDecorations(parts[3]),
			AuthorName:     parts[4],
			AuthorEmail:    parts[5],
			AuthorTimeUnix: authorTime,
			Subject:        parts[10],
		},
		Body:              parts[11],
		CommitterName:     parts[7],
		CommitterEmail:    parts[8],
		CommitterTimeUnix: committerTime,
	}, nil
}

func parseGitDecorations(raw string) []*corev1.GitRefDecoration {
	tokens := splitGitDecorations(raw)
	if len(tokens) == 0 {
		return nil
	}
	out := make([]*corev1.GitRefDecoration, 0, len(tokens))
	for _, tok := range tokens {
		if tok == "" || strings.Contains(tok, gitHiddenRefPrefix) {
			continue
		}
		if dec := parseSingleGitDecoration(tok); dec != nil {
			out = append(out, dec)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// splitGitDecorations 仅在 ", " 后紧跟 "HEAD"、"tag: refs/" 或 "refs/" 时切分条目，
// 防止包含逗号的标签名被误拆。
func splitGitDecorations(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var parts []string
	start := 0
	for i := 0; i < len(raw)-1; i++ {
		if raw[i] == ',' && raw[i+1] == ' ' && isGitDecorationBoundary(raw[i+2:]) {
			parts = append(parts, strings.TrimSpace(raw[start:i]))
			start = i + 2
			i++
		}
	}
	parts = append(parts, strings.TrimSpace(raw[start:]))
	return parts
}

func isGitDecorationBoundary(rest string) bool {
	return rest == "HEAD" ||
		strings.HasPrefix(rest, "HEAD -> ") ||
		strings.HasPrefix(rest, "HEAD, ") ||
		strings.HasPrefix(rest, "tag: refs/") ||
		strings.HasPrefix(rest, "refs/")
}

func parseSingleGitDecoration(tok string) *corev1.GitRefDecoration {
	switch {
	case tok == "HEAD":
		return &corev1.GitRefDecoration{
			Name:      "HEAD",
			FullRef:   "HEAD",
			Kind:      "head",
			IsCurrent: true,
		}
	case strings.HasPrefix(tok, "HEAD -> "):
		target := strings.TrimSpace(strings.TrimPrefix(tok, "HEAD -> "))
		if target == "" || strings.Contains(target, gitHiddenRefPrefix) {
			return nil
		}
		if strings.HasPrefix(target, "refs/heads/") {
			return &corev1.GitRefDecoration{
				Name:      strings.TrimPrefix(target, "refs/heads/"),
				FullRef:   target,
				Kind:      "branch",
				IsCurrent: true,
			}
		}
		return &corev1.GitRefDecoration{
			Name:      target,
			FullRef:   target,
			Kind:      "head",
			IsCurrent: true,
		}
	case strings.HasPrefix(tok, "tag: "):
		fullRef := strings.TrimSpace(strings.TrimPrefix(tok, "tag: "))
		if fullRef == "" || strings.Contains(fullRef, gitHiddenRefPrefix) {
			return nil
		}
		return &corev1.GitRefDecoration{
			Name:    strings.TrimPrefix(fullRef, "refs/tags/"),
			FullRef: fullRef,
			Kind:    "tag",
		}
	case strings.HasPrefix(tok, "refs/heads/"):
		return &corev1.GitRefDecoration{
			Name:    strings.TrimPrefix(tok, "refs/heads/"),
			FullRef: tok,
			Kind:    "branch",
		}
	case strings.HasPrefix(tok, "refs/remotes/"):
		return &corev1.GitRefDecoration{
			Name:    strings.TrimPrefix(tok, "refs/remotes/"),
			FullRef: tok,
			Kind:    "remote",
		}
	default:
		// 二次兜底丢弃 refs/stash、refs/notes/*、refs/bisect/* 等非分支/标签引用装饰。
		return nil
	}
}

func parseAvailableRefs(output string) []*corev1.GitRefDecoration {
	if strings.TrimSpace(output) == "" {
		return nil
	}
	lines := strings.Split(output, "\n")
	out := make([]*corev1.GitRefDecoration, 0, len(lines))
	for _, rawLine := range lines {
		line := strings.TrimRight(rawLine, "\r")
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "\x1f", 4)
		if len(parts) < 4 {
			continue
		}
		fullRef := parts[0]
		if fullRef == "" || strings.Contains(fullRef, gitHiddenRefPrefix) {
			continue
		}
		// 跳过符号引用（如 refs/remotes/origin/HEAD）。
		if strings.TrimSpace(parts[3]) != "" {
			continue
		}
		var (
			kind string
			name string
		)
		switch {
		case strings.HasPrefix(fullRef, "refs/heads/"):
			kind = "branch"
			name = strings.TrimPrefix(fullRef, "refs/heads/")
		case strings.HasPrefix(fullRef, "refs/remotes/"):
			kind = "remote"
			name = strings.TrimPrefix(fullRef, "refs/remotes/")
		case strings.HasPrefix(fullRef, "refs/tags/"):
			kind = "tag"
			name = strings.TrimPrefix(fullRef, "refs/tags/")
		default:
			continue
		}
		out = append(out, &corev1.GitRefDecoration{
			Name:      name,
			FullRef:   fullRef,
			Kind:      kind,
			IsCurrent: strings.TrimSpace(parts[2]) == "*",
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func parseGitCommitNameStatusZ(output string, maxFiles int) ([]*corev1.GitCommitFileChange, bool) {
	if output == "" {
		return nil, false
	}
	records := strings.Split(output, "\x00")
	files := make([]*corev1.GitCommitFileChange, 0, min(len(records)/2, maxFiles))
	truncated := false
	for i := 0; i < len(records); i++ {
		statusTok := records[i]
		if statusTok == "" {
			continue
		}
		code := statusTok[:1]
		var fileChange *corev1.GitCommitFileChange
		if code == "R" || code == "C" {
			if i+2 >= len(records) {
				break
			}
			fileChange = &corev1.GitCommitFileChange{
				OldPath: records[i+1],
				Path:    records[i+2],
				Status:  code,
			}
			i += 2
		} else {
			if i+1 >= len(records) {
				break
			}
			fileChange = &corev1.GitCommitFileChange{
				Path:   records[i+1],
				Status: code,
			}
			i++
		}
		if len(files) >= maxFiles {
			truncated = true
			break
		}
		files = append(files, fileChange)
	}
	return files, truncated
}

func matchesCommitSearch(c *corev1.GitCommitSummary, lowerQuery string, isHexPrefix bool) bool {
	if strings.Contains(strings.ToLower(c.Subject), lowerQuery) ||
		strings.Contains(strings.ToLower(c.AuthorName), lowerQuery) ||
		strings.Contains(strings.ToLower(c.AuthorEmail), lowerQuery) {
		return true
	}
	if isHexPrefix && strings.HasPrefix(strings.ToLower(c.Hash), lowerQuery) {
		return true
	}
	return false
}

func mapGitHistoryLogError(err error, stderr, refFilter string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	msg := strings.TrimSpace(stderr)
	lower := strings.ToLower(msg)
	if refFilter != "" && (strings.Contains(lower, "unknown revision") || strings.Contains(lower, "ambiguous argument") || strings.Contains(lower, "bad revision")) {
		return contracts.WrapCodedError(
			contracts.ErrNotFound,
			contracts.ReasonGitBranchNotFound,
			err,
			fmt.Sprintf("ref %q not found (%s)", refFilter, msg),
			map[string]string{"branch": refFilter},
		)
	}
	return fmt.Errorf("git log failed: %w (%s)", err, msg)
}

func mapGitCommitLookupError(ctx context.Context, topLevel string, err error, stderr, commitHash string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	msg := strings.TrimSpace(stderr)
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "bad object") || strings.Contains(lower, "unknown revision") || strings.Contains(lower, "ambiguous argument") || strings.Contains(lower, "not a valid object") {
		return fmt.Errorf("%w: commit %q not found (%s)", contracts.ErrNotFound, commitHash, msg)
	}
	if strings.Contains(lower, "could not read") || strings.Contains(lower, "unable to parse commit") {
		// git show --no-patch 在浅克隆缺父或损坏父对象时也会失败；若目标提交自身存在，映射为前置条件失败。
		if _, _, catErr := runGitRead(ctx, topLevel, "cat-file", "-e", commitHash+"^{commit}"); catErr == nil {
			return fmt.Errorf("%w: commit %q has unavailable parent object (%s)", contracts.ErrPreconditionFailed, commitHash, msg)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return fmt.Errorf("git show commit failed: %w (%s)", err, msg)
}

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

// Write 实现 [io.Writer]，在最大字节上限内缓冲输出，超限部分静默丢弃防阻塞。
func (b *limitedBuffer) Write(p []byte) (int, error) {
	rem := b.max - b.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			_, _ = b.buf.Write(p[:rem])
		} else {
			_, _ = b.buf.Write(p)
		}
	}
	return len(p), nil
}

// String 返回已缓冲的字符串内容。
func (b *limitedBuffer) String() string {
	return b.buf.String()
}
