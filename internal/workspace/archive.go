package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

const (
	archiveFileLimit              = 2 << 20
	archivePatchLimit             = 16 << 20
	archiveStderrLimit            = 4 << 10
	archiveCaptureTimeout         = 15 * time.Second
	archiveMainRepoInspectTimeout = 3 * time.Second
	archiveWorktreeInspectTimeout = 10 * time.Second

	skippedPrefixNestedRepo    = "nested-repo:"
	skippedPrefixSymlinkParent = "symlink-parent:"
	skippedPrefixNonRegular    = "non-regular:"
)

// ==============================
// 导出归档快照错误分类、结构体与捕获入口（design/0042）
// ==============================

// ArchiveErrorKind 描述归档快照失败的受控分类，供上层映射为结构化 google.rpc.ErrorInfo（design/0042 · design/0079）。
type ArchiveErrorKind string

// 归档快照受控错误分类枚举常量。
const (
	ArchiveErrNestedRepo      ArchiveErrorKind = "nested_repo"      // 命中未跟踪嵌套 Git 仓库
	ArchiveErrUnsupportedFile ArchiveErrorKind = "unsupported_file" // 命中非 UTF-8、越界或非法路径
	ArchiveErrPatchTooLarge   ArchiveErrorKind = "patch_too_large"  // 生成补丁或命令输出超过 16 MiB 上限
	ArchiveErrTimeout         ArchiveErrorKind = "timeout"          // 快照采集或检查超时
	ArchiveErrMissingDir      ArchiveErrorKind = "missing_dir"      // 目标工作树目录已不存在
	ArchiveErrMergeConflict   ArchiveErrorKind = "merge_conflict"   // 索引存在未解决的合并或变基冲突
	ArchiveErrUnbornHead      ArchiveErrorKind = "unborn_head"      // 仓库处于尚无首次提交的空分支态
	ArchiveErrFailed          ArchiveErrorKind = "failed"           // 其余底层 Git 执行异常
)

// ErrorReason 将受控快照错误分类映射为统一的全局结构化错误原因码（design/0079 · BUG 0185）。
func (k ArchiveErrorKind) ErrorReason() contracts.ErrorReason {
	switch k {
	case ArchiveErrNestedRepo:
		return contracts.ReasonArchiveSnapshotNestedRepo
	case ArchiveErrUnsupportedFile:
		return contracts.ReasonArchiveSnapshotUnsupportedFile
	case ArchiveErrPatchTooLarge:
		return contracts.ReasonArchiveSnapshotPatchTooLarge
	case ArchiveErrTimeout:
		return contracts.ReasonArchiveSnapshotTimeout
	case ArchiveErrMissingDir:
		return contracts.ReasonArchiveSnapshotMissingDir
	case ArchiveErrMergeConflict:
		return contracts.ReasonArchiveWorktreeConflict
	case ArchiveErrUnbornHead:
		return contracts.ReasonArchiveWorktreeUnbornHead
	default:
		return contracts.ReasonArchiveSnapshotFailed
	}
}

// ArchiveSnapshotError 携带归档快照失败分类、相对路径与经脱敏的底层工程详情，
// 避免调用方依赖英文错误文案匹配（design/0042 · design/0079）。
type ArchiveSnapshotError struct {
	Kind   ArchiveErrorKind // 受控失败分类标识
	Path   string           // 触发失败的相关工作区相对路径（可选）
	Detail string           // 经脱敏的底层工程诊断摘要（可选）
	Err    error            // 底层原始错误（供 errors.Unwrap 追踪）
}

// Error 返回携带失败分类、路径与脱敏详情的可读错误文本。
func (e *ArchiveSnapshotError) Error() string {
	if e == nil {
		return ""
	}
	var base string
	switch {
	case e.Err != nil:
		base = e.Err.Error()
	case e.Path != "":
		base = fmt.Sprintf("archive snapshot %s: %s", e.Kind, e.Path)
	default:
		base = fmt.Sprintf("archive snapshot %s", e.Kind)
	}
	if e.Detail != "" && !strings.Contains(base, e.Detail) {
		return fmt.Sprintf("%s (%s)", base, e.Detail)
	}
	return base
}

// Unwrap 返回被包装的底层原始错误。
func (e *ArchiveSnapshotError) Unwrap() error { return e.Err }

// ==============================
// 私有归档 Git 执行与有界缓冲辅助
// ==============================

func isNonDiscardableSkipDigest(digest string) bool {
	return strings.HasPrefix(digest, skippedPrefixNestedRepo) ||
		strings.HasPrefix(digest, skippedPrefixSymlinkParent) ||
		strings.HasPrefix(digest, skippedPrefixNonRegular)
}

type archiveGit struct {
	ctx           context.Context
	dir, index    string
	beforeAddHook func() // 仅单测注入，用于确定性构造 ls-files 到 git add 之间的文件消失竞态。
}

type archiveOutput struct {
	buf      bytes.Buffer
	overflow bool
}

// Write 实现 [io.Writer]，在累计输出超过 16 MiB 上限时标记溢出并返回 [ArchiveErrPatchTooLarge]。
func (b *archiveOutput) Write(p []byte) (int, error) {
	if b.buf.Len()+len(p) > archivePatchLimit {
		b.overflow = true
		return 0, &ArchiveSnapshotError{Kind: ArchiveErrPatchTooLarge, Detail: "archive git output exceeds 16 MiB", Err: errors.New("archive git output exceeds 16 MiB")}
	}
	return b.buf.Write(p)
}

// boundedBuffer 以固定字节上限捕获子进程 stderr，超出后静默丢弃后续字节以防管道阻塞。
type boundedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

// Write 实现 [io.Writer]，在上限内追加 stderr 字节，超限后静默吞掉剩余字节防管道死锁。
func (b *boundedBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	remain := b.limit - b.buf.Len()
	if remain <= 0 {
		b.truncated = true
		return len(p), nil
	}
	if len(p) > remain {
		_, _ = b.buf.Write(p[:remain])
		b.truncated = true
		return len(p), nil
	}
	_, _ = b.buf.Write(p)
	return len(p), nil
}

// String 返回按合法 UTF-8 尾部对齐并清洗后的缓冲文本。
func (b *boundedBuffer) String() string {
	raw := b.buf.Bytes()
	if len(raw) == 0 {
		return ""
	}
	if b.truncated {
		for i := 0; i < 3 && len(raw) > 0; i++ {
			r, size := utf8.DecodeLastRune(raw)
			if r == utf8.RuneError && size == 1 {
				raw = raw[:len(raw)-1]
			} else {
				break
			}
		}
	}
	return strings.ToValidUTF8(string(raw), "?")
}

func archiveGitBaseOptions() []string {
	return []string{
		"--no-optional-locks", "--no-replace-objects", "--literal-pathspecs",
		"-c", "core.hooksPath=" + os.DevNull, "-c", "core.fsmonitor=false",
		"-c", "core.untrackedCache=false", "-c", "core.splitIndex=false",
		"-c", "submodule.recurse=false", "-c", "diff.ignoreSubmodules=none",
	}
}

func (g archiveGit) buildEnv() []string {
	env := make([]string, 0, len(os.Environ())+8)
	for _, entry := range os.Environ() {
		upper := strings.ToUpper(entry)
		if strings.HasPrefix(upper, "GIT_") || strings.HasPrefix(upper, "LC_ALL=") || strings.HasPrefix(upper, "LC_MESSAGES=") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		"LC_MESSAGES=C",
		"GIT_AUTHOR_NAME=Verdor",
		"GIT_AUTHOR_EMAIL=archive@localhost",
		"GIT_COMMITTER_NAME=Verdor",
		"GIT_COMMITTER_EMAIL=archive@localhost",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_NO_LAZY_FETCH=1",
	)
	if g.index != "" {
		env = append(env, "GIT_INDEX_FILE="+g.index)
	}
	return env
}

// 不继承调用进程的仓库定位、索引、路径匹配或配置覆盖变量；
// 同时以 4 KiB 有界缓冲采集 stderr 并在失败时经 internal/redact 脱敏入错（BUG 0185 G3）。
func (g archiveGit) exec(input string, quiet bool, args ...string) (string, error) {
	cmd := utility.NewHiddenCommandContext(g.ctx, "git", append(archiveGitBaseOptions(), args...)...)
	cmd.WaitDelay = time.Second
	cmd.Dir = g.dir
	cmd.Env = g.buildEnv()
	var out archiveOutput
	stderr := boundedBuffer{limit: archiveStderrLimit}
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	cmd.Stdin = strings.NewReader(input)
	if err := cmd.Run(); err != nil {
		detail := redact.SanitizeFallbackDetail(stderr.String())
		if out.overflow {
			return "", &ArchiveSnapshotError{Kind: ArchiveErrPatchTooLarge, Detail: "archive git output exceeds 16 MiB", Err: errors.New("archive git output exceeds 16 MiB")}
		}
		if g.ctx.Err() != nil {
			if errors.Is(g.ctx.Err(), context.DeadlineExceeded) {
				return "", &ArchiveSnapshotError{Kind: ArchiveErrTimeout, Detail: detail, Err: g.ctx.Err()}
			}
			return "", g.ctx.Err()
		}
		subcmd := ""
		if len(args) > 0 {
			subcmd = args[0]
		}
		if !quiet {
			slog.Warn("archive git command failed", "subcmd", subcmd, "detail", detail, "error", err)
		}
		return "", &ArchiveSnapshotError{
			Kind:   ArchiveErrFailed,
			Detail: detail,
			Err:    fmt.Errorf("archive git %s: %w", subcmd, err),
		}
	}
	if len(args) > 0 && args[0] == "diff" {
		return out.buf.String(), nil
	}
	return strings.TrimSuffix(out.buf.String(), "\n"), nil
}

func (g archiveGit) run(input string, args ...string) (string, error) {
	return g.exec(input, false, args...)
}
func (g archiveGit) git(args ...string) (string, error) { return g.exec("", false, args...) }
func (g archiveGit) runQuiet(input string, args ...string) (string, error) {
	return g.exec(input, true, args...)
}
func (g archiveGit) gitQuiet(args ...string) (string, error) { return g.exec("", true, args...) }

func classifyArchiveContextErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return &ArchiveSnapshotError{Kind: ArchiveErrTimeout, Err: err}
	}
	return err
}

func (g archiveGit) layout() (common, gitDir string, err error) {
	if !filepath.IsAbs(g.dir) || filepath.Clean(g.dir) != g.dir {
		return "", "", errors.New("archive requires absolute repository path")
	}
	if info, e := os.Lstat(filepath.Join(g.dir, ".git")); e != nil || info.Mode()&os.ModeSymlink != 0 {
		return "", "", errors.New("unsafe repository metadata")
	}
	out, err := g.git("rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "--git-dir")
	if err != nil {
		return "", "", err
	}
	parts := strings.Split(out, "\n")
	real, err := filepath.EvalSymlinks(g.dir)
	if err != nil || len(parts) != 3 || real != parts[0] {
		return "", "", errors.New("archive target is not a repository root")
	}
	return parts[1], parts[2], nil
}

func (g archiveGit) main(preferred string) (string, string, error) {
	remote, _ := g.gitQuiet("symbolic-ref", "-q", "refs/remotes/origin/HEAD")
	configured, _ := g.gitQuiet("config", "--get", "init.defaultBranch")
	current, _ := g.gitQuiet("symbolic-ref", "-q", "HEAD")
	for _, name := range []string{preferred, strings.TrimPrefix(remote, "refs/remotes/origin/"), "main", "master", configured, strings.TrimPrefix(current, "refs/heads/")} {
		if name == "" {
			continue
		}
		ref := "refs/heads/" + name
		if _, err := g.gitQuiet("check-ref-format", ref); err != nil {
			continue
		}
		if id, err := g.gitQuiet("rev-parse", "--verify", ref+"^{commit}"); err == nil {
			return name, id, nil
		}
	}
	id, err := g.gitQuiet("rev-parse", "--verify", "HEAD^{commit}")
	return "", id, err
}

// isUnbornHead 判定仓库是否处于尚无首次提交的空分支态（Unborn HEAD），与损坏对象区分（BUG 0185 G4）。
func (g archiveGit) isUnbornHead() (bool, string) {
	inside, err := g.gitQuiet("rev-parse", "--is-inside-work-tree")
	if err != nil || strings.TrimSpace(inside) != "true" {
		return false, ""
	}
	symRef, err := g.gitQuiet("symbolic-ref", "-q", "HEAD")
	if err != nil || !strings.HasPrefix(symRef, "refs/heads/") {
		return false, ""
	}
	if _, err := g.gitQuiet("show-ref", "--verify", "--quiet", symRef); err == nil {
		// 分支引用本身已存在却无法解析为 HEAD^{commit}，属于损坏引用而非空仓。
		return false, ""
	}
	return true, strings.ToValidUTF8(strings.TrimPrefix(symRef, "refs/heads/"), "?")
}

// unmergedPaths 返回当前索引中尚未解决合并/变基冲突的文件路径（去重保序）。
func (g archiveGit) unmergedPaths() ([]string, error) {
	raw, err := g.gitQuiet("ls-files", "-u", "-z")
	if err != nil {
		return nil, err
	}
	if raw == "" {
		return nil, nil
	}
	return parseUnmergedPaths(raw), nil
}

func parseUnmergedPaths(raw string) []string {
	seen := make(map[string]struct{})
	var paths []string
	for rec := range strings.SplitSeq(raw, "\x00") {
		if rec == "" {
			continue
		}
		_, path, ok := strings.Cut(rec, "\t")
		if !ok || path == "" {
			continue
		}
		clean := strings.ToValidUTF8(path, "?")
		if _, exists := seen[clean]; exists {
			continue
		}
		seen[clean] = struct{}{}
		paths = append(paths, clean)
	}
	return paths
}

type archiveState struct {
	Head, Branch, Index, Work string
	Skipped                   []string
	SkippedDigests            []string
}

// 先冻结真实索引树，再用无 stat 缓存的临时索引读取现场。部分暂存、暂存删除后
// 同名新建、工作区撤回至 HEAD 等情况都不能仅凭 HEAD..worktree 判断。
func (g archiveGit) state(gitDir string) (archiveState, error) {
	var s archiveState
	tmp, err := os.MkdirTemp("", "verdor-archive-*")
	if err != nil {
		return s, err
	}
	defer os.RemoveAll(tmp)
	g.index = filepath.Join(tmp, "index")
	if err = copyFileIfPresent0600(filepath.Join(gitDir, "index"), g.index); err != nil {
		return s, err
	}
	// 前置检查 1：识别未合并冲突条目，避免盲跑 write-tree 崩溃（BUG 0185 G4）。
	unmerged, err := g.unmergedPaths()
	if err != nil {
		return s, err
	}
	if len(unmerged) > 0 {
		detail := fmt.Sprintf("unmerged index entries (%d): %s", len(unmerged), unmerged[0])
		return s, &ArchiveSnapshotError{
			Kind:   ArchiveErrMergeConflict,
			Path:   unmerged[0],
			Detail: redact.SanitizeFallbackDetail(detail),
			Err:    errors.New("repository has unresolved merge conflicts"),
		}
	}
	// 前置检查 2：识别尚无首次提交的空仓（Unborn HEAD），与损坏仓明确区分（BUG 0185 G4）。
	if s.Head, err = g.gitQuiet("rev-parse", "--verify", "HEAD^{commit}"); err != nil {
		if g.ctx.Err() != nil {
			return s, classifyArchiveContextErr(g.ctx.Err())
		}
		if unborn, branch := g.isUnbornHead(); unborn {
			detail := "repository has no commits yet"
			if branch != "" {
				detail = fmt.Sprintf("unborn HEAD on branch %s", branch)
			}
			return s, &ArchiveSnapshotError{
				Kind:   ArchiveErrUnbornHead,
				Detail: redact.SanitizeFallbackDetail(detail),
				Err:    errors.New("repository has no commits yet (unborn HEAD)"),
			}
		}
		// 非空仓场景记录告警并保留脱敏 stderr 详情。
		return g.stateHeadFallbackErr(err)
	}
	s.Branch, err = g.git("rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		return s, err
	}
	if s.Branch == "HEAD" {
		s.Branch = ""
	} else {
		s.Branch = strings.ToValidUTF8(s.Branch, "?")
	}
	if s.Index, err = g.git("write-tree"); err != nil {
		return s, err
	}
	g.index = filepath.Join(tmp, "work")
	if _, err = g.git("read-tree", s.Index); err != nil {
		return s, err
	}
	names, err := g.git("ls-files", "-z", "--modified", "--others", "--exclude-standard", "--deduplicate")
	if err != nil {
		return s, err
	}
	root, err := os.OpenRoot(g.dir)
	if err != nil {
		return s, err
	}
	defer root.Close()
	var candidates []string
	for _, name := range strings.Split(names, "\x00") {
		if name == "" {
			continue
		}
		if !utf8.ValidString(name) || !filepath.IsLocal(name) || hasGitMetadataSegment(name) {
			return s, &ArchiveSnapshotError{Kind: ArchiveErrUnsupportedFile, Path: strings.ToValidUTF8(name, "?"), Err: errors.New("unsupported archive path")}
		}
		// 未跟踪的嵌套 Git 仓库、含软链父目录路径与非常规文件不阻断会话归档（BUG 0162），
		// 统一记入 Skipped / SkippedDigests 并以不可丢弃前缀阻止静默回收独占 Worktree。
		if strings.HasSuffix(name, "/") {
			s.Skipped = append(s.Skipped, name)
			s.SkippedDigests = append(s.SkippedDigests, skippedPrefixNestedRepo+"dir")
			continue
		}
		if err = validateNoSymlinkParents(root, name); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				s.Skipped = append(s.Skipped, name)
				s.SkippedDigests = append(s.SkippedDigests, skippedPrefixSymlinkParent+"symlink")
				continue
			}
		}
		info, statErr := root.Lstat(name)
		switch {
		case errors.Is(statErr, os.ErrNotExist):
			// 可能是已跟踪文件的删除，或未跟踪文件在竞态中已消失；由 stageArchivePaths 按索引归属筛选。
		case statErr != nil:
			return s, statErr
		case !info.Mode().IsRegular():
			s.Skipped = append(s.Skipped, name)
			s.SkippedDigests = append(s.SkippedDigests, fmt.Sprintf("%s%o", skippedPrefixNonRegular, info.Mode()))
			continue
		case info.Size() > archiveFileLimit:
			digest, fpErr := skippedFingerprint(g.ctx, root, name, info)
			if errors.Is(fpErr, os.ErrNotExist) {
				candidates = append(candidates, name)
				continue
			}
			if fpErr != nil {
				return s, fpErr
			}
			s.Skipped = append(s.Skipped, name)
			s.SkippedDigests = append(s.SkippedDigests, digest)
			continue
		}
		candidates = append(candidates, name)
	}
	if len(candidates) > 0 {
		if err = g.stageArchivePaths(root, candidates, &s); err != nil {
			return s, err
		}
	}
	s.Work, err = g.git("write-tree")
	return s, err
}

func (g archiveGit) stateHeadFallbackErr(err error) (archiveState, error) {
	var snapErr *ArchiveSnapshotError
	if errors.As(err, &snapErr) {
		slog.Warn("archive git rev-parse HEAD failed", "detail", snapErr.Detail, "error", err)
	}
	return archiveState{}, err
}

// stageArchivePaths 将工作区候选路径写入临时索引，并对 ls-files 到 git add 之间的
// 文件竞态消失执行有限次数重筛重试（保留已跟踪文件的删除，跳过已消失的未跟踪路径，BUG 0185 G4）。
func (g archiveGit) stageArchivePaths(root *os.Root, candidates []string, s *archiveState) error {
	const maxRaceRetries = 3
	if g.beforeAddHook != nil {
		g.beforeAddHook()
	}
	paths := candidates
	var inIndex map[string]bool
	loadIndex := func() map[string]bool {
		if inIndex != nil {
			return inIndex
		}
		inIndex = make(map[string]bool)
		if raw, err := g.gitQuiet("ls-files", "-z"); err == nil {
			for p := range strings.SplitSeq(raw, "\x00") {
				if p != "" {
					inIndex[p] = true
				}
			}
		}
		return inIndex
	}

	for attempt := 0; ; attempt++ {
		if len(paths) == 0 {
			return nil
		}
		var payload strings.Builder
		for _, name := range paths {
			payload.WriteString(name)
			payload.WriteByte(0)
		}
		_, err := g.runQuiet(payload.String(), "add", "-A", "--pathspec-from-file=-", "--pathspec-file-nul")
		if err == nil {
			return nil
		}
		if g.ctx.Err() != nil {
			return classifyArchiveContextErr(g.ctx.Err())
		}
		if attempt >= maxRaceRetries {
			var snapErr *ArchiveSnapshotError
			detail := ""
			if errors.As(err, &snapErr) {
				detail = snapErr.Detail
			}
			slog.Warn("archive git add failed after retries", "detail", detail, "error", err)
			return err
		}
		idx := loadIndex()
		filtered := make([]string, 0, len(paths))
		dropped := 0
		for _, name := range paths {
			info, statErr := root.Lstat(name)
			if errors.Is(statErr, os.ErrNotExist) {
				if idx[name] {
					filtered = append(filtered, name)
				} else {
					dropped++
				}
				continue
			}
			if statErr == nil && !info.Mode().IsRegular() {
				s.Skipped = append(s.Skipped, name)
				s.SkippedDigests = append(s.SkippedDigests, fmt.Sprintf("%s%o", skippedPrefixNonRegular, info.Mode()))
				dropped++
				continue
			}
			filtered = append(filtered, name)
		}
		if dropped == 0 {
			var snapErr *ArchiveSnapshotError
			detail := ""
			if errors.As(err, &snapErr) {
				detail = snapErr.Detail
			}
			slog.Warn("archive git add failed", "detail", detail, "error", err)
			return err
		}
		paths = filtered
	}
}

// CapturedArchiveRepo 保存单次 Git 仓库现场采集的只读快照载荷与预压缩补丁。
// 同批次多会话归档对相同 (origin, target) 路径可复用该结果，仅各自物化独立归档目录与 Ref，
// 避免对同一仓库重复执行数十次 Git 扫描与压缩（BUG 0165）。
type CapturedArchiveRepo struct {
	manifest       archiveManifest
	template       *corev1.ArchiveGitMountSnapshot
	compressed     [3][]byte
	bundleBytes    uint64
	hasCommitted   bool
	hasUncommitted bool
}

// CaptureArchiveRepo 采集指定仓库路径的只读 Git 现场、变更统计与预压缩补丁。
// 非 Git 目录返回 (nil, nil)；不写入任何归档文件或 Ref。
//
// 对合并冲突态返回 [ArchiveErrMergeConflict]，对尚无首次提交的空仓返回 [ArchiveErrUnbornHead]；
// 对无共同祖先的孤儿分支自动降级为空 MergeBaseCommit 并安全封存 HEAD 与工作区差异；
// 对非 UTF-8 提交主题与可读元数据做安全清洗而不中断归档（design/0042 · BUG 0185）。
func CaptureArchiveRepo(ctx context.Context, origin, path string) (*CapturedArchiveRepo, error) {
	ctx, cancel := context.WithTimeout(ctx, archiveCaptureTimeout)
	defer cancel()
	if !filepath.IsAbs(path) {
		return nil, errors.New("expected absolute archive target")
	}
	if info, err := os.Stat(path); err != nil || !info.IsDir() {
		return nil, &ArchiveSnapshotError{Kind: ArchiveErrMissingDir, Err: errors.New("missing archive target")}
	}
	if _, err := os.Lstat(filepath.Join(path, ".git")); errors.Is(err, os.ErrNotExist) {
		if _, err = os.Lstat(filepath.Join(origin, ".git")); err == nil {
			return nil, errors.New("missing worktree metadata")
		}
		return nil, nil
	}
	g := archiveGit{ctx: ctx, dir: path}
	o := archiveGit{ctx: ctx, dir: origin}
	common, dir, err := g.layout()
	if err != nil {
		return nil, err
	}
	oc, od, err := o.layout()
	if err != nil || oc != common || od != oc {
		return nil, errors.New("archive origin is not the matching main repository")
	}
	s, err := g.state(dir)
	if err != nil {
		return nil, err
	}
	m := &corev1.ArchiveGitMountSnapshot{OriginRootPath: origin, CapturedTargetPath: path, IsWorktree: dir != common, HeadCommit: s.Head, WorktreeBranch: s.Branch, SkippedLargeFiles: s.Skipped}
	if m.IsWorktree {
		m.CurrentWorktreeState = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT
	}
	if m.MainBranch, m.MainHeadCommit, err = o.main(""); err != nil {
		if ctx.Err() != nil {
			return nil, classifyArchiveContextErr(ctx.Err())
		}
		if unborn, _ := o.isUnbornHead(); unborn {
			m.MainBranch = ""
			m.MainHeadCommit = ""
		} else {
			return nil, err
		}
	}
	m.MainBranch = strings.ToValidUTF8(m.MainBranch, "?")
	if m.MainHeadCommit != "" {
		if base, baseErr := g.gitQuiet("merge-base", s.Head, m.MainHeadCommit); baseErr == nil {
			m.MergeBaseCommit = base
		} else if ctx.Err() != nil {
			return nil, classifyArchiveContextErr(ctx.Err())
		} else {
			// 孤儿分支或无共同祖先：安全降级为空 merge_base_commit，以 HEAD 树封存且跳过提交补丁（BUG 0185 G4）。
			m.MergeBaseCommit = ""
		}
		if counts, countErr := g.gitQuiet("rev-list", "--left-right", "--count", s.Head+"..."+m.MainHeadCommit); countErr == nil {
			_, _ = fmt.Sscan(counts, &m.AheadCount, &m.BehindCount)
		} else if ctx.Err() != nil {
			return nil, classifyArchiveContextErr(ctx.Err())
		}
	} else {
		if countStr, countErr := g.gitQuiet("rev-list", "--count", s.Head); countErr == nil {
			_, _ = fmt.Sscan(countStr, &m.AheadCount)
		} else if ctx.Err() != nil {
			return nil, classifyArchiveContextErr(ctx.Err())
		}
	}
	if m.HeadCommitSubject, err = g.git("show", "-s", "--format=%s", s.Head); err != nil {
		return nil, err
	}
	m.HeadCommitSubject = strings.ToValidUTF8(m.HeadCommitSubject, "?")
	headTree, err := g.git("rev-parse", s.Head+"^{tree}")
	if err != nil {
		return nil, err
	}
	m.WasDirty = s.Index != headTree || s.Index != s.Work || len(s.Skipped) > 0
	a := archiveManifest{State: s, Base: m.MergeBaseCommit, Origin: origin, Target: path, Common: common, Dir: dir, Main: m.MainBranch, MainHead: m.MainHeadCommit}
	if m.WasDirty {
		staged, err := g.git("commit-tree", s.Index, "-p", s.Head, "-m", "verdor archive index")
		if err != nil {
			return nil, err
		}
		if a.Dirty, err = g.git("commit-tree", s.Work, "-p", s.Head, "-p", staged, "-m", "verdor archive worktree"); err != nil {
			return nil, err
		}
	}
	patches, err := g.patches(a)
	if err != nil {
		return nil, err
	}
	if err = g.changedFiles(m, a); err != nil {
		return nil, err
	}
	digests, compressed, bundleBytes, err := compressArchivePatches(patches)
	if err != nil {
		return nil, err
	}
	a.Digests = digests
	return &CapturedArchiveRepo{
		manifest:       a,
		template:       m,
		compressed:     compressed,
		bundleBytes:    bundleBytes,
		hasCommitted:   patches[0] != "",
		hasUncommitted: patches[1] != "" || patches[2] != "",
	}, nil
}

// CaptureArchiveMount 按设计 0042 §2 生成独立代次。非 Git 目录返回 nil,nil；
// 调用方持久化新快照后才能清理旧代次，事务失败则仅清理本次返回值。
func CaptureArchiveMount(ctx context.Context, root, sessionID, mountKey, origin, path string) (*corev1.ArchiveGitMountSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, archiveCaptureTimeout)
	defer cancel()
	if !filepath.IsAbs(path) {
		return nil, errors.New("expected absolute archive target")
	}
	if info, err := os.Stat(path); err != nil || !info.IsDir() {
		return nil, &ArchiveSnapshotError{Kind: ArchiveErrMissingDir, Err: errors.New("missing archive target")}
	}
	if _, err := os.Lstat(filepath.Join(path, ".git")); errors.Is(err, os.ErrNotExist) {
		if _, err = os.Lstat(filepath.Join(origin, ".git")); err == nil {
			return nil, errors.New("missing worktree metadata")
		}
		return nil, nil
	}
	if err := archiveLocation(root, sessionID, mountKey); err != nil {
		return nil, err
	}
	captured, err := CaptureArchiveRepo(ctx, origin, path)
	if err != nil || captured == nil {
		return nil, err
	}
	return captured.Materialize(ctx, root, sessionID, mountKey)
}

func (g archiveGit) changedFiles(m *corev1.ArchiveGitMountSnapshot, a archiveManifest) error {
	s := a.State
	for i, pair := range [][2]string{{a.Base, s.Head}, {s.Head, s.Index}, {s.Index, s.Work}} {
		if pair[0] == "" || pair[1] == "" || pair[0] == pair[1] {
			continue
		}
		args := []string{"--no-ext-diff", "--no-textconv", "--no-renames", "-z", pair[0], pair[1], "--"}
		statuses, err := g.git(append([]string{"diff", "--name-status"}, args...)...)
		if err != nil {
			return err
		}
		nums, err := g.git(append([]string{"diff", "--numstat"}, args...)...)
		if err != nil {
			return err
		}
		stats := parseGitNumstatZ(nums, "")
		fields := strings.Split(statuses, "\x00")
		for j := 0; j+1 < len(fields); j += 2 {
			name, status := fields[j+1], fields[j]
			n := stats[name]
			if i == 2 && status == "A" {
				status = "??"
			}
			m.ChangedFiles = append(m.ChangedFiles, &corev1.ArchiveGitFileStat{Path: strings.ToValidUTF8(name, "?"), Status: status, Staged: i == 1, Additions: n.additions, Deletions: n.deletions, IsBinary: n.isBinary})
		}
	}
	return nil
}
