package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

const (
	archiveFileLimit      = 2 << 20
	archivePatchLimit     = 16 << 20
	archiveCaptureTimeout = 15 * time.Second

	skippedPrefixNestedRepo    = "nested-repo:"
	skippedPrefixSymlinkParent = "symlink-parent:"
	skippedPrefixNonRegular    = "non-regular:"
)

// ArchiveErrorKind 描述归档快照失败的受控分类，供上层映射为结构化 google.rpc.ErrorInfo（BUG 0162）。
type ArchiveErrorKind string

const (
	ArchiveErrNestedRepo      ArchiveErrorKind = "nested_repo"
	ArchiveErrUnsupportedFile ArchiveErrorKind = "unsupported_file"
	ArchiveErrPatchTooLarge   ArchiveErrorKind = "patch_too_large"
	ArchiveErrTimeout         ArchiveErrorKind = "timeout"
	ArchiveErrMissingDir      ArchiveErrorKind = "missing_dir"
	ArchiveErrFailed          ArchiveErrorKind = "failed"
)

// ArchiveSnapshotError 携带归档快照失败分类与相对路径，避免调用方依赖英文错误文案匹配。
type ArchiveSnapshotError struct {
	Kind ArchiveErrorKind
	Path string
	Err  error
}

func (e *ArchiveSnapshotError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	if e.Path != "" {
		return fmt.Sprintf("archive snapshot %s: %s", e.Kind, e.Path)
	}
	return fmt.Sprintf("archive snapshot %s", e.Kind)
}

func (e *ArchiveSnapshotError) Unwrap() error { return e.Err }

func isNonDiscardableSkipDigest(digest string) bool {
	return strings.HasPrefix(digest, skippedPrefixNestedRepo) ||
		strings.HasPrefix(digest, skippedPrefixSymlinkParent) ||
		strings.HasPrefix(digest, skippedPrefixNonRegular)
}

type archiveGit struct {
	ctx        context.Context
	dir, index string
}

type archiveOutput struct {
	buf      bytes.Buffer
	overflow bool
}

func (b *archiveOutput) Write(p []byte) (int, error) {
	if b.buf.Len()+len(p) > archivePatchLimit {
		b.overflow = true
		return 0, &ArchiveSnapshotError{Kind: ArchiveErrPatchTooLarge, Err: errors.New("archive git output exceeds 16 MiB")}
	}
	return b.buf.Write(p)
}

// 不继承调用进程的仓库定位、索引、路径匹配或配置覆盖变量。
func (g archiveGit) run(input string, args ...string) (string, error) {
	options := []string{
		"--no-optional-locks", "--no-replace-objects", "--literal-pathspecs",
		"-c", "core.hooksPath=" + os.DevNull, "-c", "core.fsmonitor=false",
		"-c", "core.untrackedCache=false", "-c", "core.splitIndex=false",
		"-c", "submodule.recurse=false", "-c", "diff.ignoreSubmodules=none",
	}
	cmd := utility.NewHiddenCommandContext(g.ctx, "git", append(options, args...)...)
	cmd.WaitDelay = time.Second
	cmd.Dir = g.dir
	for _, env := range os.Environ() {
		if !strings.HasPrefix(strings.ToUpper(env), "GIT_") {
			cmd.Env = append(cmd.Env, env)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_AUTHOR_NAME=Verdor", "GIT_AUTHOR_EMAIL=archive@localhost", "GIT_COMMITTER_NAME=Verdor", "GIT_COMMITTER_EMAIL=archive@localhost", "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1")
	if g.index != "" {
		cmd.Env = append(cmd.Env, "GIT_INDEX_FILE="+g.index)
	}
	var out archiveOutput
	cmd.Stdout = &out
	cmd.Stdin = strings.NewReader(input)
	if err := cmd.Run(); err != nil {
		if out.overflow {
			return "", &ArchiveSnapshotError{Kind: ArchiveErrPatchTooLarge, Err: errors.New("archive git output exceeds 16 MiB")}
		}
		if g.ctx.Err() != nil {
			if errors.Is(g.ctx.Err(), context.DeadlineExceeded) {
				return "", &ArchiveSnapshotError{Kind: ArchiveErrTimeout, Err: g.ctx.Err()}
			}
			return "", g.ctx.Err()
		}
		return "", fmt.Errorf("archive git %s: %w", args[0], err)
	}
	if args[0] == "diff" {
		return out.buf.String(), nil
	}
	return strings.TrimSuffix(out.buf.String(), "\n"), nil
}
func (g archiveGit) git(args ...string) (string, error) { return g.run("", args...) }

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
	remote, _ := g.git("symbolic-ref", "-q", "refs/remotes/origin/HEAD")
	configured, _ := g.git("config", "--get", "init.defaultBranch")
	current, _ := g.git("symbolic-ref", "-q", "HEAD")
	for _, name := range []string{preferred, strings.TrimPrefix(remote, "refs/remotes/origin/"), "main", "master", configured, strings.TrimPrefix(current, "refs/heads/")} {
		if name == "" {
			continue
		}
		ref := "refs/heads/" + name
		if _, err := g.git("check-ref-format", ref); err != nil {
			continue
		}
		if id, err := g.git("rev-parse", "--verify", ref+"^{commit}"); err == nil {
			return name, id, nil
		}
	}
	id, err := g.git("rev-parse", "--verify", "HEAD^{commit}")
	return "", id, err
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
	if s.Head, err = g.git("rev-parse", "--verify", "HEAD^{commit}"); err != nil {
		return s, err
	}
	s.Branch, err = g.git("rev-parse", "--abbrev-ref", "HEAD")
	if err != nil {
		return s, err
	}
	if s.Branch == "HEAD" {
		s.Branch = ""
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
	var paths strings.Builder
	for _, name := range strings.Split(names, "\x00") {
		if name == "" {
			continue
		}
		if !utf8.ValidString(name) || !filepath.IsLocal(name) || hasGitMetadataSegment(name) {
			return s, &ArchiveSnapshotError{Kind: ArchiveErrUnsupportedFile, Path: name, Err: errors.New("unsupported archive path")}
		}
		// 未跟踪的嵌套 Git 仓库、含软链父目录路径与非常规文件不阻断会话归档（BUG 0162），
		// 统一记入 Skipped / SkippedDigests 并以不可丢弃前缀阻止静默回收独占 Worktree。
		if strings.HasSuffix(name, "/") {
			s.Skipped = append(s.Skipped, name)
			s.SkippedDigests = append(s.SkippedDigests, skippedPrefixNestedRepo+"dir")
			continue
		}
		if err = validateNoSymlinkParents(root, name); err != nil {
			s.Skipped = append(s.Skipped, name)
			s.SkippedDigests = append(s.SkippedDigests, skippedPrefixSymlinkParent+"symlink")
			continue
		}
		info, statErr := root.Lstat(name)
		switch {
		case errors.Is(statErr, os.ErrNotExist):
		case statErr != nil:
			return s, statErr
		case !info.Mode().IsRegular():
			s.Skipped = append(s.Skipped, name)
			s.SkippedDigests = append(s.SkippedDigests, fmt.Sprintf("%s%o", skippedPrefixNonRegular, info.Mode()))
			continue
		case info.Size() > archiveFileLimit:
			digest, err := skippedFingerprint(g.ctx, root, name, info)
			if err != nil {
				return s, err
			}
			s.Skipped = append(s.Skipped, name)
			s.SkippedDigests = append(s.SkippedDigests, digest)
			continue
		}
		paths.WriteString(name)
		paths.WriteByte(0)
	}
	if paths.Len() > 0 {
		if _, err = g.run(paths.String(), "add", "-A", "--pathspec-from-file=-", "--pathspec-file-nul"); err != nil {
			return s, err
		}
	}
	s.Work, err = g.git("write-tree")
	return s, err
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
		return nil, err
	}
	if m.MergeBaseCommit, err = g.git("merge-base", s.Head, m.MainHeadCommit); err != nil {
		return nil, err
	}
	counts, err := g.git("rev-list", "--left-right", "--count", s.Head+"..."+m.MainHeadCommit)
	if err != nil {
		return nil, err
	}
	if _, err = fmt.Sscan(counts, &m.AheadCount, &m.BehindCount); err != nil {
		return nil, err
	}
	if m.HeadCommitSubject, err = g.git("show", "-s", "--format=%s", s.Head); err != nil {
		return nil, err
	}
	if !utf8.ValidString(m.HeadCommitSubject) || !utf8.ValidString(s.Branch) || !utf8.ValidString(m.MainBranch) {
		return nil, errors.New("invalid UTF-8 in Git metadata")
	}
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
		if pair[0] == pair[1] {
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
			if !utf8.ValidString(name) {
				return errors.New("invalid UTF-8 in archive file name")
			}
			m.ChangedFiles = append(m.ChangedFiles, &corev1.ArchiveGitFileStat{Path: name, Status: status, Staged: i == 1, Additions: n.additions, Deletions: n.deletions, IsBinary: n.isBinary})
		}
	}
	return nil
}
