package workspace

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出归档工作树恢复入口（design/0042）
// ==============================

// RestoreCleanWorktreeOnMain 基于主仓库最新主分支新建全新干净隔离工作树，不读取任何归档补丁或保护引用。
// 适用于无快照（强制移除 / 归档前目录缺失）或 30 天快照已到期释放后的恢复场景（design/0042 §4.2）。
func RestoreCleanWorktreeOnMain(ctx context.Context, originPath, mainBranch, targetBranch string) (string, error) {
	o := archiveGit{ctx: ctx, dir: filepath.Clean(strings.TrimSpace(originPath))}
	common, dir, err := o.layout()
	if err != nil || common != dir {
		return "", errors.New("invalid archive origin")
	}
	branch, err := prepareArchiveRecoveryBranch(o, targetBranch)
	if err != nil {
		return "", err
	}
	_, base, err := o.main(mainBranch)
	if err != nil {
		return "", err
	}
	return createArchiveRecoveryWorktree(o, branch, base)
}

// ==============================
// 私有恢复分支校验与工作树创建辅助
// ==============================

func hasNoRestorableSnapshot(m *corev1.ArchiveGitMountSnapshot) bool {
	if m == nil {
		return true
	}
	switch m.CurrentWorktreeState {
	case corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_REMOVED_WITHOUT_SNAPSHOT,
		corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_SNAPSHOT_EXPIRED:
		return true
	}
	return m.SnapshotPurgedUnixMs > 0 || strings.TrimSpace(m.PinnedHeadRef) == ""
}

func prepareArchiveRecoveryBranch(o archiveGit, branch string) (string, error) {
	if branch == "" {
		branch = "verdor/recover-" + strings.ToLower(rand.Text()[:12])
	}
	if strings.HasPrefix(branch, "-") || branch == "HEAD" {
		return "", errors.New("invalid archive recovery branch")
	}
	if _, err := o.git("check-ref-format", "refs/heads/"+branch); err != nil {
		return "", err
	}
	return branch, nil
}

func createArchiveRecoveryWorktree(o archiveGit, branch, base string) (string, error) {
	parent := filepath.Join(filepath.Dir(o.dir), ".verdor-worktrees")
	if err := os.Mkdir(parent, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	if st, e := os.Lstat(parent); e != nil || !st.IsDir() {
		return "", errors.New("unsafe worktree parent")
	}
	path, err := os.MkdirTemp(parent, filepath.Base(o.dir)+"-"+sanitizeBranchForPath(branch)+"-*")
	if err != nil {
		return "", err
	}
	if _, err = o.git("worktree", "add", "-b", branch, "--", path, base); err != nil {
		_ = os.Remove(path) // 仅尝试回收刚创建的空目录。
		return "", err
	}
	return path, nil
}

// RestoreArchiveMount 从归档创建全新分支，不重置任何已有分支。三方冲突返回文件名而非错误；
// 创建后若出现其他错误，仍返回新目录，由上层记录并协调处理，不自动移除工作树。
//
// 当挂载处于 REMOVED_WITHOUT_SNAPSHOT / SNAPSHOT_EXPIRED 或缺少补丁元数据时：
//   - RECREATE_ON_MAIN_WITH_SNAPSHOT（及目录缺失时的 UNSPECIFIED）：直接基于最新主分支新建全新干净工作树，
//     不尝试读取 .patch.gz 或 pinned_*_ref；
//   - RESTORE_EXACT_SNAPSHOT_WORKTREE：返回携带 [contracts.ReasonArchiveSnapshotExpired] 的
//     [contracts.ErrPreconditionFailed] 错误（design/0042 §4.2）。
func RestoreArchiveMount(ctx context.Context, root, sessionID string, m *corev1.ArchiveGitMountSnapshot, mode corev1.ArchiveRecoveryMode, branch string) (path string, conflicts []string, err error) {
	if m == nil {
		return "", nil, errors.New("missing archive mount")
	}
	o := archiveGit{ctx: ctx, dir: m.OriginRootPath}
	common, dir, err := o.layout()
	if err != nil || common != dir {
		return "", nil, errors.New("invalid archive origin")
	}
	switch mode {
	case corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_ATTACH_MAIN_BRANCH_DIRECTLY:
		return o.dir, nil, nil
	case corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_KEEP_EXISTING, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_UNSPECIFIED:
		g := archiveGit{ctx: ctx, dir: m.CapturedTargetPath}
		if (g.dir != "" && func() bool { _, e := os.Lstat(g.dir); return !errors.Is(e, os.ErrNotExist) }()) || mode == corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_KEEP_EXISTING {
			c, d, e := g.layout()
			if e != nil || c != common || m.IsWorktree != (d != c) {
				return "", nil, errors.New("original archive worktree unavailable")
			}
			return g.dir, nil, nil
		}
	case corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE:
	default:
		return "", nil, errors.New("unknown archive recovery mode")
	}
	exact := mode == corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE
	if hasNoRestorableSnapshot(m) {
		if exact {
			return "", nil, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonArchiveSnapshotExpired,
				"archive snapshot is expired or unavailable; exact snapshot restore is not possible",
				nil,
			)
		}
		path, err = RestoreCleanWorktreeOnMain(ctx, m.OriginRootPath, m.MainBranch, branch)
		return path, nil, err
	}
	branch, err = prepareArchiveRecoveryBranch(o, branch)
	if err != nil {
		return "", nil, err
	}
	r, a, err := openArchive(root, sessionID, m)
	if err != nil {
		return "", nil, err
	}
	defer r.Close()
	if a.Common != common {
		return "", nil, errors.New("archive origin changed")
	}
	if exact && len(a.State.Skipped) > 0 {
		return "", nil, errors.New("cannot restore skipped archive files exactly")
	}
	p, err := readArchivePatches(r, a)
	if err != nil {
		if e := o.verifyPins(m, a); e != nil {
			return "", nil, errors.Join(err, e)
		}
		if p, err = o.patches(a); err != nil {
			return "", nil, err
		}
	}
	var base string
	if exact {
		base, err = o.archiveBase(a, p[0])
	} else {
		_, base, err = o.main(m.MainBranch)
	}
	if err != nil {
		return "", nil, err
	}
	path, err = createArchiveRecoveryWorktree(o, branch, base)
	if err != nil {
		return "", nil, err
	}
	g := archiveGit{ctx: ctx, dir: path}
	if exact {
		if p[1] != "" {
			if _, err = g.run(p[1], "apply", "--whitespace=nowarn", "-"); err != nil {
				return path, nil, err
			}
		}
		if p[2] != "" {
			_, err = g.run(p[2], "apply", "--cached", "--whitespace=nowarn", "-")
		}
		return path, nil, err
	}
	conflicts, err = g.migrateArchive(p)
	return path, conflicts, err
}

// 隐藏引用和原提交都被 GC 后，用共同基点和离线补丁重建等价树，不伪造原提交身份。
func (g archiveGit) archiveBase(a archiveManifest, patch string) (string, error) {
	if _, err := g.gitQuiet("cat-file", "-e", a.State.Head+"^{commit}"); err == nil {
		return a.State.Head, nil
	}
	if a.Base == "" {
		return "", errors.New("cannot reconstruct orphan archive commit without pinned ref")
	}
	tmp, err := os.MkdirTemp("", "verdor-base-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	g.index = filepath.Join(tmp, "index")
	if _, err = g.git("read-tree", a.Base); err != nil {
		return "", err
	}
	if patch != "" {
		if _, err = g.run(patch, "apply", "--cached", "--whitespace=nowarn", "-"); err != nil {
			return "", err
		}
	}
	tree, err := g.git("write-tree")
	if err != nil {
		return "", err
	}
	return g.git("commit-tree", tree, "-p", a.Base, "-m", "verdor recovered archive base")
}

func (g archiveGit) migrateArchive(p archivePatches) ([]string, error) {
	conflicts, err := g.applyArchive(p[0], nil)
	if err != nil {
		return nil, err
	}
	// 在独立索引重放 HEAD..index；实际目录重放 HEAD..worktree，避免把未追踪文件暂存。
	var staged string
	if len(conflicts) == 0 {
		staged, err = g.git("write-tree")
		if err != nil {
			return nil, err
		}
		if p[2] != "" {
			tmp, e := os.MkdirTemp("", "verdor-stage-*")
			if e != nil {
				return nil, e
			}
			defer os.RemoveAll(tmp)
			shadow := g
			shadow.index = filepath.Join(tmp, "index")
			if _, err = shadow.git("read-tree", staged); err != nil {
				return nil, err
			}
			if _, err = shadow.runQuiet(p[2], "apply", "--cached", "--3way", "--whitespace=nowarn", "-"); err != nil {
				// 只将真正冲突的文件写入真实索引；其余文件仍需恢复工作区版本。
				names, e := shadow.unmerged()
				if e != nil || len(names) == 0 {
					return nil, errors.Join(err, e)
				}
				args := []string{"apply", "--3way", "--whitespace=nowarn"}
				for _, name := range names {
					args = append(args, "--include="+archivePattern(name))
				}
				_, applyErr := g.runQuiet(p[2], append(args, "-")...)
				actual, e := g.unmerged()
				if e != nil || !slices.Equal(actual, names) {
					return nil, errors.Join(err, applyErr, e)
				}
				return g.applyArchive(p[1], actual)
			}
			staged, err = shadow.git("write-tree")
			if err != nil {
				return nil, err
			}
		}
	}
	conflicts, err = g.applyArchive(p[1], conflicts)
	if err != nil {
		return nil, err
	}
	if len(conflicts) == 0 {
		_, err = g.git("read-tree", staged)
	}
	return conflicts, err
}

func (g archiveGit) applyArchive(patch string, conflicts []string) ([]string, error) {
	if patch == "" {
		return conflicts, nil
	}
	args := []string{"apply", "--3way", "--whitespace=nowarn"}
	for _, name := range conflicts {
		args = append(args, "--exclude="+archivePattern(name))
	}
	_, err := g.runQuiet(patch, append(args, "-")...)
	if err == nil {
		return conflicts, nil
	}
	names, e := g.unmerged()
	if e != nil {
		return nil, e
	}
	if len(names) == 0 || slices.Equal(names, conflicts) {
		return nil, fmt.Errorf("archive migration failed: %w", err)
	}
	return names, nil
}

func archivePattern(name string) string {
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`).Replace(name)
}

func (g archiveGit) unmerged() ([]string, error) {
	out, err := g.git("diff", "--cached", "--name-only", "--diff-filter=U", "-z")
	if err != nil || out == "" {
		return nil, err
	}
	return strings.Split(strings.TrimSuffix(out, "\x00"), "\x00"), nil
}
