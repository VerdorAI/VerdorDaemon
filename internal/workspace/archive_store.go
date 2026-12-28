package workspace

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有归档清单、路径安全校验与补丁存储辅助
// ==============================

// 代次是清单的摘要，随 PinnedHeadRef 持久化，无需依赖可被替换的校验和旁文件。
type archiveManifest struct {
	Nonce, Session, Mount       string
	Origin, Target, Common, Dir string
	State                       archiveState
	Base, Dirty, Main, MainHead string
	Digests                     [3]string
}
type archivePatches [3]string

var archiveNames = [...]string{"committed.patch.gz", "uncommitted.patch.gz", "index.patch.gz", "manifest.json"}
var archiveSegment = regexp.MustCompile(`^[\pL\pN_-][\pL\pN_.-]{0,127}$`)
var archiveDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)

func archiveLocation(root, sid, key string) error {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || filepath.Dir(root) == root {
		return errors.New("invalid archive root")
	}
	for _, name := range []string{sid, key} {
		if !archiveSegment.MatchString(name) || strings.Contains(name, "..") || strings.HasSuffix(name, ".") || strings.HasSuffix(name, ".lock") || !filepath.IsLocal(name) {
			return errors.New("invalid archive identifier")
		}
	}
	return nil
}
func archivePrefix(sid, key string) string { return "refs/verdor/archives/" + sid + "/" + key + "/" }

func (g archiveGit) patches(a archiveManifest) (archivePatches, error) {
	var p archivePatches
	s := a.State
	left := archivePatchLimit
	for i, pair := range [][2]string{{a.Base, s.Head}, {s.Head, s.Work}, {s.Head, s.Index}} {
		if pair[0] == "" || pair[1] == "" || pair[0] == pair[1] {
			continue
		}
		if i == 2 && s.Index == s.Work {
			p[i] = p[1]
			continue
		}
		diff, err := g.git("diff", "--binary", "--full-index", "--no-renames", "--no-ext-diff", "--no-textconv", "--no-color", "--src-prefix=a/", "--dst-prefix=b/", pair[0], pair[1], "--")
		if err != nil {
			return p, err
		}
		left -= len(diff)
		if left < 0 {
			return p, &ArchiveSnapshotError{Kind: ArchiveErrPatchTooLarge, Err: errors.New("archive patches exceed 16 MiB")}
		}
		p[i] = diff
	}
	return p, nil
}

// 每一级单独检查；拒绝目录软链（即使其仍指向归档根内部）。
func archiveDir(root, sid, key, id string, create bool) (*os.Root, error) {
	if err := archiveLocation(root, sid, key); err != nil {
		return nil, err
	}
	if !archiveDigest.MatchString(id) {
		return nil, errors.New("invalid archive generation")
	}
	if create {
		if err := os.MkdirAll(root, 0700); err != nil {
			return nil, err
		}
	}
	info, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("unsafe archive root")
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	for _, name := range []string{sid, key, id} {
		if create {
			if err = r.Mkdir(name, 0700); err != nil && (name == id || !errors.Is(err, os.ErrExist)) {
				r.Close()
				return nil, err
			}
		}
		info, err = r.Lstat(name)
		if err != nil {
			r.Close()
			return nil, err
		}
		if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
			r.Close()
			return nil, errors.New("unsafe archive directory")
		}
		sub, err := r.OpenRoot(name)
		r.Close()
		if err != nil {
			return nil, err
		}
		r = sub
	}
	return r, nil
}

func compressArchivePatches(p archivePatches) (digests [3]string, compressed [3][]byte, bundleBytes uint64, err error) {
	for i, diff := range p {
		digests[i] = utility.SHA256Hex([]byte(diff))
		var z bytes.Buffer
		w := gzip.NewWriter(&z)
		if _, err = w.Write([]byte(diff)); err != nil {
			return digests, compressed, 0, err
		}
		if err = w.Close(); err != nil {
			return digests, compressed, 0, err
		}
		compressed[i] = z.Bytes()
		bundleBytes += uint64(len(compressed[i]))
	}
	return digests, compressed, bundleBytes, nil
}

func cloneArchiveMountSnapshot(src *corev1.ArchiveGitMountSnapshot) *corev1.ArchiveGitMountSnapshot {
	dst := &corev1.ArchiveGitMountSnapshot{
		MountKey:              src.MountKey,
		RepoId:                src.RepoId,
		MountAlias:            src.MountAlias,
		OriginRootPath:        src.OriginRootPath,
		CapturedTargetPath:    src.CapturedTargetPath,
		IsWorktree:            src.IsWorktree,
		CurrentWorktreeState:  src.CurrentWorktreeState,
		HeadCommit:            src.HeadCommit,
		WorktreeBranch:        src.WorktreeBranch,
		MainBranch:            src.MainBranch,
		MainHeadCommit:        src.MainHeadCommit,
		MergeBaseCommit:       src.MergeBaseCommit,
		AheadCount:            src.AheadCount,
		BehindCount:           src.BehindCount,
		HeadCommitSubject:     src.HeadCommitSubject,
		WasDirty:              src.WasDirty,
		HasCommittedPatch:     src.HasCommittedPatch,
		HasUncommittedPatch:   src.HasUncommittedPatch,
		PatchBundleBytes:      src.PatchBundleBytes,
		PinnedHeadRef:         src.PinnedHeadRef,
		PinnedWorktreeRef:     src.PinnedWorktreeRef,
		SkippedLargeFiles:     slices.Clone(src.SkippedLargeFiles),
		SnapshotExpiresUnixMs: src.SnapshotExpiresUnixMs,
		SnapshotPurgedUnixMs:  src.SnapshotPurgedUnixMs,
		SnapshotSkipReason:    src.SnapshotSkipReason,
	}
	if len(src.ChangedFiles) > 0 {
		dst.ChangedFiles = make([]*corev1.ArchiveGitFileStat, len(src.ChangedFiles))
		for i, f := range src.ChangedFiles {
			if f == nil {
				continue
			}
			dst.ChangedFiles[i] = &corev1.ArchiveGitFileStat{
				Path:      f.Path,
				Status:    f.Status,
				Staged:    f.Staged,
				Additions: f.Additions,
				Deletions: f.Deletions,
				IsBinary:  f.IsBinary,
			}
		}
	}
	return dst
}

// ==============================
// 导出暂存归档快照句柄与批量物化方法（design/0042）
// ==============================

// StagedArchiveMount 表示已完成独立归档目录落盘、等待（或已完成）Git Ref 钉扎的挂载快照。
type StagedArchiveMount struct {
	Snapshot  *corev1.ArchiveGitMountSnapshot // 已落盘生成的归档挂载快照元数据
	root      string
	sessionID string
	mountKey  string
	id        string
	origin    string
	refCmds   string
	pinned    bool
}

// OriginRootPath 返回该暂存快照对应的源主仓根路径。
func (s *StagedArchiveMount) OriginRootPath() string {
	if s == nil {
		return ""
	}
	return s.origin
}

// SessionID 返回该暂存快照归属的会话 ID。
func (s *StagedArchiveMount) SessionID() string {
	if s == nil {
		return ""
	}
	return s.sessionID
}

// CleanupFiles 仅在尚未完成 Ref 钉扎时清理本次落盘的归档文件；已钉扎快照须走 DeleteArchiveMount。
func (s *StagedArchiveMount) CleanupFiles() error {
	if s == nil || s.pinned {
		return nil
	}
	return removeArchiveFiles(s.root, s.sessionID, s.mountKey, s.id)
}

// Stage 将采集结果物化为指定会话/挂载的独立目录与独立代次文件，不立即执行 git update-ref，
// 供同批次调用方按源主仓合并为单次原子 update-ref（BUG 0165）。
func (c *CapturedArchiveRepo) Stage(root, sessionID, mountKey string) (_ *StagedArchiveMount, err error) {
	if c == nil {
		return nil, errors.New("missing captured archive repository")
	}
	a := c.manifest
	a.State.Skipped = slices.Clone(a.State.Skipped)
	a.State.SkippedDigests = slices.Clone(a.State.SkippedDigests)
	a.Nonce = rand.Text()
	a.Session = sessionID
	a.Mount = mountKey
	data, err := json.Marshal(a)
	if err != nil {
		return nil, err
	}
	id := utility.SHA256Hex(data)
	r, err := archiveDir(root, sessionID, mountKey, id, true)
	if err != nil {
		return nil, err
	}
	defer func() {
		r.Close()
		if err != nil {
			_ = removeArchiveFiles(root, sessionID, mountKey, id)
		}
	}()
	for i, name := range archiveNames {
		b := data
		if i < len(c.compressed) {
			b = c.compressed[i]
		}
		f, err := r.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return nil, err
		}
		_, err = f.Write(b)
		if err == nil {
			err = f.Sync()
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return nil, err
		}
	}
	m := cloneArchiveMountSnapshot(c.template)
	m.MountKey = mountKey
	m.PatchBundleBytes = c.bundleBytes
	m.HasCommittedPatch = c.hasCommitted
	m.HasUncommittedPatch = c.hasUncommitted
	prefix := archivePrefix(sessionID, mountKey) + id + "/"
	m.PinnedHeadRef = prefix + "head"
	var cmds strings.Builder
	cmds.WriteString("create ")
	cmds.WriteString(m.PinnedHeadRef)
	cmds.WriteByte(' ')
	cmds.WriteString(m.HeadCommit)
	cmds.WriteByte('\n')
	if a.Dirty != "" {
		m.PinnedWorktreeRef = prefix + "worktree"
		cmds.WriteString("create ")
		cmds.WriteString(m.PinnedWorktreeRef)
		cmds.WriteByte(' ')
		cmds.WriteString(a.Dirty)
		cmds.WriteByte('\n')
	}
	return &StagedArchiveMount{
		Snapshot:  m,
		root:      root,
		sessionID: sessionID,
		mountKey:  mountKey,
		id:        id,
		origin:    a.Origin,
		refCmds:   cmds.String(),
	}, nil
}

// PinStagedArchiveMounts 将归属同一主仓的多条归档保护 Ref 合并为单次 git update-ref 原子事务提交。
func PinStagedArchiveMounts(ctx context.Context, origin string, staged []*StagedArchiveMount) error {
	if len(staged) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, archiveCaptureTimeout)
	defer cancel()
	var cmds strings.Builder
	for _, st := range staged {
		if st == nil || st.pinned {
			continue
		}
		cmds.WriteString(st.refCmds)
	}
	if cmds.Len() == 0 {
		return nil
	}
	g := archiveGit{ctx: ctx, dir: origin}
	if _, err := g.run(cmds.String(), "update-ref", "--no-deref", "--stdin"); err != nil {
		return err
	}
	for _, st := range staged {
		if st != nil {
			st.pinned = true
		}
	}
	return nil
}

// Materialize 为单个会话/挂载落盘并钉扎独立归档代次；失败时自动清理本次落盘文件。
func (c *CapturedArchiveRepo) Materialize(ctx context.Context, root, sessionID, mountKey string) (*corev1.ArchiveGitMountSnapshot, error) {
	st, err := c.Stage(root, sessionID, mountKey)
	if err != nil {
		return nil, err
	}
	if err := PinStagedArchiveMounts(ctx, st.origin, []*StagedArchiveMount{st}); err != nil {
		_ = st.CleanupFiles()
		return nil, err
	}
	return st.Snapshot, nil
}

func readArchiveFile(r *os.Root, name string, compressed bool) ([]byte, error) {
	st, err := r.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > archivePatchLimit+(1<<20) {
		return nil, errors.New("unsafe archive file")
	}
	f, err := r.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var reader io.Reader = f
	if compressed {
		z, err := gzip.NewReader(f)
		if err != nil {
			return nil, err
		}
		defer z.Close()
		reader = z
	}
	data, exceeded, err := utility.ReadLimited(reader, archivePatchLimit)
	if err != nil {
		return nil, err
	}
	if exceeded {
		return nil, errors.New("archive size limit exceeded")
	}
	return data, nil
}

func archiveID(sid string, m *corev1.ArchiveGitMountSnapshot) (string, error) {
	if m == nil {
		return "", errors.New("missing archive mount")
	}
	prefix := archivePrefix(sid, m.MountKey)
	id := strings.TrimSuffix(strings.TrimPrefix(m.PinnedHeadRef, prefix), "/head")
	if !archiveDigest.MatchString(id) || m.PinnedHeadRef != prefix+id+"/head" || m.PinnedWorktreeRef != "" && m.PinnedWorktreeRef != prefix+id+"/worktree" {
		return "", errors.New("invalid archive references")
	}
	return id, nil
}
func openArchive(root, sid string, m *corev1.ArchiveGitMountSnapshot) (*os.Root, archiveManifest, error) {
	var a archiveManifest
	id, err := archiveID(sid, m)
	if err != nil {
		return nil, a, err
	}
	r, err := archiveDir(root, sid, m.MountKey, id, false)
	if err != nil {
		return nil, a, err
	}
	data, err := readArchiveFile(r, "manifest.json", false)
	if err != nil || utility.SHA256Hex(data) != id || json.Unmarshal(data, &a) != nil || !a.matches(sid, m) {
		r.Close()
		return nil, a, errors.New("archive manifest mismatch")
	}
	return r, a, nil
}

func (a archiveManifest) matches(sid string, m *corev1.ArchiveGitMountSnapshot) bool {
	empty := utility.SHA256Hex(nil)
	return a.Session == sid && a.Mount == m.MountKey && a.Origin == m.OriginRootPath && a.Target == m.CapturedTargetPath &&
		a.Main == m.MainBranch && a.MainHead == m.MainHeadCommit && a.Base == m.MergeBaseCommit &&
		a.State.Head == m.HeadCommit && a.State.Branch == m.WorktreeBranch && slices.Equal(a.State.Skipped, m.SkippedLargeFiles) &&
		(a.Dirty != "") == (m.PinnedWorktreeRef != "") && m.WasDirty == (a.Dirty != "") && m.IsWorktree == (a.Dir != a.Common) &&
		m.HasCommittedPatch == (a.Digests[0] != empty) && m.HasUncommittedPatch == (a.Digests[1] != empty || a.Digests[2] != empty)
}

func readArchivePatches(r *os.Root, a archiveManifest) (archivePatches, error) {
	var p archivePatches
	for i := range p {
		b, err := readArchiveFile(r, archiveNames[i], true)
		if err != nil {
			return p, err
		}
		if utility.SHA256Hex(b) != a.Digests[i] {
			return p, errors.New("archive patch checksum mismatch")
		}
		p[i] = string(b)
	}
	return p, nil
}

// ReadArchivePatches 校验后返回提交差异与 HEAD 至工作区的完整差异，不依赖原仓库。
func ReadArchivePatches(root, sessionID string, m *corev1.ArchiveGitMountSnapshot) (string, string, error) {
	r, a, err := openArchive(root, sessionID, m)
	if err != nil {
		return "", "", err
	}
	defer r.Close()
	p, err := readArchivePatches(r, a)
	if err != nil {
		return "", "", err
	}
	return p[0], p[1], nil
}

func (g archiveGit) verifyPins(m *corev1.ArchiveGitMountSnapshot, a archiveManifest) error {
	for ref, want := range map[string]string{m.PinnedHeadRef: a.State.Head, m.PinnedWorktreeRef: a.Dirty} {
		if ref == "" {
			continue
		}
		got, err := g.git("show-ref", "--verify", "--hash", ref)
		if err != nil || got != want {
			return errors.New("archive pin missing or changed")
		}
	}
	return nil
}

// VerifyArchiveMount 同时核验两层备份与现场。路径所有权、独占性和删除由调用方负责。
func VerifyArchiveMount(ctx context.Context, root, sessionID string, m *corev1.ArchiveGitMountSnapshot) error {
	return verifyArchiveMount(ctx, root, sessionID, m, false)
}

// VerifyArchiveMountDiscardSkipped 仅允许丢弃归档清单中内容未变的超限文件。
// 与 VerifyArchiveMount 一样，受 .gitignore 忽略的常规构建产物与依赖缓存予以豁免，
// 其余未跟踪新增文件、未提交源码改动及不可丢弃的嵌套仓/符号链接仍会阻止回收（design/0042 · BUG 0185 G6）。
func VerifyArchiveMountDiscardSkipped(ctx context.Context, root, sessionID string, m *corev1.ArchiveGitMountSnapshot) error {
	return verifyArchiveMount(ctx, root, sessionID, m, true)
}

func verifyArchiveMount(ctx context.Context, root, sessionID string, m *corev1.ArchiveGitMountSnapshot, discardSkipped bool) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	r, a, err := openArchive(root, sessionID, m)
	if err != nil {
		return err
	}
	defer r.Close()
	if !discardSkipped && len(a.State.Skipped) > 0 {
		return errors.New("archive contains skipped files")
	}
	if discardSkipped {
		for _, digest := range a.State.SkippedDigests {
			if isNonDiscardableSkipDigest(digest) {
				return errors.New("archive contains non-regular or nested repository entries")
			}
		}
	}
	if _, err = readArchivePatches(r, a); err != nil {
		return err
	}
	g := archiveGit{ctx: ctx, dir: a.Target}
	common, dir, err := g.layout()
	if err != nil || common != a.Common || dir != a.Dir {
		return errors.New("archive target changed")
	}
	o := archiveGit{ctx: ctx, dir: a.Origin}
	oc, od, err := o.layout()
	if err != nil || oc != common || od != oc {
		return errors.New("archive origin changed")
	}
	if err = g.verifyPins(m, a); err != nil {
		return err
	}
	s, err := g.state(dir)
	if err != nil {
		return err
	}
	if s.Head != a.State.Head || s.Branch != a.State.Branch || s.Index != a.State.Index || s.Work != a.State.Work {
		return errors.New("archive worktree or index changed")
	}
	if !slices.Equal(s.Skipped, a.State.Skipped) || !slices.Equal(s.SkippedDigests, a.State.SkippedDigests) {
		return errors.New("archive skipped files changed or lack fingerprints")
	}
	return g.verifyArchiveCoverage(s)
}

func removeArchiveFiles(root, sid, key, id string) error {
	r, err := archiveDir(root, sid, key, id, false)
	if err != nil {
		return err
	}
	for _, name := range archiveNames {
		if err = r.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			r.Close()
			return err
		}
	}
	r.Close()
	base, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer base.Close()
	if err = base.Remove(filepath.Join(sid, key, id)); err != nil {
		return err
	}
	_ = base.Remove(filepath.Join(sid, key))
	_ = base.Remove(sid)
	return nil
}

// DeleteArchiveMount 仅清理指定代次，不解引用符号 Ref，不操作分支或工作树。
// 对未生成快照或已清空引用的挂载保持幂等无操作。
func DeleteArchiveMount(ctx context.Context, root, sessionID string, m *corev1.ArchiveGitMountSnapshot) error {
	if m != nil && strings.TrimSpace(m.PinnedHeadRef) == "" && strings.TrimSpace(m.PinnedWorktreeRef) == "" {
		return nil
	}
	id, err := archiveID(sessionID, m)
	if err != nil {
		return err
	}
	r, a, err := openArchive(root, sessionID, m)
	if errors.Is(err, os.ErrNotExist) {
		// 整个补丁目录被外部移除时仍须摘掉本代次的保护引用。
		a.Origin = m.OriginRootPath
	} else if err != nil {
		return err
	} else {
		r.Close()
	}
	g := archiveGit{ctx: ctx, dir: a.Origin}
	if _, err = os.Stat(a.Origin); !errors.Is(err, os.ErrNotExist) {
		common, dir, err := g.layout()
		if err != nil || (a.Common != "" && common != a.Common) || dir != common {
			return errors.New("archive origin changed")
		}
		commands := "delete " + m.PinnedHeadRef + "\n"
		if m.PinnedWorktreeRef != "" {
			commands += "delete " + m.PinnedWorktreeRef + "\n"
		}
		if _, err = g.run(commands, "update-ref", "--no-deref", "--stdin"); err != nil {
			return err
		}
	}
	if r == nil {
		return nil
	}
	return removeArchiveFiles(root, sessionID, m.MountKey, id)
}
