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
		if pair[0] == pair[1] {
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

func saveArchive(g archiveGit, root, sid string, m *corev1.ArchiveGitMountSnapshot, a archiveManifest, p archivePatches) (err error) {
	a.Nonce = rand.Text()
	a.Session = sid
	a.Mount = m.MountKey
	for i, diff := range p {
		a.Digests[i] = utility.SHA256Hex([]byte(diff))
	}
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	id := utility.SHA256Hex(data)
	r, err := archiveDir(root, sid, m.MountKey, id, true)
	if err != nil {
		return err
	}
	defer func() {
		r.Close()
		if err != nil {
			_ = removeArchiveFiles(root, sid, m.MountKey, id)
		}
	}()
	for i, name := range archiveNames {
		b := data
		if i < len(p) {
			var z bytes.Buffer
			w := gzip.NewWriter(&z)
			if _, err = w.Write([]byte(p[i])); err != nil {
				return err
			}
			if err = w.Close(); err != nil {
				return err
			}
			b = z.Bytes()
			m.PatchBundleBytes += uint64(len(b))
		}
		f, err := r.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, err = f.Write(b)
		if err == nil {
			err = f.Sync()
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	prefix := archivePrefix(sid, m.MountKey) + id + "/"
	m.PinnedHeadRef = prefix + "head"
	m.HasCommittedPatch = p[0] != ""
	m.HasUncommittedPatch = p[1] != "" || p[2] != ""
	commands := "create " + m.PinnedHeadRef + " " + m.HeadCommit + "\n"
	if a.Dirty != "" {
		m.PinnedWorktreeRef = prefix + "worktree"
		commands += "create " + m.PinnedWorktreeRef + " " + a.Dirty + "\n"
	}
	_, err = g.run(commands, "update-ref", "--no-deref", "--stdin")
	return err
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
// 与 VerifyArchiveMount 一样，忽略规则不代表丢弃授权，未备份的忽略文件会阻止回收。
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
func DeleteArchiveMount(ctx context.Context, root, sessionID string, m *corev1.ArchiveGitMountSnapshot) error {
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
