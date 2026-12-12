package workspace

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
)

// 超限文件仅流式计算指纹，不写入对象库或补丁。同名同大小替换也不能沿用旧授权。
func skippedFingerprint(ctx context.Context, root *os.Root, name string, before os.FileInfo) (string, error) {
	f, err := root.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !os.SameFile(before, info) || !info.Mode().IsRegular() {
		return "", errors.New("archive skipped file replaced")
	}
	h := sha256.New()
	buf := make([]byte, 128<<10)
	for {
		if err = ctx.Err(); err != nil {
			return "", err
		}
		n, e := f.Read(buf)
		h.Write(buf[:n])
		if e == io.EOF {
			break
		}
		if e != nil {
			return "", e
		}
	}
	after, err := root.Lstat(name)
	if err != nil {
		return "", err
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || before.Mode() != after.Mode() || !before.ModTime().Equal(after.ModTime()) {
		return "", errors.New("archive skipped file changed while hashing")
	}
	return fmt.Sprintf("%o:%d:%x", after.Mode(), after.Size(), h.Sum(nil)), nil
}

// 以实际目录为准，不依赖 git status 或 ignore 规则。未覆盖文件、不可读目录和
// 嵌套仓库均阻止回收；不跟随软链，只豁免顶层 Git 自身的元数据。
func (g archiveGit) verifyArchiveCoverage(s archiveState) error {
	out, err := g.git("ls-tree", "-r", "--name-only", "-z", s.Work)
	if err != nil {
		return err
	}
	covered := make(map[string]bool)
	for name := range strings.SplitSeq(out, "\x00") {
		if name != "" {
			covered[name] = true
		}
	}
	for _, name := range s.Skipped {
		covered[name] = true
	}
	root, err := os.OpenRoot(g.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	err = fs.WalkDir(root.FS(), ".", func(name string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := g.ctx.Err(); err != nil {
			return err
		}
		if name == ".git" {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !covered[name] {
			return fmt.Errorf("file not covered by archive: %q", name)
		}
		delete(covered, name)
		return nil
	})
	if err != nil {
		return err
	}
	if len(covered) != 0 {
		return errors.New("archive files missing or changed type")
	}
	return g.ctx.Err()
}
