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

// 以实际目录为准核验归档覆盖度：通过 `git ls-files --others --ignored --exclude-standard --directory -z`
// 豁免被 .gitignore 明确忽略的常规构建产物与依赖缓存（如 node_modules/、dist/、target/、.DS_Store），
// 同时继续严格拦阻未被 .gitignore 忽略的未跟踪新文件、已变动源码、不可读目录以及未获确认丢弃的跳过大文件/嵌套仓库；
// 不跟随软链，豁免顶层 Git 自身的元数据（design/0042 §3.2 · BUG 0185 G6）。
func (g archiveGit) verifyArchiveCoverage(s archiveState) error {
	out, err := g.git("ls-tree", "-r", "--name-only", "-z", s.Work)
	if err != nil {
		return err
	}
	covered := make(map[string]bool)
	coveredDirs := make(map[string]bool)
	markCovered := func(name string) {
		if name == "" {
			return
		}
		covered[name] = true
		for idx := strings.LastIndexByte(name, '/'); idx > 0; idx = strings.LastIndexByte(name[:idx], '/') {
			coveredDirs[name[:idx]] = true
		}
	}
	for name := range strings.SplitSeq(out, "\x00") {
		markCovered(name)
	}
	for _, name := range s.Skipped {
		markCovered(name)
	}

	ignoredOut, err := g.git("ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z")
	if err != nil {
		return err
	}
	ignoredDirs := make(map[string]bool)
	ignoredFiles := make(map[string]bool)
	for entry := range strings.SplitSeq(ignoredOut, "\x00") {
		if entry == "" {
			continue
		}
		if dir, isDir := strings.CutSuffix(entry, "/"); isDir {
			ignoredDirs[dir] = true
		} else {
			ignoredFiles[entry] = true
		}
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
		if name == "." {
			return nil
		}
		if name == ".git" {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			// 被 .gitignore 整体忽略且不含任何已追踪/已归档文件的目录（如 node_modules/、dist/、target/）直接跳过。
			if ignoredDirs[name] && !coveredDirs[name] {
				return fs.SkipDir
			}
			return nil
		}
		if covered[name] {
			delete(covered, name)
			return nil
		}
		if ignoredFiles[name] {
			return nil
		}
		return fmt.Errorf("file not covered by archive: %q", name)
	})
	if err != nil {
		return err
	}
	if len(covered) != 0 {
		return errors.New("archive files missing or changed type")
	}
	return g.ctx.Err()
}
