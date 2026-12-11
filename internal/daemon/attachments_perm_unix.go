//go:build unix

package daemon

import (
	"fmt"
	"os"
)

// ==============================
// Unix 平台回合附件私有目录创建与 0700 权限收紧
// ==============================

func ensurePrivateDirNoSymlink(dir string) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refuse symlink attachment dir %q", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("attachment dir %q is not a directory", dir)
		}
		return os.Chmod(dir, 0o700)
	}
	if !os.IsNotExist(err) {
		return err
	}
	if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
		return mkErr
	}
	return os.Chmod(dir, 0o700)
}
