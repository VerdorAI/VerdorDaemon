//go:build !windows

package project

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 Unix 实体临时克隆安全删除与跨盘检测原语
// ==============================

// isReparsePoint 在 Unix 平台等价于检查路径是否为符号链接；路径不存在时返回 (false, nil)。
func isReparsePoint(path string) (bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return info.Mode()&os.ModeSymlink != 0, nil
}

// isCrossDeviceRenameError 判断 os.Rename 错误是否为跨文件系统（EXDEV）。
func isCrossDeviceRenameError(err error) bool {
	return errors.Is(err, syscall.EXDEV)
}

// removeTempCloneDirPlatform 安全递归删除 Unix 平台上的实体临时克隆或受管临时目录，
// 绝不追随内部符号链接（遇符号链接仅单层 os.Remove），并自动放宽只读权限以清理 .git/objects/pack。
func removeTempCloneDirPlatform(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("lstat temp dir %q before remove: %w", dir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: refusal to recursively remove symlink %q", contracts.ErrPreconditionFailed, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: refusal to recursively remove non-directory %q", contracts.ErrPreconditionFailed, dir)
	}
	return removeDirTreeNoFollowUnix(dir)
}

func removeDirTreeNoFollowUnix(cur string) error {
	info, err := os.Lstat(cur)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("lstat dir %q: %w", cur, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		if rmErr := os.Remove(cur); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("remove symlink %q: %w", cur, rmErr)
		}
		return nil
	}
	if !info.IsDir() {
		return removeFileForcePermUnix(cur)
	}

	// 若目录本身缺少所有者读写执行位（如只读 Git 对象目录），先补齐权限再列举和清理。
	if info.Mode().Perm()&0o700 != 0o700 {
		_ = os.Chmod(cur, info.Mode().Perm()|0o700)
	}

	entries, err := os.ReadDir(cur)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read dir %q: %w", cur, err)
	}

	for _, entry := range entries {
		child := filepath.Join(cur, entry.Name())
		linfo, lerr := os.Lstat(child)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("lstat child %q: %w", child, lerr)
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			if rmErr := os.Remove(child); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("remove inner symlink %q: %w", child, rmErr)
			}
			continue
		}
		if linfo.IsDir() {
			if err := removeDirTreeNoFollowUnix(child); err != nil {
				return err
			}
			continue
		}
		if err := removeFileForcePermUnix(child); err != nil {
			return err
		}
	}

	if err := os.Remove(cur); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove dir %q: %w", cur, err)
	}
	return nil
}

func removeFileForcePermUnix(path string) error {
	if err := os.Remove(path); err == nil || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	_ = os.Chmod(path, 0o600)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove file %q: %w", path, err)
	}
	return nil
}
