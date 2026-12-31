//go:build windows

package project

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"golang.org/x/sys/windows"
)

// ==============================
// 私有 Windows 实体临时克隆安全删除、只读属性清理与跨盘检测原语
// ==============================

// windowsTempCloneRemoveBackoffs 定义 Windows 删除临时克隆目录遇到短暂句柄占用时的 3 次指数退避（总计 1.35s <= 1.5s）。
var windowsTempCloneRemoveBackoffs = []time.Duration{
	150 * time.Millisecond,
	400 * time.Millisecond,
	800 * time.Millisecond,
}

// isReparsePoint 检查 Windows 路径是否携带 FILE_ATTRIBUTE_REPARSE_POINT（含 NTFS Junction 与目录/文件 Symlink）；
// 路径不存在时返回 (false, nil)。
func isReparsePoint(path string) (bool, error) {
	longPath := EnsureWindowsLongPath(path)
	ptr, err := windows.UTF16PtrFromString(longPath)
	if err != nil {
		return false, err
	}
	attrs, attrErr := windows.GetFileAttributes(ptr)
	if attrErr != nil {
		if utility.IsWindowsNotExist(attrErr) {
			return false, nil
		}
		return false, attrErr
	}
	return attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0, nil
}

// isCrossDeviceRenameError 判断 Windows 下 os.Rename 失败是否为跨卷搬迁（ERROR_NOT_SAME_DEVICE）。
func isCrossDeviceRenameError(err error) bool {
	return errors.Is(err, windows.ERROR_NOT_SAME_DEVICE)
}

// removeTempCloneDirPlatform 安全递归删除 Windows 平台上的实体临时克隆或受管临时目录：
// 1. 绝不追随内部符号链接或 NTFS 重解析点（遇重解析点仅单层摘除）；
// 2. 删除前清除 .git/objects/pack 等文件的只读属性并补齐 0o600 权限；
// 3. 遇短暂句柄共享冲突时执行 3 次指数退避（150ms -> 400ms -> 800ms，总计 <= 1.5s）。
func removeTempCloneDirPlatform(dir string) error {
	reparse, rpErr := isReparsePoint(dir)
	if rpErr != nil {
		return fmt.Errorf("inspect reparse point %q before remove: %w", dir, rpErr)
	}
	if reparse {
		return fmt.Errorf("%w: refusal to recursively remove reparse point %q", contracts.ErrPreconditionFailed, dir)
	}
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

	var lastErr error
	for attempt := 0; attempt <= len(windowsTempCloneRemoveBackoffs); attempt++ {
		lastErr = removeDirTreeNoFollowWindows(dir)
		if lastErr == nil {
			return nil
		}
		if !isWindowsTransientRemoveErr(lastErr) || attempt == len(windowsTempCloneRemoveBackoffs) {
			return lastErr
		}
		time.Sleep(windowsTempCloneRemoveBackoffs[attempt])
	}
	return lastErr
}

func removeDirTreeNoFollowWindows(cur string) error {
	reparse, rpErr := isReparsePoint(cur)
	if rpErr != nil {
		return fmt.Errorf("inspect reparse point %q: %w", cur, rpErr)
	}
	if reparse {
		return removeMountLinkSafe(cur)
	}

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
		return removeFileForcePermWindows(cur)
	}

	clearWindowsReadOnlyAttr(cur)
	entries, err := os.ReadDir(cur)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read dir %q: %w", cur, err)
	}

	for _, entry := range entries {
		child := filepath.Join(cur, entry.Name())
		childReparse, childRPErr := isReparsePoint(child)
		if childRPErr != nil {
			return fmt.Errorf("inspect child reparse point %q: %w", child, childRPErr)
		}
		if childReparse {
			if err := removeMountLinkSafe(child); err != nil {
				return err
			}
			continue
		}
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
			if err := removeDirTreeNoFollowWindows(child); err != nil {
				return err
			}
			continue
		}
		if err := removeFileForcePermWindows(child); err != nil {
			return err
		}
	}

	clearWindowsReadOnlyAttr(cur)
	if err := os.Remove(cur); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove dir %q: %w", cur, err)
	}
	return nil
}

func removeFileForcePermWindows(path string) error {
	clearWindowsReadOnlyAttr(path)
	_ = os.Chmod(path, 0o600)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove file %q: %w", path, err)
	}
	return nil
}

func clearWindowsReadOnlyAttr(path string) {
	longPath := EnsureWindowsLongPath(path)
	ptr, err := windows.UTF16PtrFromString(longPath)
	if err != nil {
		return
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		return
	}
	if attrs&windows.FILE_ATTRIBUTE_READONLY != 0 {
		_ = windows.SetFileAttributes(ptr, attrs&^windows.FILE_ATTRIBUTE_READONLY)
	}
}

func isWindowsTransientRemoveErr(err error) bool {
	return errors.Is(err, windows.ERROR_SHARING_VIOLATION) ||
		errors.Is(err, windows.ERROR_LOCK_VIOLATION) ||
		errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
		errors.Is(err, windows.ERROR_DIR_NOT_EMPTY)
}
