//go:build windows

package external

import (
	"errors"
	"os"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"golang.org/x/sys/windows"
)

// ==============================
// Windows 平台重解析点（NTFS Junction）校验与活跃占用错误识别
// ==============================

// inspectIsolationLinkNoFollow 使用 os.Lstat 叠加 Windows GetFileAttributes 严格识别符号链接及
// 免提权 NTFS Directory Junction（IO_REPARSE_TAG_MOUNT_POINT）等重解析点，绝不追随目标。
//
// Go 1.23+ 在 Windows 下 os.Lstat 对 NTFS Junction 不再置位 os.ModeSymlink（置 os.ModeIrregular），
// 仅检查 ModeSymlink 会漏放目录联接；此处强制校验 FILE_ATTRIBUTE_REPARSE_POINT（incidents/0007、BUG 0205）。
func inspectIsolationLinkNoFollow(path string) (os.FileInfo, bool, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, false, err
	}
	if st.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
		return st, true, nil
	}
	longPath := utility.EnsureWindowsLongPath(path)
	ptr, err := windows.UTF16PtrFromString(longPath)
	if err != nil {
		return st, false, err
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		if utility.IsWindowsNotExist(err) {
			return nil, false, os.ErrNotExist
		}
		return st, false, err
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return st, true, nil
	}
	return st, false, nil
}

// isIsolationBusyRemoveError 判断 Windows 下 os.Remove 失败是否属于活跃进程持柄、共享锁、POSIX 挂起删除或并发目录占用。
func isIsolationBusyRemoveError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
		errors.Is(err, windows.ERROR_SHARING_VIOLATION) ||
		errors.Is(err, windows.ERROR_LOCK_VIOLATION) ||
		errors.Is(err, windows.ERROR_DIR_NOT_EMPTY) ||
		errors.Is(err, windows.ERROR_DELETE_PENDING) ||
		errors.Is(err, windows.ERROR_BUSY) ||
		errors.Is(err, windows.ERROR_USER_MAPPED_FILE) ||
		errors.Is(err, os.ErrPermission)
}
