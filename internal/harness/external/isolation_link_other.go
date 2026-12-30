//go:build !windows

package external

import (
	"errors"
	"os"
	"syscall"
)

// ==============================
// 非 Windows 平台符号链接校验与目录占用错误识别
// ==============================

// inspectIsolationLinkNoFollow 在 POSIX 平台通过单层 os.Lstat 识别符号链接，绝不追随目标。
func inspectIsolationLinkNoFollow(path string) (os.FileInfo, bool, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, false, err
	}
	return st, st.Mode()&os.ModeSymlink != 0, nil
}

// isIsolationBusyRemoveError 判断 POSIX 下删除失败是否属于资源忙/目录非空/权限拒绝类占用错误。
func isIsolationBusyRemoveError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.EBUSY) ||
		errors.Is(err, syscall.ENOTEMPTY) ||
		errors.Is(err, os.ErrPermission)
}
