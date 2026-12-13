//go:build windows

package utility

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

// IsWindowsNotExist 识别 Windows 文件、目录不存在以及包装后的 os.ErrNotExist。
func IsWindowsNotExist(err error) bool {
	return errors.Is(err, windows.ERROR_FILE_NOT_FOUND) ||
		errors.Is(err, windows.ERROR_PATH_NOT_FOUND) ||
		errors.Is(err, os.ErrNotExist)
}

// SetReparsePointOnPath 不跟随链接，向已有目录写入 BuildMountPointReparseBuffer 的结果。
// 目录创建、替换决策和失败清理由调用方负责。
func SetReparsePointOnPath(linkPtr *uint16, buf []byte) error {
	if len(buf) == 0 || len(buf) > maxReparseDataBufferBytes {
		return fmt.Errorf("invalid reparse buffer length: %d", len(buf))
	}
	handle, err := windows.CreateFile(
		linkPtr,
		windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return fmt.Errorf("open reparse point handle: %w", err)
	}
	defer func() { _ = windows.CloseHandle(handle) }()

	var bytesReturned uint32
	if err := windows.DeviceIoControl(handle, windows.FSCTL_SET_REPARSE_POINT,
		&buf[0], uint32(len(buf)), nil, 0, &bytesReturned, nil); err != nil {
		return fmt.Errorf("DeviceIoControl(FSCTL_SET_REPARSE_POINT): %w", err)
	}
	return nil
}

// CreateWindowsSymlink 使用扩展长路径尝试 Junction 的符号链接回退，不删除或复制目录。
func CreateWindowsSymlink(linkPath, targetPath string) error {
	return os.Symlink(EnsureWindowsLongPath(targetPath), EnsureWindowsLongPath(linkPath))
}
