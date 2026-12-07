//go:build windows

package config

import (
	"errors"
	"fmt"
	"os"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"golang.org/x/sys/windows"
)

// ==============================
// Windows 平台文件锁与属主校验实现
// ==============================

// tryFlockExclusive 尝试以非阻塞排他方式通过 LockFileEx 获取宿主机实例锁。
func tryFlockExclusive(f *os.File, lockPath string) error {
	var ol windows.Overlapped
	flags := uint32(windows.LOCKFILE_EXCLUSIVE_LOCK | windows.LOCKFILE_FAIL_IMMEDIATELY)
	if err := windows.LockFileEx(windows.Handle(f.Fd()), flags, 0, 1, 0, &ol); err != nil {
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return fmt.Errorf("%w: %s", contracts.ErrDaemonLocked, lockPath)
		}
		return fmt.Errorf("lockfile %s: %w", lockPath, err)
	}
	return nil
}

// lockFileExclusive 以阻塞排他方式通过 LockFileEx 锁定配置文件。
func lockFileExclusive(f *os.File, lockPath string) error {
	var ol windows.Overlapped
	if err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &ol); err != nil {
		return fmt.Errorf("acquire config lockfile %s: %w", lockPath, err)
	}
	return nil
}

// unlockFile 释放通过 LockFileEx 获取的文件区域锁。
func unlockFile(f *os.File) error {
	var ol windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &ol)
}

// checkOwnership 在 Windows 下跳过 POSIX uid 属主比对。
func checkOwnership(_ string, _ os.FileInfo) error {
	return nil
}
