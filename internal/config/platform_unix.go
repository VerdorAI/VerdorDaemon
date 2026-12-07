//go:build unix

package config

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// Unix 平台文件锁与属主校验实现
// ==============================

// tryFlockExclusive 尝试以非阻塞排他方式获取底层文件描述符的 flock(2) 锁。
func tryFlockExclusive(f *os.File, lockPath string) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return fmt.Errorf("%w: %s", contracts.ErrDaemonLocked, lockPath)
		}
		return fmt.Errorf("flock %s: %w", lockPath, err)
	}
	return nil
}

// lockFileExclusive 以阻塞排他方式获取底层文件描述符的 flock(2) 锁。
func lockFileExclusive(f *os.File, lockPath string) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("acquire config flock %s: %w", lockPath, err)
	}
	return nil
}

// unlockFile 释放底层文件描述符上的 flock(2) 锁。
func unlockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

// checkOwnership 验证受管路径是否归当前有效用户所有。
func checkOwnership(path string, info os.FileInfo) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	euid := os.Geteuid()
	if euid != 0 && int(st.Uid) != euid {
		return fmt.Errorf("%w: path %s is owned by uid %d, expected current euid %d",
			contracts.ErrConfigInvalid, path, st.Uid, euid)
	}
	return nil
}
