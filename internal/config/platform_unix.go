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

// isSymlinkOrReparsePoint 在 Unix 平台判定目标文件信息是否为符号链接。
func isSymlinkOrReparsePoint(_ string, info os.FileInfo) bool {
	return info.Mode()&os.ModeSymlink != 0
}

// checkPrivateDirPerm 在 Unix 平台核验私有目录不开放任何组或其他用户访问位（应为 0700）。
func checkPrivateDirPerm(dir string, info os.FileInfo) error {
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%w: directory %s has overly permissive mode %04o (must not allow group/other access)",
			contracts.ErrConfigInvalid, dir, info.Mode().Perm())
	}
	return nil
}

// checkSensitiveFilePerm 在 Unix 平台核验敏感文件不开放任何组或其他用户访问位（应为 0600）。
func checkSensitiveFilePerm(path string, info os.FileInfo) error {
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%w: sensitive file %s has overly permissive mode %04o (expected 0600)",
			contracts.ErrConfigInvalid, path, info.Mode().Perm())
	}
	return nil
}

// hardenPrivateDir 在 Unix 平台将新建私有目录显式收紧为 0700，防止受进程 umask 影响。
func hardenPrivateDir(dir string) error {
	return os.Chmod(dir, privateDirPerm)
}

// hardenSensitiveFile 在 Unix 平台为空操作（WriteFileAtomically 已在 rename 前完成 0600 chmod）。
func hardenSensitiveFile(_ string) error {
	return nil
}
