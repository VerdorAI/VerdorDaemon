//go:build !windows

package project

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 Unix 软链挂载、原子热切与安全摘除原语
// ==============================

// createMountLink 在 linkPath 处创建指向 targetPath 的符号链接。
// 若 linkPath 已存在真实目录或文件，则拒绝覆盖并返回错误。
func createMountLink(linkPath, targetPath string) error {
	if info, err := os.Lstat(linkPath); err == nil {
		if info.Mode()&os.ModeSymlink == 0 {
			return fmt.Errorf("%w: refusal to overwrite non-symlink path %q", contracts.ErrPreconditionFailed, linkPath)
		}
		return fmt.Errorf("%w: mount link %q already exists", contracts.ErrAlreadyExists, linkPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat mount link %q: %w", linkPath, err)
	}

	if err := os.Symlink(targetPath, linkPath); err != nil {
		return fmt.Errorf("create symlink %q -> %q: %w", linkPath, targetPath, err)
	}
	return nil
}

// atomicReplaceMountLink 通过同目录临时兄弟软链 + os.Rename 执行零空窗原子热切。
// 若目标路径已存在且非符号链接，函数坚决拒绝覆盖并返回错误；任何失败均自动清理临时软链。
func atomicReplaceMountLink(linkPath, newTargetPath string) error {
	if info, err := os.Lstat(linkPath); err == nil {
		if info.Mode()&os.ModeSymlink == 0 {
			return fmt.Errorf("%w: refusal to atomically replace non-symlink path %q", contracts.ErrPreconditionFailed, linkPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat mount link %q before replace: %w", linkPath, err)
	}

	dir := filepath.Dir(linkPath)
	alias := filepath.Base(linkPath)
	tmpPath := filepath.Join(dir, fmt.Sprintf(".tmp-%s-%s", alias, randomHexSuffix(6)))

	if err := os.Symlink(newTargetPath, tmpPath); err != nil {
		return fmt.Errorf("create temp symlink %q -> %q: %w", tmpPath, newTargetPath, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := os.Rename(tmpPath, linkPath); err != nil {
		return fmt.Errorf("atomic rename symlink %q -> %q: %w", tmpPath, linkPath, err)
	}
	cleanup = false
	return nil
}

// removeMountLinkSafe 在确认 linkPath 为符号链接后单层摘除，绝不追随或删除用户真实目录。
// 当路径不存在时安全返回 nil；若遇真实目录或普通文件则拒绝删除并返回错误。
func removeMountLinkSafe(linkPath string) error {
	info, err := os.Lstat(linkPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("lstat mount link %q before remove: %w", linkPath, err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return fmt.Errorf("%w: refusal to remove non-symlink path %q", contracts.ErrPreconditionFailed, linkPath)
	}
	if err := os.Remove(linkPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove symlink %q: %w", linkPath, err)
	}
	return nil
}

// isMountLink 检查 path 是否为符号链接；路径不存在时返回 (false, nil)。
func isMountLink(path string) (bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return info.Mode()&os.ModeSymlink != 0, nil
}

func randomHexSuffix(numBytes int) string {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", os.Getpid())
	}
	return hex.EncodeToString(buf)
}
