//go:build !windows

package skills

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有 Unix Skill 软链投射、原子替换与单层安全摘除原语
// ==============================

// createSkillLink 在 linkPath 处创建指向 targetPath 的符号链接。
// 若 linkPath 已存在非符号链接（真实文件或目录），坚决拒绝覆盖并返回错误。
func createSkillLink(linkPath, targetPath string) error {
	if info, err := os.Lstat(linkPath); err == nil {
		if info.Mode()&os.ModeSymlink == 0 {
			return fmt.Errorf("%w: refusal to overwrite non-symlink skill path %q", contracts.ErrPreconditionFailed, linkPath)
		}
		return fmt.Errorf("%w: skill link %q already exists", contracts.ErrAlreadyExists, linkPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat skill link %q: %w", linkPath, err)
	}

	if err := os.Symlink(targetPath, linkPath); err != nil {
		return fmt.Errorf("create skill symlink %q -> %q: %w", linkPath, targetPath, err)
	}
	return nil
}

// replaceSkillLink 通过同目录临时兄弟软链 + os.Rename 执行零空窗原子替换。
// 若 linkPath 已存在且非符号链接，坚决拒绝覆盖并返回错误。
func replaceSkillLink(linkPath, newTargetPath string) error {
	if info, err := os.Lstat(linkPath); err == nil {
		if info.Mode()&os.ModeSymlink == 0 {
			return fmt.Errorf("%w: refusal to replace non-symlink skill path %q", contracts.ErrPreconditionFailed, linkPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat skill link %q before replace: %w", linkPath, err)
	}

	dir := filepath.Dir(linkPath)
	base := filepath.Base(linkPath)
	tmpPath := filepath.Join(dir, fmt.Sprintf(".tmp-skill-%s-%s", base, utility.TempHexSuffix(6)))

	if err := os.Symlink(newTargetPath, tmpPath); err != nil {
		return fmt.Errorf("create temp skill symlink %q -> %q: %w", tmpPath, newTargetPath, err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := os.Rename(tmpPath, linkPath); err != nil {
		return fmt.Errorf("atomic rename skill symlink %q -> %q: %w", tmpPath, linkPath, err)
	}
	cleanup = false
	return nil
}

// removeSkillLinkSafe 严格通过 os.Lstat 确认 linkPath 为符号链接后执行单层 os.Remove，
// 严禁 os.RemoveAll 或追随删除源 Skill 目录。
func removeSkillLinkSafe(linkPath string) error {
	info, err := os.Lstat(linkPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("lstat skill link %q before remove: %w", linkPath, err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return fmt.Errorf("%w: refusal to remove non-symlink skill path %q", contracts.ErrPreconditionFailed, linkPath)
	}
	if err := os.Remove(linkPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove skill symlink %q: %w", linkPath, err)
	}
	return nil
}

// inspectSkillLink 检查 path 是否为符号链接并返回其当前指向目标；路径不存在时返回 ("", false, nil)。
func inspectSkillLink(linkPath string) (target string, isLink bool, err error) {
	info, statErr := os.Lstat(linkPath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, statErr
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return "", false, nil
	}
	dest, readErr := os.Readlink(linkPath)
	if readErr != nil {
		return "", true, nil
	}
	return dest, true, nil
}

// inspectDirNoLink 使用 os.Lstat 检查路径是否存在、是否为真实目录以及是否为符号链接（绝不追随软链）。
func inspectDirNoLink(p string) (exists bool, isDir bool, isLink bool, err error) {
	info, statErr := os.Lstat(p)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return false, false, false, nil
		}
		return false, false, false, statErr
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return true, false, true, nil
	}
	return true, info.IsDir(), false, nil
}
