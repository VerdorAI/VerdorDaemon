//go:build windows

package skills

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unsafe"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"golang.org/x/sys/windows"
)

// ==============================
// 私有 Windows NTFS Directory Junction 与重解析点原语
// ==============================

const (
	fsctlSetReparsePoint = 0x000900A4 // FSCTL_SET_REPARSE_POINT：原地写入或覆盖重解析点缓冲区
)

// createSkillLink 在 linkPath 创建指向 targetPath 的免提权 NTFS Directory Junction。
// 若目标位于非 NTFS 分区或 UNC 网络路径导致 Junction 失败，清理空目录后降级检测开发者模式 os.Symlink，
// 绝不静默拷贝源 Skill 目录。
func createSkillLink(linkPath, targetPath string) error {
	longLink := ensureWindowsLongPath(linkPath)
	linkPtr, err := windows.UTF16PtrFromString(longLink)
	if err != nil {
		return fmt.Errorf("encode windows skill link path %q: %w", linkPath, err)
	}

	if attrs, attrErr := windows.GetFileAttributes(linkPtr); attrErr == nil {
		if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
			return fmt.Errorf("%w: refusal to overwrite non-reparse skill path %q", contracts.ErrPreconditionFailed, linkPath)
		}
		return fmt.Errorf("%w: skill reparse point %q already exists", contracts.ErrAlreadyExists, linkPath)
	} else if !isWindowsNotExist(attrErr) {
		return fmt.Errorf("stat windows skill link path %q: %w", linkPath, attrErr)
	}

	if isWindowsUNCPath(targetPath) {
		return createWindowsSymlinkFallback(linkPath, targetPath, fmt.Errorf("NTFS directory junction does not support UNC target %q", targetPath))
	}

	reparseBuf, err := buildMountPointReparseBuffer(targetPath)
	if err != nil {
		return err
	}

	if err := windows.CreateDirectory(linkPtr, nil); err != nil {
		return fmt.Errorf("create skill junction placeholder directory %q: %w", linkPath, err)
	}

	if err := setReparsePointOnPath(linkPtr, reparseBuf); err != nil {
		_ = windows.RemoveDirectory(linkPtr)
		return createWindowsSymlinkFallback(linkPath, targetPath, err)
	}
	return nil
}

// replaceSkillLink 优先使用 FSCTL_SET_REPARSE_POINT 原地改写既有 Junction；
// 需降级重建时严格遵循「先在同目录探测临时链接再摘除旧链接」，确保失败时 100% 保留原有链接。
func replaceSkillLink(linkPath, newTargetPath string) error {
	longLink := ensureWindowsLongPath(linkPath)
	linkPtr, err := windows.UTF16PtrFromString(longLink)
	if err != nil {
		return fmt.Errorf("encode windows skill link path %q: %w", linkPath, err)
	}

	attrs, attrErr := windows.GetFileAttributes(linkPtr)
	if attrErr != nil {
		if isWindowsNotExist(attrErr) {
			return createSkillLink(linkPath, newTargetPath)
		}
		return fmt.Errorf("stat windows skill link path %q before replace: %w", linkPath, attrErr)
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return fmt.Errorf("%w: refusal to replace non-reparse skill path %q", contracts.ErrPreconditionFailed, linkPath)
	}

	if !isWindowsUNCPath(newTargetPath) {
		reparseBuf, err := buildMountPointReparseBuffer(newTargetPath)
		if err != nil {
			return err
		}
		if err := setReparsePointOnPath(linkPtr, reparseBuf); err == nil {
			return nil
		}
	}

	// 降级重建前先在同目录探测创建权限，严禁先删后建导致失败丢旧链接（incidents/0003）。
	probePath := filepath.Join(filepath.Dir(linkPath), fmt.Sprintf(".tmp-skill-probe-%s", randomHexSuffix(6)))
	if probeErr := createSkillLink(probePath, newTargetPath); probeErr != nil {
		return fmt.Errorf("replace skill link %q aborted (original link preserved): %w", linkPath, probeErr)
	}
	_ = removeSkillLinkSafe(probePath)

	if err := removeSkillLinkSafe(linkPath); err != nil {
		return fmt.Errorf("remove existing skill reparse point %q before recreate: %w", linkPath, err)
	}
	return createSkillLink(linkPath, newTargetPath)
}

// removeSkillLinkSafe 在确认具备 FILE_ATTRIBUTE_REPARSE_POINT 后仅执行单层 RemoveDirectoryW / DeleteFileW，
// 严禁追随删除源 Skill 目录；遇到真实目录或普通文件时坚决拒绝。
func removeSkillLinkSafe(linkPath string) error {
	longLink := ensureWindowsLongPath(linkPath)
	linkPtr, err := windows.UTF16PtrFromString(longLink)
	if err != nil {
		return fmt.Errorf("encode windows skill link path %q: %w", linkPath, err)
	}

	attrs, attrErr := windows.GetFileAttributes(linkPtr)
	if attrErr != nil {
		if isWindowsNotExist(attrErr) {
			return nil
		}
		return fmt.Errorf("stat windows skill link path %q before remove: %w", linkPath, attrErr)
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return fmt.Errorf("%w: refusal to remove non-reparse skill path %q", contracts.ErrPreconditionFailed, linkPath)
	}

	if attrs&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		if err := windows.RemoveDirectory(linkPtr); err != nil && !isWindowsNotExist(err) {
			return fmt.Errorf("remove windows skill reparse directory %q: %w", linkPath, err)
		}
		return nil
	}
	if err := windows.DeleteFile(linkPtr); err != nil && !isWindowsNotExist(err) {
		return fmt.Errorf("remove windows skill reparse file %q: %w", linkPath, err)
	}
	return nil
}

// inspectSkillLink 检查 path 是否为 Windows 重解析点并尽力读取其指向目标。
func inspectSkillLink(linkPath string) (target string, isLink bool, err error) {
	longPath := ensureWindowsLongPath(linkPath)
	ptr, err := windows.UTF16PtrFromString(longPath)
	if err != nil {
		return "", false, err
	}
	attrs, attrErr := windows.GetFileAttributes(ptr)
	if attrErr != nil {
		if isWindowsNotExist(attrErr) {
			return "", false, nil
		}
		return "", false, attrErr
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return "", false, nil
	}
	dest, readErr := os.Readlink(linkPath)
	if readErr != nil {
		return "", true, nil
	}
	return stripWindowsExtendedPrefix(dest), true, nil
}

// inspectDirNoLink 使用 GetFileAttributes 检查路径是否存在、是否为真实目录以及是否为重解析点/软链（绝不追随）。
func inspectDirNoLink(p string) (exists bool, isDir bool, isLink bool, err error) {
	longPath := ensureWindowsLongPath(p)
	ptr, err := windows.UTF16PtrFromString(longPath)
	if err != nil {
		return false, false, false, err
	}
	attrs, attrErr := windows.GetFileAttributes(ptr)
	if attrErr != nil {
		if isWindowsNotExist(attrErr) {
			return false, false, false, nil
		}
		return false, false, false, attrErr
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return true, false, true, nil
	}
	return true, attrs&windows.FILE_ATTRIBUTE_DIRECTORY != 0, false, nil
}

func setReparsePointOnPath(linkPtr *uint16, reparseBuf []byte) error {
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
	if err := windows.DeviceIoControl(
		handle,
		fsctlSetReparsePoint,
		(*byte)(unsafe.Pointer(&reparseBuf[0])),
		uint32(len(reparseBuf)),
		nil,
		0,
		&bytesReturned,
		nil,
	); err != nil {
		return fmt.Errorf("DeviceIoControl(FSCTL_SET_REPARSE_POINT): %w", err)
	}
	return nil
}

func createWindowsSymlinkFallback(linkPath, targetPath string, junctionErr error) error {
	longLink := ensureWindowsLongPath(linkPath)
	longTarget := ensureWindowsLongPath(targetPath)
	if err := os.Symlink(longTarget, longLink); err != nil {
		return fmt.Errorf(
			"%w: failed to create NTFS directory junction (%v) and developer-mode symlink fallback (%v)",
			contracts.ErrPreconditionFailed,
			junctionErr,
			err,
		)
	}
	return nil
}

func isWindowsNotExist(err error) bool {
	return errors.Is(err, windows.ERROR_FILE_NOT_FOUND) ||
		errors.Is(err, windows.ERROR_PATH_NOT_FOUND) ||
		errors.Is(err, os.ErrNotExist)
}

func isWindowsUNCPath(p string) bool {
	trimmed := strings.TrimSpace(p)
	return strings.HasPrefix(trimmed, `\\?\UNC\`) ||
		strings.HasPrefix(trimmed, `\\?\unc\`) ||
		(strings.HasPrefix(trimmed, `\\`) && !strings.HasPrefix(trimmed, `\\?\`) && !strings.HasPrefix(trimmed, `\\.\`))
}
