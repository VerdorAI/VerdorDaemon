//go:build windows

package project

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

// Win32 重解析点控制码与目录挂载点标记常量。
const (
	fsctlSetReparsePoint = 0x000900A4 // FSCTL_SET_REPARSE_POINT：原地写入或覆盖重解析点缓冲区
)

// createMountLink 在 linkPath 创建指向 targetPath 的免提权 NTFS Directory Junction。
// 若目标位于非 NTFS 分区或 UNC 网络路径导致 Junction 失败，则清理空目录后降级检测开发者模式 os.Symlink；
// 若仍不可用则返回清晰可操作错误，绝不静默拷贝目录。
func createMountLink(linkPath, targetPath string) error {
	longLink := EnsureWindowsLongPath(linkPath)
	linkPtr, err := windows.UTF16PtrFromString(longLink)
	if err != nil {
		return fmt.Errorf("encode windows link path %q: %w", linkPath, err)
	}

	if attrs, attrErr := windows.GetFileAttributes(linkPtr); attrErr == nil {
		if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
			return fmt.Errorf("%w: refusal to overwrite non-reparse path %q", contracts.ErrPreconditionFailed, linkPath)
		}
		return fmt.Errorf("%w: mount reparse point %q already exists", contracts.ErrAlreadyExists, linkPath)
	} else if !isWindowsNotExist(attrErr) {
		return fmt.Errorf("stat windows link path %q: %w", linkPath, attrErr)
	}

	// UNC 网络共享路径不受 NTFS Mount Point 支持，直接探测开发者模式符号链接。
	if isWindowsUNCPath(targetPath) {
		return createWindowsSymlinkFallback(linkPath, targetPath, fmt.Errorf("NTFS directory junction does not support UNC target %q", targetPath))
	}

	reparseBuf, err := buildMountPointReparseBuffer(targetPath)
	if err != nil {
		return err
	}

	if err := windows.CreateDirectory(linkPtr, nil); err != nil {
		return fmt.Errorf("create junction placeholder directory %q: %w", linkPath, err)
	}

	if err := setReparsePointOnPath(linkPtr, reparseBuf); err != nil {
		// 写入重解析点失败时必须立即移除刚创建的空目录，再尝试开发者模式符号链接降级。
		_ = windows.RemoveDirectory(linkPtr)
		return createWindowsSymlinkFallback(linkPath, targetPath, err)
	}
	return nil
}

// atomicReplaceMountLink 通过打开已有 Junction 句柄调用 FSCTL_SET_REPARSE_POINT 原地原子改写目标路径，
// 规避 MoveFileExW 覆盖已有目录时的 ERROR_ACCESS_DENIED。
// 若目标位置存在普通真实目录或文件，坚决拒绝覆盖并返回错误。
func atomicReplaceMountLink(linkPath, newTargetPath string) error {
	longLink := EnsureWindowsLongPath(linkPath)
	linkPtr, err := windows.UTF16PtrFromString(longLink)
	if err != nil {
		return fmt.Errorf("encode windows link path %q: %w", linkPath, err)
	}

	attrs, attrErr := windows.GetFileAttributes(linkPtr)
	if attrErr != nil {
		if isWindowsNotExist(attrErr) {
			return createMountLink(linkPath, newTargetPath)
		}
		return fmt.Errorf("stat windows link path %q before replace: %w", linkPath, attrErr)
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return fmt.Errorf("%w: refusal to replace non-reparse path %q", contracts.ErrPreconditionFailed, linkPath)
	}

	// 本地目标优先执行原地 FSCTL_SET_REPARSE_POINT 零空窗热切。
	if !isWindowsUNCPath(newTargetPath) {
		reparseBuf, err := buildMountPointReparseBuffer(newTargetPath)
		if err != nil {
			return err
		}
		if err := setReparsePointOnPath(linkPtr, reparseBuf); err == nil {
			return nil
		}
	}

	// 若原重解析点为符号链接或新目标为 UNC，先在同目录探测替代链接是否具备创建权限，
	// 严禁在无把握重建的情况下提前摘除旧挂载点导致热切失败后挂载消失。
	probePath := filepath.Join(filepath.Dir(linkPath), fmt.Sprintf(".tmp-probe-%s", randomHexBytes(6)))
	if probeErr := createMountLink(probePath, newTargetPath); probeErr != nil {
		return fmt.Errorf("replace mount link %q aborted (original link preserved): %w", linkPath, probeErr)
	}
	_ = removeMountLinkSafe(probePath)

	if err := removeMountLinkSafe(linkPath); err != nil {
		return fmt.Errorf("remove existing reparse point %q before recreate: %w", linkPath, err)
	}
	return createMountLink(linkPath, newTargetPath)
}

// removeMountLinkSafe 在确认 linkPath 具备 FILE_ATTRIBUTE_REPARSE_POINT 标记后仅执行单层 RemoveDirectoryW，
// 绝不追随重解析点删除目标物理仓库；遇到真实目录或普通文件时坚决拒绝并返回错误。
func removeMountLinkSafe(linkPath string) error {
	longLink := EnsureWindowsLongPath(linkPath)
	linkPtr, err := windows.UTF16PtrFromString(longLink)
	if err != nil {
		return fmt.Errorf("encode windows link path %q: %w", linkPath, err)
	}

	attrs, attrErr := windows.GetFileAttributes(linkPtr)
	if attrErr != nil {
		if isWindowsNotExist(attrErr) {
			return nil
		}
		return fmt.Errorf("stat windows link path %q before remove: %w", linkPath, attrErr)
	}
	if attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return fmt.Errorf("%w: refusal to remove non-reparse path %q", contracts.ErrPreconditionFailed, linkPath)
	}

	// 目录重解析点（NTFS Junction 与目录 Symlink）使用单层 RemoveDirectoryW；文件型重解析点使用 DeleteFileW。
	if attrs&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		if err := windows.RemoveDirectory(linkPtr); err != nil && !isWindowsNotExist(err) {
			return fmt.Errorf("remove windows reparse directory %q: %w", linkPath, err)
		}
		return nil
	}
	if err := windows.DeleteFile(linkPtr); err != nil && !isWindowsNotExist(err) {
		return fmt.Errorf("remove windows reparse file %q: %w", linkPath, err)
	}
	return nil
}

// isMountLink 检查 path 是否具备 Windows 重解析点属性；路径不存在时返回 (false, nil)。
func isMountLink(path string) (bool, error) {
	longPath := EnsureWindowsLongPath(path)
	ptr, err := windows.UTF16PtrFromString(longPath)
	if err != nil {
		return false, err
	}
	attrs, attrErr := windows.GetFileAttributes(ptr)
	if attrErr != nil {
		if isWindowsNotExist(attrErr) {
			return false, nil
		}
		return false, attrErr
	}
	return attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0, nil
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
	longLink := EnsureWindowsLongPath(linkPath)
	longTarget := EnsureWindowsLongPath(targetPath)
	if err := os.Symlink(longTarget, longLink); err != nil {
		return fmt.Errorf(
			"%w: failed to create NTFS directory junction (%v) and developer-mode symlink fallback (%v); "+
				"please ensure the target resides on a local NTFS/ReFS volume or enable Windows Developer Mode (directory copying is intentionally forbidden)",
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
