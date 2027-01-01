//go:build windows

package workspace

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"golang.org/x/sys/windows"
)

// ==============================
// 私有 Windows 磁盘可用空间、整树强杀与重试清理原语
// ==============================

var windowsCloneRemoveBackoffs = []time.Duration{
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
}

// availableDiskBytes 通过 GetDiskFreeSpaceExW 返回 dir 所在卷对当前调用者可用的磁盘字节数（design/0105）。
func availableDiskBytes(dir string) (uint64, error) {
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, err
	}
	var freeBytesAvailable, totalNumberOfBytes, totalNumberOfFreeBytes uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeBytesAvailable, &totalNumberOfBytes, &totalNumberOfFreeBytes); err != nil {
		return 0, err
	}
	return freeBytesAvailable, nil
}

// configureTempCloneCmd 在 Windows 上隐藏子进程控制台窗口，并在取消时通过无窗口 taskkill /T /F 强杀整棵子进程树（失败回退 Process.Kill）。
func configureTempCloneCmd(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	utility.HideWindow(cmd)
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		killCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		killCmd := utility.NewHiddenCommandContext(killCtx, "taskkill", "/T", "/F", "/PID", strconv.Itoa(cmd.Process.Pid))
		if err := killCmd.Run(); err != nil {
			return cmd.Process.Kill()
		}
		return nil
	}
	cmd.WaitDelay = tempCloneCmdWaitDelay
}

// removeCloneTempDir 在 Windows 上带短退避与只读属性清理递归删除失败或已取消的临时克隆目录，
// 避免 git-remote-https.exe 刚退出瞬间的短暂共享冲突导致残留目录，且绝不追随内部符号链接或重解析点。
func removeCloneTempDir(targetDir string) error {
	var lastErr error
	for attempt := 0; attempt <= len(windowsCloneRemoveBackoffs); attempt++ {
		lastErr = removeCloneDirNoFollowWindows(targetDir)
		if lastErr == nil {
			return nil
		}
		if !isWindowsTransientCloneRemoveErr(lastErr) || attempt == len(windowsCloneRemoveBackoffs) {
			return lastErr
		}
		time.Sleep(windowsCloneRemoveBackoffs[attempt])
	}
	return lastErr
}

func removeCloneDirNoFollowWindows(cur string) error {
	info, err := os.Lstat(cur)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if isSymlinkOrReparsePoint(cur, info) {
		if rmErr := os.Remove(cur); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return rmErr
		}
		return nil
	}
	if !info.IsDir() {
		clearWindowsCloneReadOnlyAttr(cur)
		_ = os.Chmod(cur, 0o600)
		if rmErr := os.Remove(cur); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return rmErr
		}
		return nil
	}

	clearWindowsCloneReadOnlyAttr(cur)
	entries, err := os.ReadDir(cur)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if err := removeCloneDirNoFollowWindows(filepath.Join(cur, entry.Name())); err != nil {
			return err
		}
	}
	clearWindowsCloneReadOnlyAttr(cur)
	if rmErr := os.Remove(cur); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return rmErr
	}
	return nil
}

func clearWindowsCloneReadOnlyAttr(p string) {
	longPath := utility.EnsureWindowsLongPath(p)
	ptr, err := windows.UTF16PtrFromString(longPath)
	if err != nil {
		return
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		return
	}
	if attrs&windows.FILE_ATTRIBUTE_READONLY != 0 {
		_ = windows.SetFileAttributes(ptr, attrs&^windows.FILE_ATTRIBUTE_READONLY)
	}
}

func isWindowsTransientCloneRemoveErr(err error) bool {
	return errors.Is(err, windows.ERROR_SHARING_VIOLATION) ||
		errors.Is(err, windows.ERROR_LOCK_VIOLATION) ||
		errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
		errors.Is(err, windows.ERROR_DIR_NOT_EMPTY)
}
