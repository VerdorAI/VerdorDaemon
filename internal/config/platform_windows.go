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
// Windows 平台文件锁、Reparse Point 与 NTFS DACL 实现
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

// checkOwnership 在 Windows 下跳过 POSIX uid 属主比对（属主与隔离由 NTFS DACL 承担）。
func checkOwnership(_ string, _ os.FileInfo) error {
	return nil
}

// isSymlinkOrReparsePoint 在 Windows 下同时拦截符号链接与 NTFS Junction 等 Reparse Point。
func isSymlinkOrReparsePoint(path string, info os.FileInfo) bool {
	if info.Mode()&os.ModeSymlink != 0 {
		return true
	}
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return false
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		return false
	}
	return attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0
}

// checkPrivateDirPerm 在 Windows 跳过无意义的 Go 伪 POSIX 0777 模式位，
// 转而核验 NTFS DACL 不得向 Everyone（WD）或 Anonymous（AN）授予允许访问项。
func checkPrivateDirPerm(dir string, _ os.FileInfo) error {
	return checkNTFSNoPublicAccess(dir, "directory")
}

// checkSensitiveFilePerm 在 Windows 跳过无意义的 Go 伪 POSIX 0666 模式位，
// 转而核验敏感文件的 NTFS DACL 不得向 Everyone（WD）或 Anonymous（AN）开放访问。
func checkSensitiveFilePerm(path string, _ os.FileInfo) error {
	return checkNTFSNoPublicAccess(path, "sensitive file")
}

// hardenPrivateDir 为新建私有目录施加受保护 NTFS DACL（仅授权当前用户、SYSTEM 与 Administrators）。
func hardenPrivateDir(dir string) error {
	return applyProtectedDACL(dir, true)
}

// hardenSensitiveFile 为落盘后的敏感文件施加受保护 NTFS DACL（仅授权当前用户、SYSTEM 与 Administrators）。
func hardenSensitiveFile(path string) error {
	return applyProtectedDACL(path, false)
}

// ==============================
// 私有 Windows SDDL / DACL 校验与收紧助手
// ==============================

func currentUserProtectedSDDL(isDir bool) (string, error) {
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return "", fmt.Errorf("resolve current windows user SID: %w", err)
	}
	if tu == nil || tu.User.Sid == nil {
		return "", errors.New("current windows token user SID is empty")
	}
	sid := tu.User.Sid.String()
	if isDir {
		return fmt.Sprintf("D:P(A;OICI;GA;;;%s)(A;OICI;GA;;;SY)(A;OICI;GA;;;BA)", sid), nil
	}
	return fmt.Sprintf("D:P(A;;GA;;;%s)(A;;GA;;;SY)(A;;GA;;;BA)", sid), nil
}

func applyProtectedDACL(path string, isDir bool) error {
	sddl, err := currentUserProtectedSDDL(isDir)
	if err != nil {
		return err
	}
	sd, err := windows.SecurityDescriptorFromString(sddl)
	if err != nil {
		return fmt.Errorf("parse protected SDDL: %w", err)
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return fmt.Errorf("extract protected DACL: %w", err)
	}
	err = windows.SetNamedSecurityInfo(
		path,
		windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil,
		nil,
		dacl,
		nil,
	)
	if err != nil && !isNonACLFilesystemError(err) {
		return err
	}
	return nil
}

func checkNTFSNoPublicAccess(path, kind string) error {
	sd, err := windows.GetNamedSecurityInfo(
		path,
		windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION,
	)
	if err != nil {
		if isNonACLFilesystemError(err) {
			return nil
		}
		return fmt.Errorf("read NTFS DACL for %s %s: %w", kind, path, err)
	}
	if sd == nil {
		return fmt.Errorf("%w: %s %s has nil NTFS security descriptor", contracts.ErrConfigInvalid, kind, path)
	}
	sddl := sd.String()
	if hasPublicAllowACE(sddl) {
		return fmt.Errorf("%w: %s %s has overly permissive NTFS ACL (grants Everyone/Anonymous access)",
			contracts.ErrConfigInvalid, kind, path)
	}
	return nil
}

func isNonACLFilesystemError(err error) bool {
	return errors.Is(err, windows.ERROR_NOT_SUPPORTED) ||
		errors.Is(err, windows.ERROR_INVALID_FUNCTION)
}
