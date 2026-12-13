//go:build unix

package market

import "os"

// ==============================
// Unix 平台市场目录与锁文件权限收紧
// ==============================

const (
	privateDirPerm  os.FileMode = 0o700 // 私有暂存与密钥目录权限
	privateFilePerm os.FileMode = 0o600 // 敏感锁文件与密钥文件权限
	privateExecPerm os.FileMode = 0o700 // 插件可执行入口文件权限
)

func isSymlinkOrReparsePoint(_ string, info os.FileInfo) bool {
	return info.Mode()&os.ModeSymlink != 0
}

func hardenPrivateDir(dir string) {
	_ = os.Chmod(dir, privateDirPerm)
}

func hardenPrivateFile(path string, info os.FileInfo) {
	if info == nil || info.Mode().Perm()&0o077 != 0 {
		_ = os.Chmod(path, privateFilePerm)
	}
}
