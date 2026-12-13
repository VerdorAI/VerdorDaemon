//go:build unix

package storage

import "os"

// ==============================
// Unix 平台数据库目录与文件权限收紧
// ==============================

func isSymlinkOrReparsePoint(_ string, info os.FileInfo) bool {
	return info.Mode()&os.ModeSymlink != 0
}

func hardenDatabaseDir(dir string) {
	_ = os.Chmod(dir, dbDirPerm)
}

func hardenDatabaseFile(path string, info os.FileInfo) {
	if info.Mode().Perm()&0o077 != 0 {
		_ = os.Chmod(path, dbFilePerm)
	}
}
