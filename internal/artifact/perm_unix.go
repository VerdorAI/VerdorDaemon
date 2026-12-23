//go:build unix

package artifact

import "os"

// ==============================
// Unix 平台 CAS 目录与文件权限收紧（0700 / 0600）
// ==============================

const (
	casDirPerm  = 0o700
	casFilePerm = 0o600
)

func isSymlinkOrReparsePoint(_ string, info os.FileInfo) bool {
	return info.Mode()&os.ModeSymlink != 0
}

func hardenArtifactDir(dir string) {
	_ = os.Chmod(dir, casDirPerm)
}

func hardenArtifactFile(path string) {
	_ = os.Chmod(path, casFilePerm)
}
