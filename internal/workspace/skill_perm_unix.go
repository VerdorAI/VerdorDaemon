//go:build !windows

package workspace

import "os"

// ==============================
// Unix 平台技能导入目录与文件权限收紧
// ==============================

const (
	skillDirPerm  os.FileMode = 0o700 // 技能导入目录与暂存目录权限
	skillFilePerm os.FileMode = 0o600 // 技能文档与参考资料文件权限（永不赋予可执行位）
)

func isSymlinkOrReparsePoint(_ string, info os.FileInfo) bool {
	return info != nil && info.Mode()&os.ModeSymlink != 0
}

func hardenSkillDir(dir string) {
	_ = os.Chmod(dir, skillDirPerm)
}

func hardenSkillFile(path string) {
	_ = os.Chmod(path, skillFilePerm)
}
