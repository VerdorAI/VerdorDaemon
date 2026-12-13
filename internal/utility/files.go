package utility

import (
	"io"
	"os"
	"path/filepath"
	"strings"
)

// IsPathWithinBase 仅按本机路径词法判断 candidate 是否为 base 本身或其后代。
// 不解析符号链接，不能替代 os.Root 对实际文件访问的约束。
func IsPathWithinBase(candidate, base string) bool {
	rel, err := filepath.Rel(base, candidate)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

// IsRegularFileNoSymlink 仅检查路径末项。链接和非常规文件返回 false, nil；
// 缺失等 Lstat 错误原样返回。此检查不能保证后续打开时路径未被替换。
func IsRegularFileNoSymlink(path string) (bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return false, err
	}
	return info.Mode().IsRegular(), nil
}

// ReplaceWithPrivateTemp 在 dir 中创建临时文件，写入后设为 0600，关闭并重命名至 target。
// 不执行 fsync；调用方负责目录、链接及目标检查。本函数不适用于受管配置文件。
func ReplaceWithPrivateTemp(dir, pattern, target string, data []byte) error {
	tmp, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return err
	}
	name := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(name)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// CopyAndClose 将 src 复制到 dst 并关闭 dst，分别返回复制和关闭错误。src 由调用方关闭。
func CopyAndClose(dst io.WriteCloser, src io.Reader) (copyErr, closeErr error) {
	_, copyErr = io.Copy(dst, src)
	return copyErr, dst.Close()
}
