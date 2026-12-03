//go:build windows

package transport

import (
	"errors"
	"os"
)

// ==============================
// Windows 平台套接字身份与探活判定
// ==============================

type fileIdentity struct {
	path string // 套接字文件路径
	size int64  // 采样时的文件大小
}

func readFileIdentity(path string) (fileIdentity, bool) {
	info, err := os.Lstat(path)
	if err != nil {
		return fileIdentity{}, false
	}
	return fileIdentity{path: path, size: info.Size()}, true
}

func isDeadSocketDialError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, os.ErrNotExist)
}
