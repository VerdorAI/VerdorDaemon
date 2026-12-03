//go:build unix

package transport

import (
	"errors"
	"os"
	"syscall"
)

// ==============================
// Unix 平台套接字身份与探活判定
// ==============================

type fileIdentity struct {
	dev uint64 // 文件所在设备号
	ino uint64 // 文件索引节点号（inode）
}

func readFileIdentity(path string) (fileIdentity, bool) {
	info, err := os.Lstat(path)
	if err != nil {
		return fileIdentity{}, false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileIdentity{}, false
	}
	return fileIdentity{
		dev: uint64(st.Dev),
		ino: uint64(st.Ino),
	}, true
}

// isDeadSocketDialError 仅在拨号失败确凿证明没有存活进程监听该套接字时返回 true（ECONNREFUSED 或 ENOENT）。
// 对于 EPERM、ETIMEDOUT 等未知或权限错误一律按「可能仍存活」保守处理，拒绝强行覆盖。
func isDeadSocketDialError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ENOENT) ||
		errors.Is(err, os.ErrNotExist)
}
