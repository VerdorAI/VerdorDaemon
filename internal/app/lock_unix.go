//go:build unix

package app

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ==============================
// 导出主机互斥锁类型与操作
// ==============================

// HostLock 持有对 `daemon.lock` 的非阻塞排他操作系统文件锁。
type HostLock struct {
	path string   // 锁文件完整路径
	file *os.File // 持有 flock 锁定的打开文件句柄
}

// AcquireHostLock 在 lockPath 上获取非阻塞排他 flock，并写入当前进程 PID。
// 若已有存活守护进程持有该锁，则返回包裹 [contracts.ErrDaemonLocked] 的错误。
func AcquireHostLock(lockPath string) (*HostLock, error) {
	if lockPath == "" {
		return nil, errors.New("app: lock path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, fmt.Errorf("app: mkdir lock dir: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("app: open lock file: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: %s", contracts.ErrDaemonLocked, lockPath)
		}
		return nil, fmt.Errorf("app: flock %q: %w", lockPath, err)
	}
	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = f.WriteString(strconv.Itoa(os.Getpid()) + "\n")
	_ = f.Sync()
	return &HostLock{path: lockPath, file: f}, nil
}

// Release 释放文件锁并关闭底层文件描述符；对 nil 接收器或已释放锁幂等返回 nil。
func (l *HostLock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return f.Close()
}

// ==============================
// 私有进程终止辅助
// ==============================

func terminatePID(pid int) error {
	if pid <= 0 {
		return errors.New("invalid pid")
	}
	return syscall.Kill(pid, syscall.SIGTERM)
}
