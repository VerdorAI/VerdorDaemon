//go:build windows

package app

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"golang.org/x/sys/windows"
)

// ==============================
// 导出主机互斥锁类型与操作
// ==============================

// HostLock 持有对 `daemon.lock` 的非阻塞排他操作系统文件锁。
type HostLock struct {
	path string   // 锁文件完整路径
	file *os.File // 持有 LockFileEx 锁定的打开文件句柄
}

// AcquireHostLock 在 lockPath 上通过 Windows LockFileEx 获取非阻塞排他文件锁，并写入当前进程 PID。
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
	var ol windows.Overlapped
	err = windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		&ol,
	)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %v", contracts.ErrDaemonLocked, err)
	}
	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = f.WriteString(strconv.Itoa(os.Getpid()) + "\n")
	_ = f.Sync()
	return &HostLock{path: lockPath, file: f}, nil
}

// Release 解锁并关闭底层文件句柄；对 nil 接收器或已释放锁幂等返回 nil。
func (l *HostLock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	var ol windows.Overlapped
	_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &ol)
	return f.Close()
}

// ==============================
// 私有进程终止辅助
// ==============================

func terminatePID(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Kill()
}
