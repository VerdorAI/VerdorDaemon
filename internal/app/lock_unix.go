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

// HostLock holds an exclusive non-blocking OS file lock on daemon.lock.
type HostLock struct {
	path string
	file *os.File
}

// AcquireHostLock acquires an exclusive flock on lockPath without blocking.
// If another live daemon holds the lock, contracts.ErrDaemonLocked is returned.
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

// Release unlocks and closes the lock file descriptor.
func (l *HostLock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return f.Close()
}

func terminatePID(pid int) error {
	if pid <= 0 {
		return errors.New("invalid pid")
	}
	return syscall.Kill(pid, syscall.SIGTERM)
}
