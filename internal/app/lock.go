package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

const (
	// MaxWaitLockTimeout 限制 --wait-lock-ms 允许等待主机排他锁交接的最长窗口（60 秒）。
	MaxWaitLockTimeout    = 60 * time.Second
	lockRetryPollInterval = 50 * time.Millisecond
)

// AcquireHostLockWithWait 在 lockPath 上获取主机排他锁；遇 [contracts.ErrDaemonLocked] 且 wait > 0 时，
// 在窗口期内每 50ms 重试直至接力成功、窗口超时或 ctx 取消（wait 超过 [MaxWaitLockTimeout] 自动钳制）。
func AcquireHostLockWithWait(ctx context.Context, lockPath string, wait time.Duration) (*HostLock, error) {
	lock, err := AcquireHostLock(lockPath)
	if err == nil || !errors.Is(err, contracts.ErrDaemonLocked) || wait <= 0 {
		return lock, err
	}
	if wait > MaxWaitLockTimeout {
		wait = MaxWaitLockTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}

	deadline := time.Now().Add(wait)
	ticker := time.NewTicker(lockRetryPollInterval)
	defer ticker.Stop()

	lastErr := err
	for {
		if time.Now().After(deadline) {
			return nil, lastErr
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			lock, err = AcquireHostLock(lockPath)
			if err == nil {
				return lock, nil
			}
			if !errors.Is(err, contracts.ErrDaemonLocked) {
				return nil, err
			}
			lastErr = err
		}
	}
}

// CleanupStaleOldBinaries 仅在 Windows 平台清理当前可执行文件精确对应的热替换遗留文件（`<exePath>.old`）。
// 仅删除普通文件（通过 os.Lstat 拒绝符号链接与目录），绝不扫描同目录其他 `.old` 文件，且忽略错误不阻塞启动。
func CleanupStaleOldBinaries(exePath string) {
	if runtime.GOOS != "windows" {
		return
	}
	cleanupExactOldBinary(exePath)
}

// cleanupExactOldBinary 执行精确 `<exePath>.old` 常规文件清理，独立抽取以便跨平台单元测试覆盖。
func cleanupExactOldBinary(exePath string) {
	target := strings.TrimSpace(exePath)
	if target == "" {
		var err error
		target, err = os.Executable()
		if err != nil || target == "" {
			return
		}
	}
	if resolved, err := filepath.EvalSymlinks(target); err == nil && resolved != "" {
		target = resolved
	}
	oldPath := target + ".old"
	info, err := os.Lstat(oldPath)
	if err != nil || !info.Mode().IsRegular() {
		return
	}
	_ = os.Remove(oldPath)
}

// ==============================
// 导出端点元数据原子读写与清理
// ==============================

// WriteEndpointAtomic 通过同目录临时文件与 os.Rename 以 0600 权限原子写入 endpoint.json。
// 当 path 为空时返回错误；若 rec.SchemaVersion 为 0 则默认补全为 1。
func WriteEndpointAtomic(path string, rec contracts.EndpointRecord) error {
	if path == "" {
		return errors.New("app: endpoint path is empty")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("app: create endpoint dir: %w", err)
	}
	if rec.SchemaVersion == 0 {
		rec.SchemaVersion = 1
	}
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("app: marshal endpoint: %w", err)
	}
	tmpPath := fmt.Sprintf("%s.tmp-%d", path, time.Now().UnixNano())
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		return fmt.Errorf("app: write temp endpoint: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("app: rename endpoint: %w", err)
	}
	return nil
}

// ReadEndpoint 从磁盘读取并解析 endpoint.json。
func ReadEndpoint(path string) (*contracts.EndpointRecord, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rec contracts.EndpointRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, fmt.Errorf("app: decode endpoint %q: %w", path, err)
	}
	return &rec, nil
}

// RemoveEndpointIfEpoch 仅在磁盘 endpoint.json 中记录的 daemon_epoch 仍等于 daemonEpoch 时才删除该文件，
// 防止退场中的旧守护进程实例误删继任实例刚发布的新端点元数据。
// 若 path 或 daemonEpoch 为空，或文件已不存在，均直接返回 nil。
func RemoveEndpointIfEpoch(path, daemonEpoch string) error {
	if path == "" || daemonEpoch == "" {
		return nil
	}
	rec, err := ReadEndpoint(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if rec.DaemonEpoch != daemonEpoch {
		return nil
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
