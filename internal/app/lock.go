package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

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
