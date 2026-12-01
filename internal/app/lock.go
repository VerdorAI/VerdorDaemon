// Package app wires ZephyrDaemon's bamboo-base/application/v2 runtime lifecycle,
// host lock & atomic endpoint publishing, --ephemeral sidecar isolation guard,
// and four-mode CLI dispatcher (daemon / --ephemeral / once / ctl).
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

// WriteEndpointAtomic atomically writes endpoint.json with 0600 permissions via
// sibling temp file + os.Rename.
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

// ReadEndpoint loads endpoint.json from disk.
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

// RemoveEndpointIfEpoch removes endpoint.json ONLY if its recorded daemon_epoch
// still matches daemonEpoch, preventing a retiring instance from deleting a
// successor's published endpoint.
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
