//go:build !darwin

package external

import (
	"context"
	"os"
)

// readClaudeKeychainCredentials 在非 macOS 平台直接返回 [os.ErrNotExist]，由调用方回落至 `~/.claude/.credentials.json`。
func readClaudeKeychainCredentials(_ context.Context) ([]byte, error) {
	return nil, os.ErrNotExist
}
