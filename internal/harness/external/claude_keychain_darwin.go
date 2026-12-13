//go:build darwin

package external

import (
	"bytes"
	"context"
	"os/exec"
	"time"
)

const claudeKeychainTimeout = 2 * time.Second

// readClaudeKeychainCredentials 仅在 macOS 局部栈内以 2s 有界超时读取系统钥匙串中的
// `Claude Code-credentials` 项，绝不记录日志或持久化原始载荷（design/0056 §二.3.1）。
func readClaudeKeychainCredentials(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tctx, cancel := context.WithTimeout(ctx, claudeKeychainTimeout)
	defer cancel()

	cmd := exec.CommandContext(tctx, "security", "find-generic-password", "-s", "Claude Code-credentials", "-w")
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return bytes.TrimSpace(out), nil
}
