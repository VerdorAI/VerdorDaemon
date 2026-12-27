//go:build darwin

package netproxy

import (
	"context"
	"os/exec"
	"time"
)

func detectOSSystemProxy(ctx context.Context) DetectedSystemProxy {
	runCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()

	// 使用硬编码绝对路径防止 PATH 劫持。
	cmd := exec.CommandContext(runCtx, "/usr/sbin/scutil", "--proxy")
	out, err := cmd.Output()
	if err != nil {
		return DetectedSystemProxy{Source: "none"}
	}
	return ParseScutilProxyOutput(string(out))
}
