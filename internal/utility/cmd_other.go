//go:build !windows

package utility

import (
	"context"
	"os/exec"
)

// ==============================
// 导出非 Windows 平台无窗口子进程兼容实现（BUG 0161）
// ==============================

// HideWindow 在非 Windows 平台为空操作；Windows 上会设置 HideWindow 与 CREATE_NO_WINDOW。
func HideWindow(_ *exec.Cmd) {}

// NewHiddenCommand 在非 Windows 平台等价于 [exec.Command]。
func NewHiddenCommand(name string, args ...string) *exec.Cmd {
	return exec.Command(name, args...)
}

// NewHiddenCommandContext 在非 Windows 平台等价于 [exec.CommandContext]。
func NewHiddenCommandContext(ctx context.Context, name string, args ...string) *exec.Cmd {
	return exec.CommandContext(ctx, name, args...)
}
