//go:build windows

package utility

import (
	"context"
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

// ==============================
// 导出 Windows 无控制台窗口子进程辅助函数（BUG 0161）
// ==============================

// HideWindow 为 Windows 非交互子进程合并 HideWindow 与 CREATE_NO_WINDOW 属性，
// 防止无控制台父进程（如 detached 常驻守护进程）派生 console 子程序时弹出 Windows Terminal / OpenConsole。
func HideWindow(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.HideWindow = true
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_NO_WINDOW
}

// NewHiddenCommand 创建在 Windows 上隐藏控制台窗口的 [*exec.Cmd]。
func NewHiddenCommand(name string, args ...string) *exec.Cmd {
	cmd := exec.Command(name, args...)
	HideWindow(cmd)
	return cmd
}

// NewHiddenCommandContext 创建绑定 ctx 并在 Windows 上隐藏控制台窗口的 [*exec.Cmd]。
func NewHiddenCommandContext(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	HideWindow(cmd)
	return cmd
}
