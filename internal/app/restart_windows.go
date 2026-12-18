//go:build windows

package app

import (
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

func configureDetachedProcess(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	// 自重启保持独立会话脱离，同时设置 HideWindow=true 确保 SW_HIDE；
	// 勿与 DETACHED_PROCESS 叠加 CREATE_NO_WINDOW（Win32 会忽略后者）。
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.DETACHED_PROCESS,
	}
}
