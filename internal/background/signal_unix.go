//go:build unix

package background

import (
	"errors"
	"os/exec"
	"syscall"
)

// ==============================
// Unix 进程终止信号提取辅助
// ==============================

func extractProcessSignal(err error) string {
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr == nil || exitErr.ProcessState == nil {
		return ""
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() {
		return ""
	}
	return ws.Signal().String()
}
