//go:build windows

package supervisor

import (
	"os/exec"
	"testing"

	"golang.org/x/sys/windows"
)

func TestConfigureCommandWindowsHidesNonTTYOnly(t *testing.T) {
	nonTTY := exec.Command("git", "status")
	configureCommand(nonTTY, false)
	if nonTTY.SysProcAttr == nil {
		t.Fatal("expected SysProcAttr on non-TTY command")
	}
	if !nonTTY.SysProcAttr.HideWindow {
		t.Fatal("expected HideWindow=true on non-TTY command")
	}
	if nonTTY.SysProcAttr.CreationFlags&windows.CREATE_NO_WINDOW == 0 {
		t.Fatalf("expected CREATE_NO_WINDOW on non-TTY command, got 0x%x", nonTTY.SysProcAttr.CreationFlags)
	}
	if nonTTY.SysProcAttr.CreationFlags&windows.CREATE_NEW_PROCESS_GROUP == 0 {
		t.Fatalf("expected CREATE_NEW_PROCESS_GROUP on non-TTY command, got 0x%x", nonTTY.SysProcAttr.CreationFlags)
	}

	ttyCmd := exec.Command("cmd.exe")
	configureCommand(ttyCmd, true)
	if ttyCmd.SysProcAttr == nil {
		t.Fatal("expected SysProcAttr on TTY command")
	}
	if ttyCmd.SysProcAttr.CreationFlags&windows.CREATE_NEW_PROCESS_GROUP == 0 {
		t.Fatalf("expected CREATE_NEW_PROCESS_GROUP on TTY command, got 0x%x", ttyCmd.SysProcAttr.CreationFlags)
	}
	if ttyCmd.SysProcAttr.CreationFlags&windows.CREATE_NO_WINDOW != 0 {
		t.Fatalf("TTY command must not set CREATE_NO_WINDOW (breaks ConPTY), got 0x%x", ttyCmd.SysProcAttr.CreationFlags)
	}
	if ttyCmd.SysProcAttr.HideWindow {
		t.Fatal("TTY command must not set HideWindow")
	}
}
