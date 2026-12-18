//go:build windows

package utility

import (
	"context"
	"syscall"
	"testing"

	"golang.org/x/sys/windows"
)

func TestHideWindowSetsHiddenAndCreateNoWindowFlags(t *testing.T) {
	// nil 安全防护
	HideWindow(nil)

	cmd := NewHiddenCommand("git", "status")
	if cmd.SysProcAttr == nil {
		t.Fatal("expected SysProcAttr to be initialized")
	}
	if !cmd.SysProcAttr.HideWindow {
		t.Fatal("expected HideWindow=true")
	}
	if cmd.SysProcAttr.CreationFlags&windows.CREATE_NO_WINDOW == 0 {
		t.Fatalf("expected CREATE_NO_WINDOW flag, got 0x%x", cmd.SysProcAttr.CreationFlags)
	}

	ctxCmd := NewHiddenCommandContext(context.Background(), "git", "rev-parse")
	if ctxCmd.SysProcAttr == nil || !ctxCmd.SysProcAttr.HideWindow {
		t.Fatal("expected context command HideWindow=true")
	}
	if ctxCmd.SysProcAttr.CreationFlags&windows.CREATE_NO_WINDOW == 0 {
		t.Fatalf("expected context command CREATE_NO_WINDOW flag, got 0x%x", ctxCmd.SysProcAttr.CreationFlags)
	}

	// 验证保留已有 CreationFlags（按位合并而非覆盖）
	existing := NewHiddenCommand("cmd")
	existing.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP}
	HideWindow(existing)
	if existing.SysProcAttr.CreationFlags&windows.CREATE_NEW_PROCESS_GROUP == 0 {
		t.Fatalf("expected CREATE_NEW_PROCESS_GROUP to be preserved, got 0x%x", existing.SysProcAttr.CreationFlags)
	}
	if existing.SysProcAttr.CreationFlags&windows.CREATE_NO_WINDOW == 0 {
		t.Fatalf("expected CREATE_NO_WINDOW to be merged, got 0x%x", existing.SysProcAttr.CreationFlags)
	}
}
