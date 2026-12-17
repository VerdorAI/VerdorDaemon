//go:build linux

package transport

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestInspectLinuxLogindSessionModernSystemdAndUserService(t *testing.T) {
	root := t.TempDir()
	procRoot := filepath.Join(root, "proc")
	sessionsDir := filepath.Join(root, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		t.Fatalf("mkdir sessions: %v", err)
	}

	writeFile := func(p, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", p, err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	// 现代 systemd-logind（session_save）仅写 STATE=active，不写 ACTIVE=1。
	writeFile(filepath.Join(sessionsDir, "2"), ""+
		"# This is private data. Do not parse.\n"+
		"STATE=active\n"+
		"UID=1000\n"+
		"USER=shiro\n"+
		"CLASS=user\n"+
		"TYPE=wayland\n"+
		"REMOTE=no\n")

	// 场景 1：直属 session-2.scope 的进程应直接识别为 linux_wayland。
	writeFile(filepath.Join(procRoot, "101", "cgroup"), "0::/user.slice/user-1000.slice/session-2.scope\n")
	writeFile(filepath.Join(procRoot, "101", "sessionid"), "2\n")
	sessType, locked, ok, reason := inspectLinuxLogindSessionIn(context.Background(), procRoot, sessionsDir, 101, 1000, nil)
	if !ok || locked || sessType != "linux_wayland" {
		t.Fatalf("case 1 failed: type=%q locked=%v ok=%v reason=%q", sessType, locked, ok, reason)
	}

	// 场景 2：KDE Plasma Wayland 下运行在 user@1000.service（无 session-*.scope，sessionid=4294967295）。
	writeFile(filepath.Join(procRoot, "202", "cgroup"), "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-Verdor.scope\n")
	writeFile(filepath.Join(procRoot, "202", "sessionid"), "4294967295\n")
	sessType, locked, ok, reason = inspectLinuxLogindSessionIn(context.Background(), procRoot, sessionsDir, 202, 1000, nil)
	if !ok || locked || sessType != "linux_wayland" {
		t.Fatalf("case 2 (user@1000.service) failed: type=%q locked=%v ok=%v reason=%q", sessType, locked, ok, reason)
	}

	// 场景 3：锁屏探针返回 locked=true 时应如实标记 locked=true。
	sessType, locked, ok, reason = inspectLinuxLogindSessionIn(context.Background(), procRoot, sessionsDir, 202, 1000, func(_ context.Context, _ string) (bool, bool) {
		return true, true
	})
	if !ok || !locked || sessType != "linux_wayland" {
		t.Fatalf("case 3 (locked) failed: type=%q locked=%v ok=%v reason=%q", sessType, locked, ok, reason)
	}

	// 场景 4：纯 SSH 远程会话必须严格拒绝。
	remoteDir := filepath.Join(root, "sessions-remote")
	writeFile(filepath.Join(remoteDir, "9"), ""+
		"STATE=active\n"+
		"UID=1000\n"+
		"TYPE=wayland\n"+
		"REMOTE=yes\n"+
		"REMOTE_HOST=10.0.0.5\n")
	_, _, ok, _ = inspectLinuxLogindSessionIn(context.Background(), procRoot, remoteDir, 202, 1000, nil)
	if ok {
		t.Fatalf("case 4 (remote session) must be rejected")
	}

	// 场景 5：不在当前用户 slice 的孤立进程必须拒绝。
	writeFile(filepath.Join(procRoot, "303", "cgroup"), "0::/system.slice/some-daemon.service\n")
	writeFile(filepath.Join(procRoot, "303", "sessionid"), "4294967295\n")
	_, _, ok, _ = inspectLinuxLogindSessionIn(context.Background(), procRoot, sessionsDir, 303, 1000, nil)
	if ok {
		t.Fatalf("case 5 (non-user-slice pid) must be rejected")
	}
}
