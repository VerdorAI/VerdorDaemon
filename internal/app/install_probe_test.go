package app

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestProbeInstallInfoMatrix(t *testing.T) {
	noEnv := func(string) string { return "" }
	noFiles := func(string) bool { return false }
	writable := func(string) bool { return true }
	readOnly := func(string) bool { return false }

	t.Run("ContainerByDockerenv", func(t *testing.T) {
		info := ProbeInstallInfo(InstallProbeOptions{
			ExecutablePath:   "/app/verdor",
			HomeDir:          "/root",
			Getenv:           noEnv,
			FileExists:       func(p string) bool { return p == "/.dockerenv" },
			CheckDirWritable: writable,
		})
		if info.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_CONTAINER ||
			info.Updatable || info.UpdateBlockedReason != "container_image_managed" {
			t.Fatalf("unexpected container probe result: %+v", info)
		}
	})

	t.Run("ContainerByContainerenvAndEnv", func(t *testing.T) {
		for _, opts := range []InstallProbeOptions{
			{
				ExecutablePath:   "/usr/local/bin/verdor",
				HomeDir:          "/home/u",
				Getenv:           noEnv,
				FileExists:       func(p string) bool { return p == "/run/.containerenv" },
				CheckDirWritable: writable,
			},
			{
				ExecutablePath:   "/usr/local/bin/verdor",
				HomeDir:          "/home/u",
				Getenv:           func(k string) string { if k == "VERDOR_CONTAINER" { return "1" }; return "" },
				FileExists:       noFiles,
				CheckDirWritable: writable,
			},
		} {
			info := ProbeInstallInfo(opts)
			if info.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_CONTAINER ||
				info.Updatable || info.UpdateBlockedReason != "container_image_managed" {
				t.Fatalf("unexpected container probe result: %+v", info)
			}
		}
	})

	t.Run("PackageManagedHomebrewAndSystemReadOnly", func(t *testing.T) {
		cases := []struct {
			name     string
			exePath  string
			goos     string
			writable func(string) bool
		}{
			{"HomebrewAppleSilicon", "/opt/homebrew/Cellar/verdor/0.2.0/bin/verdor", "darwin", writable},
			{"HomebrewIntel", "/usr/local/Cellar/verdor/0.2.0/bin/verdor", "darwin", writable},
			{"LinuxUsrBinRO", "/usr/bin/verdor", "linux", readOnly},
			{"LinuxUsrLibRO", "/usr/lib/verdor/verdor", "linux", readOnly},
			{"WindowsScoopRO", `C:\Users\demo\scoop\apps\verdor\current\verdor.exe`, "windows", readOnly},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				info := ProbeInstallInfo(InstallProbeOptions{
					ExecutablePath:   tc.exePath,
					HomeDir:          "/Users/demo",
					GOOS:             tc.goos,
					Getenv:           noEnv,
					FileExists:       noFiles,
					CheckDirWritable: tc.writable,
				})
				if info.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_PACKAGE_MANAGED ||
					info.Updatable || info.UpdateBlockedReason != "package_manager_managed" {
					t.Fatalf("%s: unexpected result: %+v", tc.name, info)
				}
			})
		}
	})

	t.Run("ManagedLocalEphemeral", func(t *testing.T) {
		home := t.TempDir()
		exe := filepath.Join(home, ".verdor", "bin", "verdor")
		info := ProbeInstallInfo(InstallProbeOptions{
			Ephemeral:        true,
			ExecutablePath:   exe,
			HomeDir:          home,
			Getenv:           noEnv,
			FileExists:       noFiles,
			CheckDirWritable: writable,
		})
		if info.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL ||
			info.Updatable || info.UpdateBlockedReason != "managed_by_desktop_ephemeral" {
			t.Fatalf("unexpected ephemeral result: %+v", info)
		}
	})

	t.Run("ManagedLocalPersistentWritableAndReadOnly", func(t *testing.T) {
		home := t.TempDir()
		binDir := filepath.Join(home, ".verdor", "bin")
		if err := os.MkdirAll(binDir, 0o700); err != nil {
			t.Fatalf("mkdir binDir: %v", err)
		}
		exe := filepath.Join(binDir, "verdor")
		if err := os.WriteFile(exe, []byte("bin"), 0o755); err != nil {
			t.Fatalf("write exe: %v", err)
		}

		// 实测真实临时目录可写。
		info := ProbeInstallInfo(InstallProbeOptions{
			Ephemeral:      false,
			ExecutablePath: exe,
			HomeDir:        home,
			Getenv:         noEnv,
			FileExists:     noFiles,
		})
		if info.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL || !info.Updatable || info.UpdateBlockedReason != "" {
			t.Fatalf("unexpected managed local writable result: %+v", info)
		}

		// 不可写时阻断。
		infoRO := ProbeInstallInfo(InstallProbeOptions{
			Ephemeral:        false,
			ExecutablePath:   exe,
			HomeDir:          home,
			Getenv:           noEnv,
			FileExists:       noFiles,
			CheckDirWritable: readOnly,
		})
		if infoRO.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL ||
			infoRO.Updatable || infoRO.UpdateBlockedReason != "binary_dir_not_writable" {
			t.Fatalf("unexpected managed local read-only result: %+v", infoRO)
		}
	})

	t.Run("SystemServiceWritableAndReadOnly", func(t *testing.T) {
		for _, envKey := range []string{"VERDOR_SUPERVISED", "INVOCATION_ID"} {
			envFn := func(k string) string {
				if k == envKey {
					if envKey == "VERDOR_SUPERVISED" {
						return "1"
					}
					return "systemd-invocation-123"
				}
				return ""
			}
			infoW := ProbeInstallInfo(InstallProbeOptions{
				ExecutablePath:   "/opt/verdor/verdor",
				HomeDir:          "/home/demo",
				Getenv:           envFn,
				FileExists:       noFiles,
				CheckDirWritable: writable,
			})
			if infoW.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_SYSTEM_SERVICE ||
				!infoW.Updatable || !infoW.Supervised || infoW.UpdateBlockedReason != "" {
				t.Fatalf("env=%s writable: unexpected result: %+v", envKey, infoW)
			}

			infoRO := ProbeInstallInfo(InstallProbeOptions{
				ExecutablePath:   "/opt/verdor/verdor",
				HomeDir:          "/home/demo",
				Getenv:           envFn,
				FileExists:       noFiles,
				CheckDirWritable: readOnly,
			})
			if infoRO.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_SYSTEM_SERVICE ||
				infoRO.Updatable || !infoRO.Supervised || infoRO.UpdateBlockedReason != "binary_dir_not_writable" {
				t.Fatalf("env=%s readonly: unexpected result: %+v", envKey, infoRO)
			}
		}
	})

	t.Run("StandaloneWritableAndReadOnly", func(t *testing.T) {
		dir := t.TempDir()
		exe := filepath.Join(dir, "verdor")
		if err := os.WriteFile(exe, []byte("bin"), 0o755); err != nil {
			t.Fatalf("write exe: %v", err)
		}
		infoW := ProbeInstallInfo(InstallProbeOptions{
			ExecutablePath: exe,
			HomeDir:        t.TempDir(),
			Getenv:         noEnv,
			FileExists:     noFiles,
		})
		if infoW.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE ||
			!infoW.Updatable || infoW.UpdateBlockedReason != "" {
			t.Fatalf("unexpected standalone writable result: %+v", infoW)
		}

		infoRO := ProbeInstallInfo(InstallProbeOptions{
			ExecutablePath:   exe,
			HomeDir:          t.TempDir(),
			Getenv:           noEnv,
			FileExists:       noFiles,
			CheckDirWritable: readOnly,
		})
		if infoRO.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE ||
			infoRO.Updatable || infoRO.UpdateBlockedReason != "binary_dir_not_writable" {
			t.Fatalf("unexpected standalone readonly result: %+v", infoRO)
		}
	})
}

func TestCleanupStaleOldBinaries(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "verdor.exe")
	exactOld := exe + ".old"
	otherVerdorOld := filepath.Join(dir, "verdor-daemon.exe.old")
	otherOld := filepath.Join(dir, "other.exe.old")

	for _, p := range []string{exe, exactOld, otherVerdorOld, otherOld} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	// 1. 在非 Windows 平台上 CleanupStaleOldBinaries 必须是 no-op，绝不删任何文件。
	if runtime.GOOS != "windows" {
		CleanupStaleOldBinaries(exe)
		if _, err := os.Stat(exactOld); err != nil {
			t.Fatalf("expected non-windows CleanupStaleOldBinaries to be no-op, got %v", err)
		}
	}

	// 2. 核心精确清理函数仅删除 <exePath>.old 普通文件，绝不误删同目录其他 verdor*.exe.old 或 other.exe.old。
	cleanupExactOldBinary(exe)
	if _, err := os.Stat(exactOld); !os.IsNotExist(err) {
		t.Fatalf("expected exact old binary %s removed, stat err=%v", exactOld, err)
	}
	for _, keep := range []string{otherVerdorOld, otherOld} {
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("expected unrelated %s preserved, err=%v", keep, err)
		}
	}

	// 3. 若 <exePath>.old 是目录，必须拒绝删除。
	if err := os.Mkdir(exactOld, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", exactOld, err)
	}
	cleanupExactOldBinary(exe)
	if info, err := os.Lstat(exactOld); err != nil || !info.IsDir() {
		t.Fatalf("expected directory %s to be preserved, info=%v err=%v", exactOld, info, err)
	}
	_ = os.Remove(exactOld)

	// 4. 若 <exePath>.old 是符号链接，必须拒绝删除符号链接及目标文件。
	if runtime.GOOS != "windows" {
		if err := os.Symlink(otherOld, exactOld); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		cleanupExactOldBinary(exe)
		info, err := os.Lstat(exactOld)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected symlink %s to be preserved, info=%v err=%v", exactOld, info, err)
		}
		if _, err := os.Stat(otherOld); err != nil {
			t.Fatalf("expected symlink target %s preserved, err=%v", otherOld, err)
		}
	}
}
