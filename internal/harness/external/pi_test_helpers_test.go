package external

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

// ==============================
// Pi 测试桩配置、包装脚本与等待辅助
// ==============================

type piTestConfigManager struct {
	contracts.ConfigManager
	paths contracts.Paths // 测试注入的守护进程与状态目录布局
}

func (m *piTestConfigManager) Paths() contracts.Paths {
	return m.paths
}

func newPiTestDeps(t *testing.T) (harness.DriverDeps, string) {
	t.Helper()
	daemonDir := filepath.Join(t.TempDir(), "daemon")
	stateDir := filepath.Join(daemonDir, "state")
	sup, err := supervisor.NewProcessSupervisor(stateDir, "test-epoch")
	if err != nil {
		t.Fatalf("new supervisor: %v", err)
	}
	sup.SetGracePeriod(150 * time.Millisecond)
	return harness.DriverDeps{
		Config:     &piTestConfigManager{paths: contracts.Paths{DaemonDir: daemonDir, StateDir: stateDir}},
		Supervisor: sup,
	}, daemonDir
}

// writePiMockWrapper 创建轻量级可执行脚本以拉起当前 Go 测试二进制的 TestPiHelperProcess，
// 避免与同包其他测试文件产生 TestMain 入口冲突。
func writePiMockWrapper(t *testing.T, scenario string, traceFile string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("unix shell wrapper test skipped on windows")
	}
	dir := t.TempDir()
	wrapperPath := filepath.Join(dir, "mock-pi")
	script := fmt.Sprintf("#!/bin/sh\nexport ZEPHYR_PI_HELPER_MODE=%q\nexport ZEPHYR_PI_HELPER_TRACE=%q\nexec %q -test.run=^TestPiHelperProcess$ -- \"$@\"\n",
		scenario, traceFile, os.Args[0])
	if err := os.WriteFile(wrapperPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock pi wrapper: %v", err)
	}
	return wrapperPath
}

func readPiTrace(t *testing.T, tracePath string) piMockTraceRecord {
	t.Helper()
	raw, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace file: %v", err)
	}
	var rec piMockTraceRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("unmarshal trace file: %v", err)
	}
	return rec
}

func waitForPiEvent(t *testing.T, ch <-chan contracts.CanonicalEvent, timeout time.Duration, pred func(contracts.CanonicalEvent) bool) contracts.CanonicalEvent {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("events channel closed before expected event arrived")
			}
			if pred(ev) {
				return ev
			}
		case <-deadline:
			t.Fatalf("timed out after %v waiting for expected canonical event", timeout)
		}
	}
}

func snapshotPiDirEntries(root string) string {
	var parts []string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil || rel == "." {
			return nil
		}
		if d.IsDir() {
			parts = append(parts, "D:"+rel)
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			parts = append(parts, "F:"+rel)
			return nil
		}
		parts = append(parts, "F:"+rel+":"+strconv.FormatInt(info.Size(), 10))
		return nil
	})
	return strings.Join(parts, "|")
}
