//go:build unix

package supervisor

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// ==============================
// Unix 平台进程组与信号实现
// ==============================

func configureCommand(cmd *exec.Cmd, withControllingTTY bool) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setsid = true
	if withControllingTTY {
		cmd.SysProcAttr.Setctty = true
	}
}

func resolvePGID(pid int) int {
	if pid <= 0 {
		return 0
	}
	pgid, err := syscall.Getpgid(pid)
	if err != nil || pgid <= 0 {
		return pid
	}
	return pgid
}

func isProcessGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	if err == nil {
		return true
	}
	// EPERM 表明目标进程组内仍有进程存在，只是当前用户无权发信号。
	return errors.Is(err, syscall.EPERM)
}

func killProcessGroup(pgid int, gracePeriod time.Duration) error {
	if pgid <= 0 {
		return nil
	}
	if !isProcessGroupAlive(pgid) {
		return nil
	}

	// 向整组进程（-pgid）同时投递 SIGTERM 与 SIGHUP 触发优雅退出。
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	_ = syscall.Kill(-pgid, syscall.SIGHUP)

	if gracePeriod <= 0 {
		gracePeriod = DefaultGracePeriod
	}

	deadline := time.Now().Add(gracePeriod)
	for time.Now().Before(deadline) {
		if !isProcessGroupAlive(pgid) {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 宽限期耗尽仍存活时，向整组升级发送 SIGKILL。
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("supervisor: sigkill pgid %d: %w", pgid, err)
	}

	// 短暂轮询确认内核完成进程组回收。
	verifyDeadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(verifyDeadline) {
		if !isProcessGroupAlive(pgid) {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

// readLegacyPSLStartMarker 仅用于兼容历史旧版守护进程写入的 `ps -o lstart=` 启动时间戳字符串，
// 固定 LC_ALL=C 避免受系统语言环境干扰。
func readLegacyPSLStartMarker(pid int) string {
	if pid <= 0 {
		return ""
	}
	cmd := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "lstart=")
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func verifyProcessIdentity(pid, expectedPGID int, expectedMarker string) bool {
	if pid <= 0 || expectedMarker == "" {
		return false
	}
	if expectedPGID > 0 {
		if curPGID, err := syscall.Getpgid(pid); err != nil || curPGID != expectedPGID {
			return false
		}
	}
	if cur := readProcessStartMarker(pid); cur != "" {
		if cur == expectedMarker {
			return true
		}
	}
	// 兼容从旧版升级前留存的空格分隔 `ps lstart` 格式，同样严守正向匹配。
	if strings.Contains(expectedMarker, " ") {
		if legacy := readLegacyPSLStartMarker(pid); legacy != "" && legacy == expectedMarker {
			return true
		}
	}
	return false
}

func killVerifiedProcessGroup(pid, pgid int, expectedMarker string, gracePeriod time.Duration) error {
	if pgid <= 0 {
		return nil
	}
	if pid > 0 && expectedMarker != "" && !verifyProcessIdentity(pid, pgid, expectedMarker) {
		return nil
	}
	return killProcessGroup(pgid, gracePeriod)
}

func attachProcessToJob(_ int) (platformJobHandle, error) {
	return nil, nil
}

// GroupProcessIDs 查询受管进程所在平台进程组的全部成员 PID。
// 在 Unix 平台上返回 (nil, false)，由调用方直接通过系统进程组接口（如 Darwin kern.proc.pgrp 或 Linux /proc）查询（design/0101）。
func (s *ProcessSupervisor) GroupProcessIDs(_, _ int) ([]int, bool) {
	return nil, false
}

// GroupProcessIDsWithStatus 查询受管进程所在平台进程组成员并报告是否发生上限截断。
func (s *ProcessSupervisor) GroupProcessIDsWithStatus(_, _ int) ([]int, bool, bool) {
	return nil, false, false
}
