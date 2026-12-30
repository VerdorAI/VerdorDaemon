//go:build unix

package supervisor

import (
	"errors"
	"fmt"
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

// readProcessStartMarker 通过 ps 查询进程精确启动时间戳，供守护进程跨代际重启时校验 PID 是否发生复用。
func readProcessStartMarker(pid int) string {
	if pid <= 0 {
		return ""
	}
	out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "lstart=").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func attachProcessToJob(_ int) (platformJobHandle, error) {
	return nil, nil
}

// GroupProcessIDs 查询受管进程所在平台进程组的全部成员 PID。
// 在 Unix 平台上返回 (nil, false)，由调用方直接通过系统进程组接口（如 Darwin kern.proc.pgrp 或 Linux /proc）查询（design/0101）。
func (s *ProcessSupervisor) GroupProcessIDs(_, _ int) ([]int, bool) {
	return nil, false
}
