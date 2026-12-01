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
	// EPERM means processes exist in that group, just owned differently.
	return errors.Is(err, syscall.EPERM)
}

func killProcessGroup(pgid int, gracePeriod time.Duration) error {
	if pgid <= 0 {
		return nil
	}
	if !isProcessGroupAlive(pgid) {
		return nil
	}

	// Send SIGTERM and SIGHUP to the entire process group (-pgid).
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

	// Escalate to SIGKILL on the whole group.
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("supervisor: sigkill pgid %d: %w", pgid, err)
	}

	// Briefly confirm kernel cleanup of the process group.
	verifyDeadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(verifyDeadline) {
		if !isProcessGroupAlive(pgid) {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

// readProcessStartMarker returns a human-stable start timestamp string from ps
// for PID-reuse verification across daemon restarts.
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
