//go:build darwin

package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"golang.org/x/sys/unix"
)

// ==============================
// macOS Darwin 本机 UDS 对端凭据与 Aqua 控制台核验（纯 Go，零 CGO）
// ==============================

func extractRawConnPeerIDs(rawConn net.Conn) (pid int32, uid, gid uint32, err error) {
	sc, ok := rawConn.(syscall.Conn)
	if !ok {
		return 0, 0, 0, errors.New("connection does not expose syscall.Conn")
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return 0, 0, 0, fmt.Errorf("syscall conn: %w", err)
	}
	var (
		peerPID  int
		xucred   *unix.Xucred
		innerErr error
	)
	if ctrlErr := rc.Control(func(fd uintptr) {
		peerPID, innerErr = unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
		if innerErr != nil {
			return
		}
		xucred, innerErr = unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
	}); ctrlErr != nil {
		return 0, 0, 0, fmt.Errorf("socket control: %w", ctrlErr)
	}
	if innerErr != nil {
		return 0, 0, 0, fmt.Errorf("local peercred: %w", innerErr)
	}
	if xucred == nil {
		return 0, 0, 0, errors.New("empty LOCAL_PEERCRED xucred")
	}
	var primaryGID uint32
	if xucred.Ngroups > 0 {
		primaryGID = xucred.Groups[0]
	}
	return int32(peerPID), xucred.Uid, primaryGID, nil
}

func verifyOSLocalPeer(ctx context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo {
	info := contracts.LocalPeerInfo{
		PID: pid,
		UID: uid,
		GID: gid,
	}
	if pid <= 0 {
		info.RejectReason = "invalid peer pid"
		return info
	}
	if int(uid) != os.Getuid() {
		info.RejectReason = fmt.Sprintf("peer uid %d does not match daemon uid %d", uid, os.Getuid())
		return info
	}

	exePath, hasSSHParent, err := inspectDarwinProcessAncestry(ctx, pid)
	if err != nil {
		info.RejectReason = fmt.Sprintf("inspect peer process: %v", err)
		return info
	}
	info.ExecutablePath = exePath
	info.ProcessCommand = exePath

	if isRelayOrTunnelExecutable(exePath) {
		info.RejectReason = fmt.Sprintf("rejected tunnel/relay peer executable %q", exePath)
		return info
	}
	if hasSSHParent {
		info.RejectReason = "rejected peer spawned inside remote ssh session"
		return info
	}

	onConsole, screenLocked, sessErr := inspectDarwinConsoleSession(ctx, uid)
	if sessErr != nil {
		info.RejectReason = fmt.Sprintf("inspect macOS console session: %v", sessErr)
		return info
	}
	info.ScreenLocked = screenLocked
	if !onConsole {
		info.RejectReason = "user does not hold active local macOS Aqua console session"
		return info
	}
	if screenLocked {
		info.RejectReason = "macOS console screen is locked"
		return info
	}

	info.Verified = true
	info.GraphicalSessionVerified = true
	info.SessionType = "macos_aqua"
	return info
}

func inspectDarwinProcessAncestry(ctx context.Context, pid int32) (exePath string, hasSSHParent bool, err error) {
	cur := pid
	for depth := 0; depth < 16 && cur > 1; depth++ {
		out, cmdErr := exec.CommandContext(ctx, "/bin/ps", "-p", strconv.Itoa(int(cur)), "-o", "ppid=,comm=").Output()
		if cmdErr != nil {
			if depth == 0 {
				return "", false, cmdErr
			}
			break
		}
		line := strings.TrimSpace(string(out))
		fields := strings.Fields(line)
		if len(fields) < 2 {
			if depth == 0 {
				return "", false, fmt.Errorf("unexpected ps output %q", line)
			}
			break
		}
		ppid64, parseErr := strconv.ParseInt(fields[0], 10, 32)
		comm := strings.TrimSpace(strings.TrimPrefix(line, fields[0]))
		if depth == 0 {
			exePath = comm
		} else if isRelayOrTunnelExecutable(comm) {
			hasSSHParent = true
		}
		if parseErr != nil || int32(ppid64) <= 1 || int32(ppid64) == cur {
			break
		}
		cur = int32(ppid64)
	}
	if strings.TrimSpace(exePath) == "" {
		return "", false, errors.New("empty peer executable path")
	}
	return exePath, hasSSHParent, nil
}

func inspectDarwinConsoleSession(ctx context.Context, uid uint32) (onConsole bool, screenLocked bool, err error) {
	out, cmdErr := exec.CommandContext(ctx, "/usr/sbin/ioreg", "-n", "Root", "-d1").Output()
	if cmdErr != nil {
		return false, false, cmdErr
	}
	text := string(out)
	screenLocked = strings.Contains(text, `"IOConsoleLocked" = Yes`)
	uidToken := fmt.Sprintf(`"kCGSSessionUserIDKey"=%d`, uid)
	// 检查 IOConsoleUsers 条目内是否同时存在当前 UID、本地控制台标记与登录完成标记。
	for _, line := range strings.Split(text, "\n") {
		if !strings.Contains(line, `"IOConsoleUsers"`) && !strings.Contains(line, `kCGSSessionOnConsoleKey`) {
			continue
		}
		if strings.Contains(line, uidToken) &&
			strings.Contains(line, `"kCGSSessionOnConsoleKey"=Yes`) &&
			strings.Contains(line, `"kCGSessionLoginDoneKey"=Yes`) {
			onConsole = true
			break
		}
	}
	return onConsole, screenLocked, nil
}
