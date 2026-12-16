//go:build linux

package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"golang.org/x/sys/unix"
)

// ==============================
// Linux 本机 UDS SO_PEERCRED 与 systemd-logind 图形座席核验（纯 Go，零 CGO）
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
		ucred    *unix.Ucred
		innerErr error
	)
	if ctrlErr := rc.Control(func(fd uintptr) {
		ucred, innerErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); ctrlErr != nil {
		return 0, 0, 0, fmt.Errorf("socket control: %w", ctrlErr)
	}
	if innerErr != nil {
		return 0, 0, 0, fmt.Errorf("SO_PEERCRED: %w", innerErr)
	}
	if ucred == nil {
		return 0, 0, 0, errors.New("empty SO_PEERCRED")
	}
	return ucred.Pid, ucred.Uid, ucred.Gid, nil
}

func verifyOSLocalPeer(_ context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo {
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

	exeLink := fmt.Sprintf("/proc/%d/exe", pid)
	exePath, err := os.Readlink(exeLink)
	if err != nil {
		info.RejectReason = fmt.Sprintf("read peer exe %s: %v", exeLink, err)
		return info
	}
	exePath = strings.TrimSuffix(exePath, " (deleted)")
	info.ExecutablePath = exePath
	info.ProcessCommand = exePath

	if isRelayOrTunnelExecutable(exePath) {
		info.RejectReason = fmt.Sprintf("rejected tunnel/relay peer executable %q", exePath)
		return info
	}
	if hasLinuxSSHAncestor(pid) {
		info.RejectReason = "rejected peer spawned inside ssh session"
		return info
	}

	sessType, locked, ok, reason := inspectLinuxLogindSession(pid, uid)
	info.SessionType = sessType
	info.ScreenLocked = locked
	if !ok {
		info.RejectReason = reason
		return info
	}
	if locked {
		info.RejectReason = "linux graphical session is locked"
		return info
	}

	info.Verified = true
	info.GraphicalSessionVerified = true
	return info
}

func hasLinuxSSHAncestor(pid int32) bool {
	cur := pid
	for depth := 0; depth < 16 && cur > 1; depth++ {
		if depth > 0 {
			if exe, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", cur)); err == nil {
				if isRelayOrTunnelExecutable(strings.TrimSuffix(exe, " (deleted)")) {
					return true
				}
			}
		}
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", cur))
		if err != nil {
			break
		}
		text := string(raw)
		rparen := strings.LastIndexByte(text, ')')
		if rparen < 0 || rparen+2 >= len(text) {
			break
		}
		fields := strings.Fields(text[rparen+2:])
		if len(fields) < 2 {
			break
		}
		ppid64, parseErr := strconv.ParseInt(fields[1], 10, 32)
		if parseErr != nil || int32(ppid64) <= 1 || int32(ppid64) == cur {
			break
		}
		cur = int32(ppid64)
	}
	return false
}

func inspectLinuxLogindSession(pid int32, uid uint32) (sessionType string, locked bool, ok bool, reason string) {
	sid := extractLinuxSessionID(pid)
	if sid == "" {
		return "", false, false, "peer process is not bound to a systemd-logind graphical session"
	}
	sessionFile := filepath.Join("/run/systemd/sessions", sid)
	raw, err := os.ReadFile(sessionFile)
	if err != nil {
		return "", false, false, fmt.Sprintf("cannot inspect logind session %q: %v", sid, err)
	}
	kv := make(map[string]string)
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k, v, found := strings.Cut(line, "="); found {
			kv[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	if kv["UID"] != "" && kv["UID"] != strconv.FormatUint(uint64(uid), 10) {
		return "", false, false, fmt.Sprintf("logind session UID %s mismatch", kv["UID"])
	}
	if strings.EqualFold(kv["REMOTE"], "yes") || strings.EqualFold(kv["REMOTE"], "true") {
		return "", false, false, "logind session is marked remote"
	}
	if kv["ACTIVE"] != "1" && !strings.EqualFold(kv["ACTIVE"], "yes") {
		return "", false, false, fmt.Sprintf("logind session %q is not active (STATE=%s)", sid, kv["STATE"])
	}
	locked = kv["LOCKED_HINT"] == "1" || strings.EqualFold(kv["LOCKED_HINT"], "yes")
	switch strings.ToLower(kv["TYPE"]) {
	case "wayland":
		return "linux_wayland", locked, true, ""
	case "x11":
		return "linux_x11", locked, true, ""
	default:
		return "", locked, false, fmt.Sprintf("logind session %q type %q is not graphical x11/wayland", sid, kv["TYPE"])
	}
}

func extractLinuxSessionID(pid int32) string {
	// 优先从 /proc/<pid>/cgroup 解析 session-<sid>.scope，兼容用户态 systemd 与传统 loginuid/sessionid。
	if raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid)); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			idx := strings.Index(line, "session-")
			if idx < 0 {
				continue
			}
			rest := line[idx+len("session-"):]
			if end := strings.Index(rest, ".scope"); end > 0 {
				return rest[:end]
			}
		}
	}
	if raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/sessionid", pid)); err == nil {
		sid := strings.TrimSpace(string(raw))
		if sid != "" && sid != "4294967295" {
			return sid
		}
	}
	return ""
}
