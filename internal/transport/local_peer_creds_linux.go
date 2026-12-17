//go:build linux

package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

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

	sessType, locked, ok, reason := inspectLinuxLogindSession(ctx, pid, uid)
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

func inspectLinuxLogindSession(ctx context.Context, pid int32, uid uint32) (sessionType string, locked bool, ok bool, reason string) {
	return inspectLinuxLogindSessionIn(ctx, "/proc", "/run/systemd/sessions", pid, uid, queryLogindLockedHint)
}

func inspectLinuxLogindSessionIn(
	ctx context.Context,
	procRoot string,
	sessionsDir string,
	pid int32,
	uid uint32,
	lockedHintProbe func(ctx context.Context, sid string) (bool, bool),
) (sessionType string, locked bool, ok bool, reason string) {
	sid := extractLinuxSessionIDIn(procRoot, pid)
	if sid != "" {
		return evaluateLogindSessionFile(ctx, sessionsDir, sid, uid, lockedHintProbe)
	}

	// KDE Plasma Wayland / GNOME Wayland 等现代桌面中，桌面应用由 systemd --user 拉起，
	// 位于 user@<uid>.service/app.slice，不归属任何 session-<sid>.scope 且 /proc/<pid>/sessionid 为未设置（4294967295）。
	// 在确认对端属于当前用户 slice 且无 SSH 祖先的前提下，检索该 UID 当前处于活跃态的本地图形会话。
	if !belongsToLinuxUserSliceIn(procRoot, pid, uid) {
		return "", false, false, "peer process is not bound to a systemd-logind graphical session"
	}
	return findActiveUserGraphicalSessionIn(ctx, sessionsDir, uid, lockedHintProbe)
}

func evaluateLogindSessionFile(
	ctx context.Context,
	sessionsDir string,
	sid string,
	uid uint32,
	lockedHintProbe func(ctx context.Context, sid string) (bool, bool),
) (sessionType string, locked bool, ok bool, reason string) {
	sessionFile := filepath.Join(sessionsDir, sid)
	raw, err := os.ReadFile(sessionFile)
	if err != nil {
		return "", false, false, fmt.Sprintf("cannot inspect logind session %q: %v", sid, err)
	}
	kv := parseLogindSessionKV(string(raw))
	if kv["UID"] != "" && kv["UID"] != strconv.FormatUint(uint64(uid), 10) {
		return "", false, false, fmt.Sprintf("logind session UID %s mismatch", kv["UID"])
	}
	if isLogindSessionRemote(kv) {
		return "", false, false, "logind session is marked remote"
	}
	if !isLogindSessionActive(kv) {
		return "", false, false, fmt.Sprintf("logind session %q is not active (STATE=%s)", sid, kv["STATE"])
	}
	locked = kv["LOCKED_HINT"] == "1" || strings.EqualFold(kv["LOCKED_HINT"], "yes") || strings.EqualFold(kv["LOCKED_HINT"], "true")
	if !locked && lockedHintProbe != nil {
		if probedLocked, probedOK := lockedHintProbe(ctx, sid); probedOK && probedLocked {
			locked = true
		}
	}
	switch strings.ToLower(kv["TYPE"]) {
	case "wayland":
		return "linux_wayland", locked, true, ""
	case "x11":
		return "linux_x11", locked, true, ""
	default:
		return "", locked, false, fmt.Sprintf("logind session %q type %q is not graphical x11/wayland", sid, kv["TYPE"])
	}
}

func findActiveUserGraphicalSessionIn(
	ctx context.Context,
	sessionsDir string,
	uid uint32,
	lockedHintProbe func(ctx context.Context, sid string) (bool, bool),
) (sessionType string, locked bool, ok bool, reason string) {
	entries, err := os.ReadDir(sessionsDir)
	if err != nil {
		return "", false, false, fmt.Sprintf("cannot scan logind sessions dir: %v", err)
	}
	var lockedFallbackType string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".ref") {
			continue
		}
		st, isLocked, matched, _ := evaluateLogindSessionFile(ctx, sessionsDir, name, uid, lockedHintProbe)
		if !matched {
			continue
		}
		if !isLocked {
			return st, false, true, ""
		}
		if lockedFallbackType == "" {
			lockedFallbackType = st
		}
	}
	if lockedFallbackType != "" {
		return lockedFallbackType, true, true, ""
	}
	return "", false, false, fmt.Sprintf("no active local graphical logind session found for uid %d", uid)
}

func parseLogindSessionKV(raw string) map[string]string {
	kv := make(map[string]string)
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k, v, found := strings.Cut(line, "="); found {
			kv[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return kv
}

func isLogindSessionRemote(kv map[string]string) bool {
	if kv["REMOTE"] == "1" || strings.EqualFold(kv["REMOTE"], "yes") || strings.EqualFold(kv["REMOTE"], "true") {
		return true
	}
	return strings.TrimSpace(kv["REMOTE_HOST"]) != ""
}

func isLogindSessionActive(kv map[string]string) bool {
	// 现代 systemd-logind（session_save）仅写入 STATE=active 而不写 ACTIVE=；兼容两种格式。
	if strings.EqualFold(kv["STATE"], "active") {
		return true
	}
	return kv["ACTIVE"] == "1" || strings.EqualFold(kv["ACTIVE"], "yes") || strings.EqualFold(kv["ACTIVE"], "true")
}

func belongsToLinuxUserSliceIn(procRoot string, pid int32, uid uint32) bool {
	raw, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(int(pid)), "cgroup"))
	if err != nil {
		return false
	}
	uidStr := strconv.FormatUint(uint64(uid), 10)
	serviceToken := "user@" + uidStr + ".service"
	sliceToken := "user-" + uidStr + ".slice"
	text := string(raw)
	return strings.Contains(text, serviceToken) || strings.Contains(text, sliceToken)
}

func queryLogindLockedHint(ctx context.Context, sid string) (bool, bool) {
	if strings.TrimSpace(sid) == "" {
		return false, false
	}
	probeCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	out, err := exec.CommandContext(probeCtx, "loginctl", "show-session", sid, "-p", "LockedHint", "--value").Output()
	if err != nil {
		return false, false
	}
	val := strings.TrimSpace(string(out))
	if val == "" {
		return false, false
	}
	return strings.EqualFold(val, "yes") || val == "1" || strings.EqualFold(val, "true"), true
}

func extractLinuxSessionIDIn(procRoot string, pid int32) string {
	// 优先从 /proc/<pid>/cgroup 解析 session-<sid>.scope，兼容用户态 systemd 与传统 loginuid/sessionid。
	if raw, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(int(pid)), "cgroup")); err == nil {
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
	if raw, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(int(pid)), "sessionid")); err == nil {
		sid := strings.TrimSpace(string(raw))
		if sid != "" && sid != "4294967295" {
			return sid
		}
	}
	return ""
}
