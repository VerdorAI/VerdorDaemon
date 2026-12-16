//go:build windows

package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"unsafe"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"golang.org/x/sys/windows"
)

// ==============================
// Windows 本机 Named Pipe 对端 PID 与活动控制台交互会话核验（纯 Go，零 CGO）
// ==============================

var (
	modUser32                     = windows.NewLazySystemDLL("user32.dll")
	procOpenInputDesktop          = modUser32.NewProc("OpenInputDesktop")
	procCloseDesktop              = modUser32.NewProc("CloseDesktop")
	procGetUserObjectInformationW = modUser32.NewProc("GetUserObjectInformationW")
)

const uoiName = 2

func extractRawConnPeerIDs(rawConn net.Conn) (pid int32, uid, gid uint32, err error) {
	type fdProvider interface {
		Fd() uintptr
	}
	fdConn, ok := rawConn.(fdProvider)
	if !ok {
		return 0, 0, 0, errors.New("named pipe connection does not expose Fd()")
	}
	var clientPID uint32
	if callErr := windows.GetNamedPipeClientProcessId(windows.Handle(fdConn.Fd()), &clientPID); callErr != nil {
		return 0, 0, 0, fmt.Errorf("GetNamedPipeClientProcessId: %w", callErr)
	}
	return int32(clientPID), 0, 0, nil
}

func verifyOSLocalPeer(_ context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo {
	info := contracts.LocalPeerInfo{
		PID: pid,
		UID: uid,
		GID: gid,
	}
	if pid <= 0 {
		info.RejectReason = "invalid windows peer pid"
		return info
	}

	var sessionID uint32
	if err := windows.ProcessIdToSessionId(uint32(pid), &sessionID); err != nil {
		info.RejectReason = fmt.Sprintf("ProcessIdToSessionId: %v", err)
		return info
	}
	activeConsole := windows.WTSGetActiveConsoleSessionId()
	if sessionID == 0 || activeConsole == 0xFFFFFFFF || sessionID != activeConsole {
		info.RejectReason = fmt.Sprintf("peer session %d is not active console session %d", sessionID, activeConsole)
		return info
	}

	exePath, err := queryWindowsProcessPath(uint32(pid))
	if err != nil {
		info.RejectReason = fmt.Sprintf("query peer image path: %v", err)
		return info
	}
	info.ExecutablePath = exePath
	info.ProcessCommand = exePath

	if isRelayOrTunnelExecutable(exePath) {
		info.RejectReason = fmt.Sprintf("rejected tunnel/relay peer executable %q", exePath)
		return info
	}

	// 检查交互桌面是否为 Default（锁屏/UAC 安全桌面为 Winlogon）。
	locked, deskName := isWindowsDesktopLockedOrSecure()
	info.ScreenLocked = locked
	if locked {
		info.RejectReason = fmt.Sprintf("windows input desktop is not Default (%s)", deskName)
		return info
	}

	info.Verified = true
	info.GraphicalSessionVerified = true
	info.SessionType = "windows_console"
	return info
}

func queryWindowsProcessPath(pid uint32) (string, error) {
	hProc, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return "", err
	}
	defer func() { _ = windows.CloseHandle(hProc) }()

	buf := make([]uint16, windows.MAX_LONG_PATH)
	size := uint32(len(buf))
	if err := windows.QueryFullProcessImageName(hProc, 0, &buf[0], &size); err != nil {
		return "", err
	}
	return windows.UTF16ToString(buf[:size]), nil
}

func isWindowsDesktopLockedOrSecure() (bool, string) {
	const desktopReadObjects = 0x0001
	r1, _, _ := procOpenInputDesktop.Call(0, 0, desktopReadObjects)
	if r1 == 0 {
		// 处于 UAC/安全桌面时低权限进程 OpenInputDesktop 失败，必须 fail-closed 视作锁定。
		return true, "unavailable"
	}
	defer func() { _, _, _ = procCloseDesktop.Call(r1) }()

	var nameBuf [128]uint16
	var needed uint32
	ok, _, _ := procGetUserObjectInformationW.Call(
		r1,
		uoiName,
		uintptr(unsafe.Pointer(&nameBuf[0])),
		uintptr(len(nameBuf)*2),
		uintptr(unsafe.Pointer(&needed)),
	)
	if ok == 0 {
		return true, "unknown"
	}
	desk := windows.UTF16ToString(nameBuf[:])
	return !strings.EqualFold(strings.TrimSpace(desk), "Default"), desk
}
