//go:build darwin

package supervisor

import (
	"fmt"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// darwinStartBSDInfo 与 macOS SDK <sys/proc_info.h> struct proc_bsdinfo 字节级对齐（sizeof == 136）。
type darwinStartBSDInfo struct {
	Flags       uint32
	Status      uint32
	XStatus     uint32
	PID         uint32
	PPID        uint32
	UID         uint32
	GID         uint32
	RUID        uint32
	RGID        uint32
	SVUID       uint32
	SVGID       uint32
	RFU1        uint32
	Comm        [16]byte
	Name        [32]byte
	NFiles      uint32
	PGID        uint32
	PJobC       uint32
	ETDev       uint32
	ETPGID      uint32
	Nice        int32
	StartTVSec  uint64
	StartTVUsec uint64
}

const darwinProcPIDTBSDInfo = 3 // PROC_PIDTBSDINFO

// readProcessStartMarker 通过纯 Go 零子进程的 SYS_PROC_INFO(PROC_PIDTBSDINFO) 读取与 monitor 一致的
// 微秒级启动时间戳标记（`sec:usec`），不受系统 locale 或时区变化影响（P0-01）。
func readProcessStartMarker(pid int) string {
	if pid <= 0 {
		return ""
	}
	var info darwinStartBSDInfo
	r1, _, errno := syscall.Syscall6(
		unix.SYS_PROC_INFO,
		darwinProcInfoCallPIDInfo,
		uintptr(pid),
		darwinProcPIDTBSDInfo,
		0,
		uintptr(unsafe.Pointer(&info)),
		uintptr(unsafe.Sizeof(info)),
	)
	if errno != 0 || r1 < unsafe.Sizeof(info) {
		return ""
	}
	if info.StartTVSec == 0 && info.StartTVUsec == 0 {
		return ""
	}
	return fmt.Sprintf("%d:%d", info.StartTVSec, info.StartTVUsec)
}
