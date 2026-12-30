//go:build darwin

package supervisor

import (
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// ==============================
// 导出 macOS 文件描述符计数查询（incidents/0019）
// ==============================

// ProcessOpenFDCount 返回指定存活 OS 进程当前实际持有的打开文件描述符数量。
// 在 macOS 上通过纯 Go 无 CGO 的 SYS_PROC_INFO（PROC_PIDLISTFDS）获取实时精确句柄计数，
// 零子进程开销。若进程不存在、无权限或查询失败则返回 (0, false)。
func ProcessOpenFDCount(pid int) (int, bool) {
	if pid <= 0 {
		return 0, false
	}
	estBytes, _, errno := syscall.Syscall6(
		unix.SYS_PROC_INFO,
		darwinProcInfoCallPIDInfo,
		uintptr(pid),
		darwinProcPIDListFDs,
		0,
		0,
		0,
	)
	if errno != 0 {
		return 0, false
	}
	estCount := int(estBytes) / darwinProcFDInfoSize
	if estCount < 0 {
		return 0, false
	}
	// 预留并发增长余量；若首次填满缓冲则倍增槽位重试一次防止高并发 FD 增长被静默截断（P2-03）。
	slots := estCount + 64
	for attempt := 0; attempt < 2; attempt++ {
		buf := make([]uint64, slots)
		bufBytes := uintptr(len(buf) * darwinProcFDInfoSize)
		actualBytes, _, errno := syscall.Syscall6(
			unix.SYS_PROC_INFO,
			darwinProcInfoCallPIDInfo,
			uintptr(pid),
			darwinProcPIDListFDs,
			0,
			uintptr(unsafe.Pointer(&buf[0])),
			bufBytes,
		)
		if errno != 0 {
			return 0, false
		}
		if actualBytes == bufBytes && attempt == 0 && slots < 1<<20 {
			slots *= 2
			continue
		}
		if actualBytes%darwinProcFDInfoSize != 0 {
			return 0, false
		}
		actualCount := int(actualBytes) / darwinProcFDInfoSize
		if actualCount < 0 {
			return 0, false
		}
		return actualCount, true
	}
	return 0, false
}

// ==============================
// 私有 Darwin proc_info 常量
// ==============================

const (
	darwinProcInfoCallPIDInfo = 2 // PROC_INFO_CALL_PIDINFO
	darwinProcPIDListFDs      = 1 // PROC_PIDLISTFDS
	darwinProcFDInfoSize      = 8 // sizeof(struct proc_fdinfo) = int32 + uint32
)
