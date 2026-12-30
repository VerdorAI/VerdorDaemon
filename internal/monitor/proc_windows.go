//go:build windows

package monitor

import (
	"fmt"
	"os"
	"runtime"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"
)

// ==============================
// 私有 Windows 纯 Go 零 CGO 进程采样实现（design/0101 & spec/0010）
// ==============================

var (
	winKernel32DLL              = windows.NewLazySystemDLL("kernel32.dll")
	procGlobalMemoryStatusEx    = winKernel32DLL.NewProc("GlobalMemoryStatusEx")
	procK32GetProcessMemoryInfo = winKernel32DLL.NewProc("K32GetProcessMemoryInfo")

	winHostOnce sync.Once
	winMemTotal uint64
)

type winMemoryStatusEx struct {
	Length               uint32
	MemoryLoad           uint32
	TotalPhys            uint64
	AvailPhys            uint64
	TotalPageFile        uint64
	AvailPageFile        uint64
	TotalVirtual         uint64
	AvailVirtual         uint64
	AvailExtendedVirtual uint64
}

type winProcessMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

func initWindowsHostStatic() {
	winHostOnce.Do(func() {
		var ms winMemoryStatusEx
		ms.Length = uint32(unsafe.Sizeof(ms))
		r1, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&ms)))
		if r1 != 0 {
			winMemTotal = ms.TotalPhys
		}
	})
}

type windowsProcessInspector struct{}

func newOSProcessInspector() osProcessInspector {
	initWindowsHostStatic()
	return &windowsProcessInspector{}
}

func (w *windowsProcessInspector) HostInfo() hostStaticInfo {
	initWindowsHostStatic()
	cores := runtime.NumCPU()
	if cores < 0 {
		cores = 0
	}
	return hostStaticInfo{
		OS:               "windows",
		Arch:             runtime.GOARCH,
		LogicalCPUCores:  uint32(cores),
		TotalMemoryBytes: winMemTotal,
	}
}

func (w *windowsProcessInspector) DaemonPGID() int {
	return os.Getpid()
}

func (w *windowsProcessInspector) SamplePID(pid int, frame *osFrameCache) (osProcSample, bool) {
	if pid <= 0 {
		return osProcSample{}, false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return osProcSample{}, false
	}
	defer windows.CloseHandle(h)

	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return osProcSample{}, false
	}

	var pmc winProcessMemoryCounters
	pmc.CB = uint32(unsafe.Sizeof(pmc))
	var rssBytes uint64
	if r1, _, _ := procK32GetProcessMemoryInfo.Call(
		uintptr(h),
		uintptr(unsafe.Pointer(&pmc)),
		uintptr(pmc.CB),
	); r1 != 0 {
		rssBytes = uint64(pmc.WorkingSetSize)
	}

	frame = ensureWindowsProcessSnapshot(frame)
	ppid := frame.ppidByPID[pid]
	threads := frame.threadsByPID[pid]

	total100ns := winFiletimeToUint64(user) + winFiletimeToUint64(kernel)
	return osProcSample{
		PID:             pid,
		PPID:            ppid,
		PGID:            pid,
		StartTimeMarker: fmt.Sprintf("%d:%d", creation.HighDateTime, creation.LowDateTime),
		StartedUnixMs:   creation.Nanoseconds() / 1e6,
		CPUTimeSeconds:  float64(total100ns) / 1e7,
		RSSBytes:        rssBytes,
		ThreadCount:     threads,
		OpenFDs:         -1,
	}, true
}

func (w *windowsProcessInspector) GroupPIDs(_ int, _ *osFrameCache) []int {
	// Windows 下受管进程组由 Sampler 经 supervisor.GroupProcessIDs(pid, pgid) 查询 Job Object 成员。
	return nil
}

func (w *windowsProcessInspector) DescendantPIDsByPPID(rootPID int, frame *osFrameCache) []int {
	if rootPID <= 0 {
		return nil
	}
	frame = ensureWindowsProcessSnapshot(frame)
	return collectDescendantsFromPPIDMap(rootPID, frame.ppidChildren)
}

func ensureWindowsProcessSnapshot(frame *osFrameCache) *osFrameCache {
	if frame == nil {
		frame = newOSFrameCache()
	}
	if frame.tableLoaded {
		return frame
	}
	frame.tableLoaded = true
	frame.ppidChildren = make(map[int][]int)
	frame.ppidByPID = make(map[int]int)
	frame.threadsByPID = make(map[int]int32)

	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return frame
	}
	defer windows.CloseHandle(snap)

	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := windows.Process32First(snap, &entry); err != nil {
		return frame
	}
	for {
		pid := int(entry.ProcessID)
		ppid := int(entry.ParentProcessID)
		if pid > 0 {
			frame.ppidByPID[pid] = ppid
			frame.threadsByPID[pid] = int32(entry.Threads)
			if ppid > 0 && ppid != pid {
				frame.ppidChildren[ppid] = append(frame.ppidChildren[ppid], pid)
			}
		}
		if err := windows.Process32Next(snap, &entry); err != nil {
			break
		}
	}
	return frame
}

func winFiletimeToUint64(ft windows.Filetime) uint64 {
	return uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime)
}
