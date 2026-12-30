//go:build windows

package monitor

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// ==============================
// 私有 Windows 纯 Go 零 CGO 进程采样实现（design/0101 & spec/0010）
// ==============================

const (
	winProcessInfoClassVMCounters = 3      // ProcessVmCounters（NtQueryInformationProcess）
	winAllProcessorGroups         = 0xFFFF // ALL_PROCESSOR_GROUPS（GetActiveProcessorCount）
	winStillActiveExitCode        = 259    // STILL_ACTIVE
)

var (
	winKernel32DLL              = windows.NewLazySystemDLL("kernel32.dll")
	winNtdllDLL                 = windows.NewLazySystemDLL("ntdll.dll")
	procGlobalMemoryStatusEx    = winKernel32DLL.NewProc("GlobalMemoryStatusEx")
	procK32GetProcessMemoryInfo = winKernel32DLL.NewProc("K32GetProcessMemoryInfo")
	procGetProcessHandleCount   = winKernel32DLL.NewProc("GetProcessHandleCount")
	procGetActiveProcessorCount = winKernel32DLL.NewProc("GetActiveProcessorCount")
	procNtQueryInformationProc  = winNtdllDLL.NewProc("NtQueryInformationProcess")

	winHostOnce     sync.Once
	winMemTotal     uint64
	winLogicalCores uint32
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

// winProcessMemoryCounters 与 Win32 psapi.h 中 PROCESS_MEMORY_COUNTERS 字节级对齐（64 位 72B / 32 位 40B）。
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

// winProcessMemoryCountersEx2 与 Win32 psapi.h 中 PROCESS_MEMORY_COUNTERS_EX2 字节级对齐（64 位 96B / 32 位 56B）。
// Windows 10/11 22H2+（2023-09 累积更新起）支持直接返回与任务管理器一致的 PrivateWorkingSetSize。
type winProcessMemoryCountersEx2 struct {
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
	PrivateUsage               uintptr
	PrivateWorkingSetSize      uintptr
	SharedCommitUsage          uint64
}

// winVMCountersEx2 与 NT 内核 ntpsapi.h 中 VM_COUNTERS_EX2 字节级对齐（64 位 112B / 32 位 56B）。
// 兼容 Windows 8.1 及全部 Windows 10/11 版本，作为较旧 Windows 版本未支持 PROCESS_MEMORY_COUNTERS_EX2 时的无损回退。
type winVMCountersEx2 struct {
	PeakVirtualSize            uintptr
	VirtualSize                uintptr
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
	PrivateUsage               uintptr
	PrivateWorkingSetSize      uintptr
	SharedCommitUsage          uintptr
}

func initWindowsHostStatic() {
	winHostOnce.Do(func() {
		var ms winMemoryStatusEx
		ms.Length = uint32(unsafe.Sizeof(ms))
		r1, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&ms)))
		if r1 != 0 {
			winMemTotal = ms.TotalPhys
		}
		// 优先调用 GetActiveProcessorCount(ALL_PROCESSOR_GROUPS) 跨越 >64 核 Processor Groups
		// 且不受进程 CPU Affinity 限制，确保整机逻辑核分母准确（P1-03）。
		if procGetActiveProcessorCount.Find() == nil {
			if cnt, _, _ := procGetActiveProcessorCount.Call(winAllProcessorGroups); cnt > 0 && cnt <= math.MaxUint32 {
				winLogicalCores = uint32(cnt)
			}
		}
		if winLogicalCores == 0 {
			if c := runtime.NumCPU(); c > 0 {
				winLogicalCores = uint32(c)
			}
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
	return hostStaticInfo{
		OS:               "windows",
		Arch:             runtime.GOARCH,
		LogicalCPUCores:  winLogicalCores,
		TotalMemoryBytes: winMemTotal,
		MemoryMetricKind: memMetricKindPrivateWorkingSet,
	}
}

func (w *windowsProcessInspector) DaemonPGID() int {
	return os.Getpid()
}

func (w *windowsProcessInspector) SamplePID(pid int, frame *osFrameCache, needFD bool) (osProcSample, bool) {
	if pid <= 0 {
		return osProcSample{}, false
	}

	var (
		h           windows.Handle
		shouldClose bool
		hasSync     bool
	)
	if pid == os.Getpid() {
		// 自采样自身进程使用伪句柄，避免额外打开内核句柄造成 +1 观察者效应（P2-09）。
		h = windows.CurrentProcess()
	} else {
		var err error
		h, err = windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION|windows.SYNCHRONIZE, false, uint32(pid))
		if err == nil {
			hasSync = true
			shouldClose = true
		} else {
			h, err = windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
			if err != nil {
				return osProcSample{}, false
			}
			shouldClose = true
		}
	}
	if shouldClose {
		defer windows.CloseHandle(h)
	}

	// 严格存活判定：优先以 SYNCHRONIZE 零超时等待检查，回退 GetExitCodeProcess==STILL_ACTIVE（P1-12）。
	if shouldClose {
		if hasSync {
			ev, wErr := windows.WaitForSingleObject(h, 0)
			if wErr != nil || ev != uint32(windows.WAIT_TIMEOUT) {
				return osProcSample{}, false
			}
		} else {
			var exitCode uint32
			if err := windows.GetExitCodeProcess(h, &exitCode); err != nil || exitCode != winStillActiveExitCode {
				return osProcSample{}, false
			}
		}
	}

	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return osProcSample{}, false
	}
	sampledAt := time.Now()

	memBytes, memKind, memOK := queryWindowsProcessMemoryBytes(h)
	if frame != nil && memOK && memKind != memMetricKindPrivateWorkingSet {
		frame.tablePartial = true
	}

	openFDs := int32(-1)
	if needFD {
		openFDs = queryWindowsProcessHandleCount(h)
	}

	frame = ensureWindowsProcessSnapshot(frame)
	creation100ns := winFiletimeToUint64(creation)
	if frame != nil && frame.creationChecked != nil && frame.creationChecked[pid] {
		if prevCT := frame.creation100nsByPID[pid]; prevCT > 0 && prevCT != creation100ns {
			// 帧内发生 PID 复用冲突：丢弃本次脏采样防止身份错配（P1-11）。
			return osProcSample{}, false
		}
	}
	cacheWindowsCreationTime(frame, pid, creation100ns)

	ppid := frame.ppidByPID[pid]
	threads := frame.threadsByPID[pid]
	comm := frame.commByPID[pid]

	total100ns := winFiletimeToUint64(user) + winFiletimeToUint64(kernel)
	return osProcSample{
		PID:              pid,
		PPID:             ppid,
		PGID:             pid,
		StartTimeMarker:  fmt.Sprintf("%d:%d", creation.HighDateTime, creation.LowDateTime),
		StartedUnixMs:    creation.Nanoseconds() / 1e6,
		CPUTimeSeconds:   float64(total100ns) / 1e7,
		CPUTimeValid:     true,
		RSSBytes:         memBytes,
		MemoryAvailable:  memOK,
		MemoryMetricKind: memKind,
		ThreadCount:      threads,
		OpenFDs:          openFDs,
		Comm:             comm,
		SampledAt:        sampledAt,
	}, true
}

func (w *windowsProcessInspector) GroupPIDs(_ int, _ *osFrameCache) []int {
	// Windows 下受管进程组由 Sampler 经 supervisor.GroupProcessIDsWithStatus(pid, pgid) 查询 Job Object 成员。
	return nil
}

func (w *windowsProcessInspector) DescendantPIDsByPPID(rootPID int, frame *osFrameCache) []int {
	if rootPID <= 0 {
		return nil
	}
	frame = ensureWindowsProcessSnapshot(frame)
	desc, partial := collectDescendantsWithCreationGuard(rootPID, frame.ppidChildren, func(pid int) (uint64, bool) {
		return lookupWindowsCreationTime(pid, frame)
	})
	if partial && frame != nil {
		frame.tablePartial = true
	}
	return desc
}

// queryWindowsProcessMemoryBytes 按三级优先级采集单进程私有物理内存（与 Windows 任务管理器「内存」列一致），
// 并明确返回命中的口径与可读性（P1-13）：
//  1. 公开 Win32 K32GetProcessMemoryInfo(PROCESS_MEMORY_COUNTERS_EX2).PrivateWorkingSetSize（Win10/11 22H2+）；
//  2. 原生 ntdll!NtQueryInformationProcess(ProcessVmCounters, VM_COUNTERS_EX2).PrivateWorkingSetSize（Win8.1+ 全系）；
//  3. 兜底回退 K32GetProcessMemoryInfo(PROCESS_MEMORY_COUNTERS).WorkingSetSize（标注 "rss" 降级）。
func queryWindowsProcessMemoryBytes(h windows.Handle) (bytes uint64, metricKind string, ok bool) {
	var pmcEx2 winProcessMemoryCountersEx2
	pmcEx2.CB = uint32(unsafe.Sizeof(pmcEx2))
	if r1, _, _ := procK32GetProcessMemoryInfo.Call(
		uintptr(h),
		uintptr(unsafe.Pointer(&pmcEx2)),
		uintptr(pmcEx2.CB),
	); r1 != 0 {
		if pmcEx2.PrivateWorkingSetSize > 0 || pmcEx2.WorkingSetSize == 0 {
			return uint64(pmcEx2.PrivateWorkingSetSize), memMetricKindPrivateWorkingSet, true
		}
	}

	if procNtQueryInformationProc.Find() == nil {
		var vmEx2 winVMCountersEx2
		var retLen uint32
		r1, _, _ := procNtQueryInformationProc.Call(
			uintptr(h),
			winProcessInfoClassVMCounters,
			uintptr(unsafe.Pointer(&vmEx2)),
			unsafe.Sizeof(vmEx2),
			uintptr(unsafe.Pointer(&retLen)),
		)
		minNeeded := uint32(unsafe.Offsetof(vmEx2.PrivateWorkingSetSize) + unsafe.Sizeof(vmEx2.PrivateWorkingSetSize))
		if int32(r1) >= 0 && retLen >= minNeeded {
			return uint64(vmEx2.PrivateWorkingSetSize), memMetricKindPrivateWorkingSet, true
		}
	}

	var pmc winProcessMemoryCounters
	pmc.CB = uint32(unsafe.Sizeof(pmc))
	if r1, _, _ := procK32GetProcessMemoryInfo.Call(
		uintptr(h),
		uintptr(unsafe.Pointer(&pmc)),
		uintptr(pmc.CB),
	); r1 != 0 {
		return uint64(pmc.WorkingSetSize), memMetricKindRSS, true
	}
	return 0, "", false
}

func queryWindowsProcessHandleCount(h windows.Handle) int32 {
	if procGetProcessHandleCount.Find() != nil {
		return -1
	}
	var handleCount uint32
	if r1, _, _ := procGetProcessHandleCount.Call(
		uintptr(h),
		uintptr(unsafe.Pointer(&handleCount)),
	); r1 != 0 && handleCount <= math.MaxInt32 {
		return int32(handleCount)
	}
	return -1
}

func cacheWindowsCreationTime(frame *osFrameCache, pid int, creation100ns uint64) {
	if frame == nil || pid <= 0 {
		return
	}
	if frame.creation100nsByPID == nil {
		frame.creation100nsByPID = make(map[int]uint64)
	}
	if frame.creationChecked == nil {
		frame.creationChecked = make(map[int]bool)
	}
	frame.creation100nsByPID[pid] = creation100ns
	frame.creationChecked[pid] = true
}

func lookupWindowsCreationTime(pid int, frame *osFrameCache) (uint64, bool) {
	if pid <= 0 {
		return 0, false
	}
	if frame != nil && frame.creationChecked != nil && frame.creationChecked[pid] {
		ct := frame.creation100nsByPID[pid]
		return ct, ct > 0
	}
	var (
		h           windows.Handle
		shouldClose bool
		hasSync     bool
	)
	if pid == os.Getpid() {
		h = windows.CurrentProcess()
	} else {
		var err error
		h, err = windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION|windows.SYNCHRONIZE, false, uint32(pid))
		if err == nil {
			hasSync = true
			shouldClose = true
		} else {
			h, err = windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
			if err != nil {
				cacheWindowsCreationTime(frame, pid, 0)
				return 0, false
			}
			shouldClose = true
		}
	}
	if shouldClose {
		defer windows.CloseHandle(h)
		if hasSync {
			if ev, wErr := windows.WaitForSingleObject(h, 0); wErr != nil || ev != uint32(windows.WAIT_TIMEOUT) {
				cacheWindowsCreationTime(frame, pid, 0)
				return 0, false
			}
		} else {
			var code uint32
			if err := windows.GetExitCodeProcess(h, &code); err != nil || code != winStillActiveExitCode {
				cacheWindowsCreationTime(frame, pid, 0)
				return 0, false
			}
		}
	}

	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		cacheWindowsCreationTime(frame, pid, 0)
		return 0, false
	}
	ct := winFiletimeToUint64(creation)
	cacheWindowsCreationTime(frame, pid, ct)
	return ct, ct > 0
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
	frame.commByPID = make(map[int]string)

	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		frame.tablePartial = true
		return frame
	}
	defer windows.CloseHandle(snap)

	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := windows.Process32First(snap, &entry); err != nil {
		frame.tablePartial = true
		return frame
	}
	for {
		pid := int(entry.ProcessID)
		ppid := int(entry.ParentProcessID)
		if pid > 0 {
			frame.ppidByPID[pid] = ppid
			frame.threadsByPID[pid] = int32(entry.Threads)
			if exe := strings.TrimSpace(windows.UTF16ToString(entry.ExeFile[:])); exe != "" {
				frame.commByPID[pid] = exe
			}
			if ppid > 0 && ppid != pid {
				frame.ppidChildren[ppid] = append(frame.ppidChildren[ppid], pid)
			}
		}
		if err := windows.Process32Next(snap, &entry); err != nil {
			if err != windows.ERROR_NO_MORE_FILES {
				frame.tablePartial = true
			}
			break
		}
	}
	return frame
}

func winFiletimeToUint64(ft windows.Filetime) uint64 {
	return uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime)
}
