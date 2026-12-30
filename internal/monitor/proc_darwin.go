//go:build darwin

package monitor

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"golang.org/x/sys/unix"
)

// ==============================
// 私有 macOS 纯 Go 零 CGO 进程采样实现（design/0101 & spec/0010）
// ==============================

const (
	darwinProcInfoCallPIDInfo   = 2 // PROC_INFO_CALL_PIDINFO
	darwinProcInfoCallPIDRusage = 9 // PROC_INFO_CALL_PIDRUSAGE（对齐 XNU proc_info_private.h）
	darwinProcPIDTaskAllInfo    = 2 // PROC_PIDTASKALLINFO
	darwinRusageInfoFlavorV4    = 4 // RUSAGE_INFO_V4（sizeof == 296）
	darwinProcStatusZombie      = 5 // SZOMB（<sys/proc.h>）

	darwinFallbackTBFreqArm64 = 24_000_000    // Apple Silicon 默认 24MHz 时间基频率
	darwinFallbackTBFreqAmd64 = 1_000_000_000 // Intel x86_64 默认 1GHz 纳秒时间基频率
	darwinPSFallbackTimeout   = 1500 * time.Millisecond
)

// darwinProcBSDInfo 与 macOS SDK <sys/proc_info.h> 中 struct proc_bsdinfo 字节级严格对齐（sizeof == 136）。
type darwinProcBSDInfo struct {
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

// darwinProcTaskInfo 与 macOS SDK <sys/proc_info.h> 中 struct proc_taskinfo 字节级严格对齐（sizeof == 96）。
type darwinProcTaskInfo struct {
	VirtualSize      uint64
	ResidentSize     uint64
	TotalUser        uint64
	TotalSystem      uint64
	ThreadsUser      uint64
	ThreadsSystem    uint64
	Policy           int32
	Faults           int32
	Pageins          int32
	COWFaults        int32
	MessagesSent     int32
	MessagesReceived int32
	SyscallsMach     int32
	SyscallsUnix     int32
	CSW              int32
	ThreadNum        int32
	NumRunning       int32
	Priority         int32
}

// darwinProcTaskAllInfo 与 macOS SDK <sys/proc_info.h> 中 struct proc_taskallinfo 字节级严格对齐（sizeof == 232）。
type darwinProcTaskAllInfo struct {
	BSD  darwinProcBSDInfo
	Task darwinProcTaskInfo
}

// darwinRusageInfoV4 与 macOS SDK <sys/resource.h> 中 struct rusage_info_v4 字节级严格对齐（sizeof == 296）。
// 其中 PhysFootprint（偏移 72）即 macOS 活动监视器「内存」列使用的物理内存占用（含压缩内存、剔除共享动态库页）。
type darwinRusageInfoV4 struct {
	UUID                     [16]byte
	UserTime                 uint64
	SystemTime               uint64
	PkgIdleWkups             uint64
	InterruptWkups           uint64
	Pageins                  uint64
	WiredSize                uint64
	ResidentSize             uint64
	PhysFootprint            uint64 // offset 72
	ProcStartAbstime         uint64
	ProcExitAbstime          uint64
	ChildUserTime            uint64
	ChildSystemTime          uint64
	ChildPkgIdleWkups        uint64
	ChildInterruptWkups      uint64
	ChildPageins             uint64
	ChildElapsedAbstime      uint64
	DiskIOBytesRead          uint64
	DiskIOBytesWritten       uint64
	CPUTimeQoSDefault        uint64
	CPUTimeQoSMaintenance    uint64
	CPUTimeQoSBackground     uint64
	CPUTimeQoSUtility        uint64
	CPUTimeQoSLegacy         uint64
	CPUTimeQoSUserInitiated  uint64
	CPUTimeQoSUserInteractive uint64
	BilledSystemTime         uint64
	ServicedSystemTime       uint64
	LogicalWrites            uint64
	LifetimeMaxPhysFootprint uint64
	Instructions             uint64
	Cycles                   uint64
	BilledEnergy             uint64
	ServicedEnergy           uint64
	IntervalMaxPhysFootprint uint64
	RunnableTime             uint64
}

var (
	darwinHostOnce sync.Once
	darwinTBFreqHz uint64
	darwinMemSize  uint64
)

func initDarwinHostStatic() {
	darwinHostOnce.Do(func() {
		freq, err := unix.SysctlUint64("hw.tbfrequency")
		if err != nil || freq == 0 {
			if runtime.GOARCH == "arm64" {
				freq = darwinFallbackTBFreqArm64
			} else {
				freq = darwinFallbackTBFreqAmd64
			}
		}
		darwinTBFreqHz = freq

		mem, err := unix.SysctlUint64("hw.memsize")
		if err == nil {
			darwinMemSize = mem
		}
	})
}

type darwinProcessInspector struct{}

func newOSProcessInspector() osProcessInspector {
	initDarwinHostStatic()
	return &darwinProcessInspector{}
}

func (d *darwinProcessInspector) HostInfo() hostStaticInfo {
	initDarwinHostStatic()
	cores := runtime.NumCPU()
	if cores < 0 {
		cores = 0
	}
	return hostStaticInfo{
		OS:               "darwin",
		Arch:             runtime.GOARCH,
		LogicalCPUCores:  uint32(cores),
		TotalMemoryBytes: darwinMemSize,
		MemoryMetricKind: memMetricKindPhysFootprint,
	}
}

func (d *darwinProcessInspector) DaemonPGID() int {
	return unix.Getpgrp()
}

func (d *darwinProcessInspector) SamplePID(pid int, frame *osFrameCache, needFD bool) (osProcSample, bool) {
	if pid <= 0 {
		return osProcSample{}, false
	}
	initDarwinHostStatic()

	var info darwinProcTaskAllInfo
	r1, _, errno := syscall.Syscall6(
		unix.SYS_PROC_INFO,
		darwinProcInfoCallPIDInfo,
		uintptr(pid),
		darwinProcPIDTaskAllInfo,
		0,
		uintptr(unsafe.Pointer(&info)),
		uintptr(unsafe.Sizeof(info)),
	)
	if errno == 0 && r1 >= unsafe.Sizeof(info) {
		if info.BSD.Status == darwinProcStatusZombie {
			return osProcSample{}, false
		}
		sampledAt := time.Now()

		// 优先经 SYS_PROC_INFO(PROC_INFO_CALL_PIDRUSAGE=9, RUSAGE_INFO_V4) 采集与 macOS 活动监视器一致的
		// ri_phys_footprint（含压缩内存、去除跨进程共享框架页），失败时无损回退 ResidentSize（P1-01）。
		memBytes := info.Task.ResidentSize
		memKind := memMetricKindRSS
		if fp, ok := queryDarwinPhysFootprint(pid); ok {
			memBytes = fp
			memKind = memMetricKindPhysFootprint
		}

		openFDs := int32(-1)
		if needFD {
			if fdCount, ok := supervisor.ProcessOpenFDCount(pid); ok {
				openFDs = int32(fdCount)
			}
		}
		comm := cStringBytes(info.BSD.Name[:])
		if comm == "" {
			comm = cStringBytes(info.BSD.Comm[:])
		}
		totalTicks := info.Task.TotalUser + info.Task.TotalSystem
		return osProcSample{
			PID:              pid,
			PPID:             int(info.BSD.PPID),
			PGID:             int(info.BSD.PGID),
			StartTimeMarker:  fmt.Sprintf("%d:%d", info.BSD.StartTVSec, info.BSD.StartTVUsec),
			StartedUnixMs:    int64(info.BSD.StartTVSec)*1000 + int64(info.BSD.StartTVUsec)/1000,
			CPUTimeSeconds:   machTicksToSeconds(totalTicks, darwinTBFreqHz),
			CPUTimeValid:     true,
			RSSBytes:         memBytes,
			MemoryAvailable:  true,
			MemoryMetricKind: memKind,
			ThreadCount:      info.Task.ThreadNum,
			OpenFDs:          openFDs,
			Comm:             comm,
			SampledAt:        sampledAt,
		}, true
	}

	// 仅在跨权限 EPERM 时触发安全单次批 ps 降级，常规无权限外进程不反复派生子进程。
	if errno == syscall.EPERM {
		return d.samplePIDViaPSFallback(pid, frame)
	}
	return osProcSample{}, false
}

// queryDarwinPhysFootprint 通过纯 Go 零 CGO 的 SYS_PROC_INFO(PROC_INFO_CALL_PIDRUSAGE=9, RUSAGE_INFO_V4)
// 读取与 macOS 活动监视器一致的 ri_phys_footprint。注意第 6 参数必须传 0，成功时返回 r1 == 0。
func queryDarwinPhysFootprint(pid int) (uint64, bool) {
	var ru darwinRusageInfoV4
	r1, _, errno := syscall.Syscall6(
		unix.SYS_PROC_INFO,
		darwinProcInfoCallPIDRusage,
		uintptr(pid),
		darwinRusageInfoFlavorV4,
		0,
		uintptr(unsafe.Pointer(&ru)),
		0,
	)
	if errno != 0 || r1 != 0 {
		return 0, false
	}
	return ru.PhysFootprint, true
}

func (d *darwinProcessInspector) ensureDarwinProcTable(frame *osFrameCache) *osFrameCache {
	if frame == nil {
		frame = newOSFrameCache()
	}
	if frame.tableLoaded {
		return frame
	}
	frame.tableLoaded = true
	frame.ppidChildren = make(map[int][]int)
	frame.pgrpMembers = make(map[int][]int)

	// 单次 kern.proc.all 同时构建 ppid -> children 与 pgid -> members 双索引（P1-08），
	// 避免对每个受管根进程再重复调用 kern.proc.pgrp，同时剔除 SZOMB 僵尸进程。
	kps, err := unix.SysctlKinfoProcSlice("kern.proc.all", 0)
	if err != nil {
		frame.tablePartial = true
		return frame
	}
	for i := range kps {
		if kps[i].Proc.P_stat == darwinProcStatusZombie {
			continue
		}
		pid := int(kps[i].Proc.P_pid)
		ppid := int(kps[i].Eproc.Ppid)
		pgid := int(kps[i].Eproc.Pgid)
		if pid <= 0 {
			continue
		}
		if ppid > 0 && pid != ppid {
			frame.ppidChildren[ppid] = append(frame.ppidChildren[ppid], pid)
		}
		if pgid > 0 {
			frame.pgrpMembers[pgid] = append(frame.pgrpMembers[pgid], pid)
		}
	}
	return frame
}

func (d *darwinProcessInspector) GroupPIDs(pgid int, frame *osFrameCache) []int {
	if pgid <= 0 {
		return nil
	}
	frame = d.ensureDarwinProcTable(frame)
	if members := frame.pgrpMembers[pgid]; len(members) > 0 {
		return append([]int(nil), members...)
	}
	// 全表失败时回退按单个 PGID 查询。
	if frame.tablePartial {
		kps, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
		if err != nil || len(kps) == 0 {
			return nil
		}
		out := make([]int, 0, len(kps))
		for i := range kps {
			if kps[i].Proc.P_stat == darwinProcStatusZombie {
				continue
			}
			if p := int(kps[i].Proc.P_pid); p > 0 {
				out = append(out, p)
			}
		}
		return out
	}
	return nil
}

func (d *darwinProcessInspector) DescendantPIDsByPPID(rootPID int, frame *osFrameCache) []int {
	if rootPID <= 0 {
		return nil
	}
	frame = d.ensureDarwinProcTable(frame)
	return collectDescendantsFromPPIDMap(rootPID, frame.ppidChildren)
}

func (d *darwinProcessInspector) samplePIDViaPSFallback(pid int, frame *osFrameCache) (osProcSample, bool) {
	if frame == nil {
		frame = newOSFrameCache()
	}
	if !frame.psLoaded {
		frame.psLoaded = true
		frame.psFallback = loadDarwinPSBatchFallback()
	}
	entry, ok := frame.psFallback[pid]
	if !ok {
		return osProcSample{}, false
	}
	return osProcSample{
		PID:              entry.PID,
		PPID:             entry.PPID,
		PGID:             entry.PGID,
		StartTimeMarker:  entry.StartTimeMarker,
		CPUTimeSeconds:   entry.CPUTimeSeconds,
		CPUTimeValid:     entry.CPUTimeValid,
		RSSBytes:         entry.RSSBytes,
		MemoryAvailable:  true,
		MemoryMetricKind: memMetricKindRSS,
		OpenFDs:          -1,
		SampledAt:        entry.SampledAt,
	}, true
}

func loadDarwinPSBatchFallback() map[int]psFallbackEntry {
	ctx, cancel := context.WithTimeout(context.Background(), darwinPSFallbackTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ps", "-axo", "pid=,ppid=,pgid=,state=,rss=,time=,lstart=")
	// 固定 LC_ALL=C 与 TZ=UTC，确保 lstart 与时间格式完全不受系统语言/时区变化干扰（P1-06）。
	cmd.Env = append(os.Environ(), "LC_ALL=C", "TZ=UTC")
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return nil
	}
	batchTime := time.Now()
	res := make(map[int]psFallbackEntry)
	scanner := bufio.NewScanner(bytes.NewReader(out))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		// pid, ppid, pgid, state, rss, time, lstart...(至少 7 列且 lstart 不可为空)
		if len(fields) < 7 {
			continue
		}
		if strings.HasPrefix(fields[3], "Z") {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		pgid, err3 := strconv.Atoi(fields[2])
		rssKB, err4 := strconv.ParseUint(fields[4], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil || err4 != nil || pid <= 0 {
			continue
		}
		marker := strings.TrimSpace(strings.Join(fields[6:], " "))
		if marker == "" {
			continue
		}
		cpuSec, cpuOK := parsePSCPUTimeSeconds(fields[5])
		res[pid] = psFallbackEntry{
			PID:             pid,
			PPID:            ppid,
			PGID:            pgid,
			RSSBytes:        rssKB * 1024,
			CPUTimeSeconds:  cpuSec,
			CPUTimeValid:    cpuOK,
			StartTimeMarker: "ps:" + marker,
			SampledAt:       batchTime,
		}
	}
	return res
}

func cStringBytes(b []byte) string {
	if idx := bytes.IndexByte(b, 0); idx >= 0 {
		b = b[:idx]
	}
	return strings.TrimSpace(string(b))
}
