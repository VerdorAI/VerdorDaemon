//go:build linux

package monitor

import (
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"unsafe"

	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"golang.org/x/sys/unix"
)

// ==============================
// 私有 Linux 纯 Go 零 CGO 进程采样实现（design/0101 & spec/0010）
// ==============================

var (
	linuxHostOnce sync.Once
	linuxClkTck   uint64 = linuxDefaultClkTck
	linuxMemTotal uint64
	linuxPageSize int = 4096
)

func initLinuxHostStatic() {
	linuxHostOnce.Do(func() {
		if ps := os.Getpagesize(); ps > 0 {
			linuxPageSize = ps
		}
		if raw, err := os.ReadFile("/proc/self/auxv"); err == nil && len(raw) > 0 {
			linuxClkTck = parseLinuxAuxvClkTck(raw, int(unsafe.Sizeof(uintptr(0))), binary.NativeEndian)
		}
		if raw, err := os.ReadFile("/proc/meminfo"); err == nil && len(raw) > 0 {
			linuxMemTotal = parseLinuxMeminfoTotalBytes(string(raw))
		}
	})
}

type linuxProcessInspector struct{}

func newOSProcessInspector() osProcessInspector {
	initLinuxHostStatic()
	return &linuxProcessInspector{}
}

func (l *linuxProcessInspector) HostInfo() hostStaticInfo {
	initLinuxHostStatic()
	cores := runtime.NumCPU()
	if cores < 0 {
		cores = 0
	}
	return hostStaticInfo{
		OS:               "linux",
		Arch:             runtime.GOARCH,
		LogicalCPUCores:  uint32(cores),
		TotalMemoryBytes: linuxMemTotal,
	}
}

func (l *linuxProcessInspector) DaemonPGID() int {
	return unix.Getpgrp()
}

func (l *linuxProcessInspector) SamplePID(pid int, _ *osFrameCache) (osProcSample, bool) {
	if pid <= 0 {
		return osProcSample{}, false
	}
	initLinuxHostStatic()

	rawStat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return osProcSample{}, false
	}
	parsed, ok := parseLinuxProcStat(string(rawStat), linuxClkTck, linuxPageSize)
	if !ok {
		return osProcSample{}, false
	}

	rssBytes := parsed.RSSBytes
	if rawStatm, statmErr := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid)); statmErr == nil {
		if statmRSS, ok := parseLinuxProcStatmRSS(string(rawStatm), linuxPageSize); ok {
			rssBytes = statmRSS
		}
	}

	openFDs := int32(-1)
	if fdCount, ok := supervisor.ProcessOpenFDCount(pid); ok {
		openFDs = int32(fdCount)
	}

	return osProcSample{
		PID:             pid,
		PPID:            parsed.PPID,
		PGID:            parsed.PGID,
		StartTimeMarker: parsed.StartTimeMarker,
		CPUTimeSeconds:  parsed.CPUTimeSeconds,
		RSSBytes:        rssBytes,
		ThreadCount:     parsed.ThreadCount,
		OpenFDs:         openFDs,
		Comm:            parsed.Comm,
	}, true
}

func (l *linuxProcessInspector) GroupPIDs(pgid int, frame *osFrameCache) []int {
	if pgid <= 0 {
		return nil
	}
	frame = ensureLinuxProcTable(frame)
	return append([]int(nil), frame.pgrpMembers[pgid]...)
}

func (l *linuxProcessInspector) DescendantPIDsByPPID(rootPID int, frame *osFrameCache) []int {
	if rootPID <= 0 {
		return nil
	}
	// 优先遍历 /proc/<pid>/task/*/children（覆盖主线程与全部 worker 线程，零全表扫描）。
	if descendants, ok := readLinuxChildrenTree(rootPID); ok {
		return descendants
	}
	// 内核未启用 /proc/<pid>/task/<tid>/children 时回退为每帧单次 /proc 扫描表。
	frame = ensureLinuxProcTable(frame)
	return collectDescendantsFromPPIDMap(rootPID, frame.ppidChildren)
}

func readLinuxChildrenTree(rootPID int) ([]int, bool) {
	return collectLinuxChildrenTreeFromRoot("/proc", rootPID)
}

func ensureLinuxProcTable(frame *osFrameCache) *osFrameCache {
	if frame == nil {
		frame = newOSFrameCache()
	}
	if frame.tableLoaded {
		return frame
	}
	frame.tableLoaded = true
	frame.ppidChildren = make(map[int][]int)
	frame.pgrpMembers = make(map[int][]int)

	entries, err := os.ReadDir("/proc")
	if err != nil {
		return frame
	}
	initLinuxHostStatic()
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 {
			continue
		}
		raw, rErr := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if rErr != nil {
			continue
		}
		parsed, ok := parseLinuxProcStat(string(raw), linuxClkTck, linuxPageSize)
		if !ok {
			continue
		}
		if parsed.PPID > 0 && parsed.PPID != pid {
			frame.ppidChildren[parsed.PPID] = append(frame.ppidChildren[parsed.PPID], pid)
		}
		if parsed.PGID > 0 {
			frame.pgrpMembers[parsed.PGID] = append(frame.pgrpMembers[parsed.PGID], pid)
		}
	}
	return frame
}
