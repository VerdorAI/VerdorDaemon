//go:build linux

package monitor

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"golang.org/x/sys/unix"
)

// ==============================
// 私有 Linux 纯 Go 零 CGO 进程采样实现（design/0101 & spec/0010）
// ==============================

var (
	linuxHostOnce       sync.Once
	linuxClkTck         uint64 = linuxDefaultClkTck
	linuxMemTotal       uint64
	linuxMemLimit       uint64
	linuxHostCores      uint32
	linuxBootTimeSec    int64
	linuxPageSize       int = 4096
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
		if raw, err := os.ReadFile("/proc/stat"); err == nil && len(raw) > 0 {
			linuxBootTimeSec = parseLinuxBootTimeSec(string(raw))
		}
		if raw, err := os.ReadFile("/sys/devices/system/cpu/online"); err == nil && len(raw) > 0 {
			linuxHostCores = parseLinuxCPUListCount(string(raw))
		}
		if linuxHostCores == 0 {
			if c := runtime.NumCPU(); c > 0 {
				linuxHostCores = uint32(c)
			}
		}
		linuxMemLimit = detectLinuxCgroupMemoryLimit(linuxMemTotal)
	})
}

func detectLinuxCgroupMemoryLimit(hostTotal uint64) uint64 {
	rawCG, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return 0
	}
	relPath, ok := parseLinuxCgroupV2Path(string(rawCG))
	if !ok {
		return 0
	}
	cleanRel := strings.TrimPrefix(filepath.Clean("/"+relPath), "/")
	const cgRoot = "/sys/fs/cgroup"
	// 向上遍历祖先 cgroup，取最严格的有效 memory.max 上限（Q-06）。
	var minLimit uint64
	cur := cleanRel
	for {
		target := cgRoot
		if cur != "" && cur != "." {
			target = filepath.Join(cgRoot, cur)
		}
		if rawMax, rErr := os.ReadFile(filepath.Join(target, "memory.max")); rErr == nil {
			if lim := parseLinuxCgroupMemoryMax(string(rawMax)); lim > 0 {
				if minLimit == 0 || lim < minLimit {
					minLimit = lim
				}
			}
		}
		if cur == "" || cur == "." {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	if hostTotal > 0 && minLimit >= hostTotal {
		return 0
	}
	return minLimit
}

type linuxProcessInspector struct{}

func newOSProcessInspector() osProcessInspector {
	initLinuxHostStatic()
	return &linuxProcessInspector{}
}

func (l *linuxProcessInspector) HostInfo() hostStaticInfo {
	initLinuxHostStatic()
	return hostStaticInfo{
		OS:               "linux",
		Arch:             runtime.GOARCH,
		LogicalCPUCores:  linuxHostCores,
		TotalMemoryBytes: linuxMemTotal,
		MemoryLimitBytes: linuxMemLimit,
		MemoryMetricKind: memMetricKindRSS,
	}
}

func (l *linuxProcessInspector) DaemonPGID() int {
	return unix.Getpgrp()
}

func (l *linuxProcessInspector) SamplePID(pid int, frame *osFrameCache, needFD bool) (osProcSample, bool) {
	if pid <= 0 {
		return osProcSample{}, false
	}
	initLinuxHostStatic()

	var (
		parsed    linuxProcStatInfo
		hasCached bool
	)
	if frame != nil && frame.linuxStatCache != nil {
		parsed, hasCached = frame.linuxStatCache[pid]
	}
	if !hasCached {
		rawStat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return osProcSample{}, false
		}
		var ok bool
		parsed, ok = parseLinuxProcStat(string(rawStat), linuxClkTck, linuxPageSize)
		if !ok {
			return osProcSample{}, false
		}
	}
	if parsed.isDeadOrZombie() {
		return osProcSample{}, false
	}
	sampledAt := time.Now()

	rssBytes := parsed.RSSBytes
	if rawStatm, statmErr := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid)); statmErr == nil {
		if statmRSS, ok := parseLinuxProcStatmRSS(string(rawStatm), linuxPageSize); ok {
			rssBytes = statmRSS
		}
	}

	openFDs := int32(-1)
	if needFD {
		if fdCount, ok := supervisor.ProcessOpenFDCount(pid); ok {
			openFDs = int32(fdCount)
		}
	}

	return osProcSample{
		PID:              pid,
		PPID:             parsed.PPID,
		PGID:             parsed.PGID,
		StartTimeMarker:  parsed.StartTimeMarker,
		StartedUnixMs:    computeLinuxStartedUnixMs(linuxBootTimeSec, parsed.StartTimeTicks, linuxClkTck),
		CPUTimeSeconds:   parsed.CPUTimeSeconds,
		CPUTimeValid:     true,
		RSSBytes:         rssBytes,
		MemoryAvailable:  true,
		MemoryMetricKind: memMetricKindRSS,
		ThreadCount:      parsed.ThreadCount,
		OpenFDs:          openFDs,
		Comm:             parsed.Comm,
		SampledAt:        sampledAt,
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
	// 若本帧已因 PGID 枚举构建了全表，直接复用 ppidChildren 避免再逐线程读 children（Q-16）。
	if frame != nil && frame.tableLoaded {
		return collectDescendantsFromPPIDMap(rootPID, frame.ppidChildren)
	}
	// 优先遍历 /proc/<pid>/task/*/children；仅在完全成功时直接返回，部分失败或不可用时合并/回退全表 PPID（Q-09）。
	descendants, status := collectLinuxChildrenTreeFromRoot("/proc", rootPID)
	if status == linuxChildrenComplete {
		return descendants
	}
	frame = ensureLinuxProcTable(frame)
	fallback := collectDescendantsFromPPIDMap(rootPID, frame.ppidChildren)
	if len(descendants) == 0 {
		return fallback
	}
	seen := make(map[int]struct{}, len(descendants)+len(fallback))
	merged := make([]int, 0, len(descendants)+len(fallback))
	for _, p := range descendants {
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			merged = append(merged, p)
		}
	}
	for _, p := range fallback {
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			merged = append(merged, p)
		}
	}
	return merged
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
	frame.linuxStatCache = make(map[int]linuxProcStatInfo)

	entries, err := os.ReadDir("/proc")
	if err != nil {
		frame.tablePartial = true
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
		if !ok || parsed.isDeadOrZombie() {
			continue
		}
		frame.linuxStatCache[pid] = parsed
		if parsed.PPID > 0 && parsed.PPID != pid {
			frame.ppidChildren[parsed.PPID] = append(frame.ppidChildren[parsed.PPID], pid)
		}
		if parsed.PGID > 0 {
			frame.pgrpMembers[parsed.PGID] = append(frame.pgrpMembers[parsed.PGID], pid)
		}
	}
	return frame
}
