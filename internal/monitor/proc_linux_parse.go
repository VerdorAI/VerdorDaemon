package monitor

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ==============================
// 私有 Linux /proc 纯解析函数（跨平台可单测）
// ==============================

const (
	linuxAuxvATClkTck         = 17  // Linux ELF auxv AT_CLKTCK
	linuxDefaultClkTck uint64 = 100 // 常规 Linux 内核 USER_HZ 兜底值
)

type linuxChildrenReadStatus int

const (
	linuxChildrenUnavailable linuxChildrenReadStatus = iota
	linuxChildrenPartial
	linuxChildrenComplete
)

type linuxProcStatInfo struct {
	Comm            string
	State           byte // proc(5) 第 3 列进程状态（R/S/D/Z/T/X 等）
	PPID            int
	PGID            int
	CPUTimeSeconds  float64
	ThreadCount     int32
	StartTimeTicks  uint64 // 第 22 列原始 ticks，配合 /proc/stat btime 换算真实 StartedUnixMs
	StartTimeMarker string
	RSSBytes        uint64
}

// isDeadOrZombie 判断解析出的 Linux 进程状态是否属于已死亡或无存活工作线程的僵尸进程（Q-08）。
func (s linuxProcStatInfo) isDeadOrZombie() bool {
	switch s.State {
	case 'X', 'x':
		return true
	case 'Z':
		// 兼容极少数多线程主线程先退出而工作线程仍活跃的场景：仅当线程数 <= 1 时视为僵尸。
		return s.ThreadCount <= 1
	default:
		return false
	}
}

// parseLinuxProcStat 解析 `/proc/<pid>/stat` 单行文本。
// 严格先以 `strings.LastIndexByte(raw, ')')` 定位 comm 尾括号后再切分后续字段，
// 防止包含空格或右括号的进程名（如 `(node (worker))`）导致列偏移错位（design/0101）。
func parseLinuxProcStat(raw string, clkTck uint64, pageSize int) (linuxProcStatInfo, bool) {
	rparen := strings.LastIndexByte(raw, ')')
	if rparen < 0 || rparen+1 >= len(raw) {
		return linuxProcStatInfo{}, false
	}
	comm := ""
	if lparen := strings.IndexByte(raw[:rparen], '('); lparen >= 0 && lparen < rparen {
		comm = raw[lparen+1 : rparen]
	}

	fields := strings.Fields(raw[rparen+1:])
	// fields[0] 对应 proc(5) 第 3 列 state；第 24 列 rss 位于 fields[21]。
	if len(fields) < 22 || len(fields[0]) == 0 {
		return linuxProcStatInfo{}, false
	}
	state := fields[0][0]
	ppid, err1 := strconv.Atoi(fields[1])
	pgrp, err2 := strconv.Atoi(fields[2])
	utime, err3 := strconv.ParseUint(fields[11], 10, 64)
	stime, err4 := strconv.ParseUint(fields[12], 10, 64)
	numThreads, err5 := strconv.ParseInt(fields[17], 10, 32)
	startTime, err6 := strconv.ParseUint(fields[19], 10, 64)
	rssPages, err7 := strconv.ParseInt(fields[21], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || err6 != nil || err7 != nil {
		return linuxProcStatInfo{}, false
	}

	if clkTck == 0 {
		clkTck = linuxDefaultClkTck
	}
	if pageSize <= 0 {
		pageSize = 4096
	}
	var rssBytes uint64
	if rssPages > 0 {
		rssBytes = uint64(rssPages) * uint64(pageSize)
	}

	return linuxProcStatInfo{
		Comm:            comm,
		State:           state,
		PPID:            ppid,
		PGID:            pgrp,
		CPUTimeSeconds:  float64(utime+stime) / float64(clkTck),
		ThreadCount:     int32(numThreads),
		StartTimeTicks:  startTime,
		StartTimeMarker: strconv.FormatUint(startTime, 10),
		RSSBytes:        rssBytes,
	}, true
}

// computeLinuxStartedUnixMs 结合 `/proc/stat` 的 `btime`（秒）与进程 `starttime`（ticks）计算真实启动毫秒时间戳（Q-07）。
func computeLinuxStartedUnixMs(bootTimeSec int64, startTicks uint64, clkTck uint64) int64 {
	if bootTimeSec <= 0 || clkTck == 0 {
		return 0
	}
	secs := startTicks / clkTck
	remTicks := startTicks % clkTck
	ms := (bootTimeSec + int64(secs)) * 1000
	ms += int64((remTicks * 1000) / clkTck)
	return ms
}

// parseLinuxBootTimeSec 解析 `/proc/stat` 中的 `btime <unix_sec>` 行。
func parseLinuxBootTimeSec(raw string) int64 {
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "btime ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		sec, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || sec <= 0 {
			return 0
		}
		return sec
	}
	return 0
}

// parseLinuxCPUListCount 解析 `/sys/devices/system/cpu/online`（如 `"0-15"` 或 `"0-3,8-11"`）的在线逻辑核心总数（Q-05）。
func parseLinuxCPUListCount(raw string) uint32 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	var total uint32
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if dash := strings.IndexByte(part, '-'); dash >= 0 {
			lo, err1 := strconv.Atoi(strings.TrimSpace(part[:dash]))
			hi, err2 := strconv.Atoi(strings.TrimSpace(part[dash+1:]))
			if err1 != nil || err2 != nil || lo < 0 || hi < lo {
				return 0
			}
			total += uint32(hi - lo + 1)
		} else {
			idx, err := strconv.Atoi(part)
			if err != nil || idx < 0 {
				return 0
			}
			total++
		}
	}
	return total
}

// parseLinuxCgroupV2Path 从 `/proc/self/cgroup` 提取 cgroup v2 统一层级相对路径（形如 `0::/docker/...`）。
func parseLinuxCgroupV2Path(raw string) (string, bool) {
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "0::") {
			continue
		}
		rel := strings.TrimSpace(strings.TrimPrefix(line, "0::"))
		if rel == "" {
			return "/", true
		}
		return rel, true
	}
	return "", false
}

// parseLinuxCgroupMemoryMax 解析 cgroup v2 `memory.max`（数字字节数或 `"max"` 无限制）。
func parseLinuxCgroupMemoryMax(raw string) uint64 {
	s := strings.TrimSpace(raw)
	if s == "" || s == "max" {
		return 0
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || v == 0 {
		return 0
	}
	return v
}

// parseLinuxProcStatmRSS 解析 `/proc/<pid>/statm` 第 2 列（常驻页数）并乘以页大小返回字节数。
func parseLinuxProcStatmRSS(raw string, pageSize int) (uint64, bool) {
	fields := strings.Fields(raw)
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	if pageSize <= 0 {
		pageSize = 4096
	}
	return pages * uint64(pageSize), true
}

// parseLinuxMeminfoTotalBytes 解析 `/proc/meminfo` 中的 `MemTotal:`（KiB）并换算为字节数。
func parseLinuxMeminfoTotalBytes(raw string) uint64 {
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

// parseLinuxAuxvClkTck 从 `/proc/self/auxv` 原始字节流解析 `AT_CLKTCK (17)`，失败或缺失时回退 100 Hz。
func parseLinuxAuxvClkTck(raw []byte, wordSize int, order binary.ByteOrder) uint64 {
	if wordSize != 4 && wordSize != 8 {
		return linuxDefaultClkTck
	}
	if order == nil {
		order = binary.LittleEndian
	}
	pairSize := wordSize * 2
	for off := 0; off+pairSize <= len(raw); off += pairSize {
		var tag, val uint64
		if wordSize == 8 {
			tag = order.Uint64(raw[off : off+8])
			val = order.Uint64(raw[off+8 : off+16])
		} else {
			tag = uint64(order.Uint32(raw[off : off+4]))
			val = uint64(order.Uint32(raw[off+4 : off+8]))
		}
		if tag == 0 {
			break
		}
		if tag == linuxAuxvATClkTck && val > 0 {
			return val
		}
	}
	return linuxDefaultClkTck
}

// parseLinuxChildrenPIDs 解析 `/proc/<pid>/task/<tid>/children` 的空格分隔子 PID 列表。
func parseLinuxChildrenPIDs(raw string) []int {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return nil
	}
	out := make([]int, 0, len(fields))
	for _, f := range fields {
		if pid, err := strconv.Atoi(f); err == nil && pid > 0 {
			out = append(out, pid)
		}
	}
	return out
}

// collectLinuxChildrenTreeFromRoot 从 `<procRoot>/<pid>/task/*/children` 遍历一个进程全部线程
// 衍生的子孙进程树，并精确区分 complete / partial / unavailable 三态（Q-09）：
// 当任一线程或深层节点的 children 读取失败时返回 partial，调用方将合并全表 PPID 映射避免静默漏采。
func collectLinuxChildrenTreeFromRoot(procRoot string, rootPID int) ([]int, linuxChildrenReadStatus) {
	if rootPID <= 0 {
		return nil, linuxChildrenUnavailable
	}
	readAllTaskChildren := func(pid int) ([]int, linuxChildrenReadStatus) {
		taskDir := filepath.Join(procRoot, strconv.Itoa(pid), "task")
		entries, err := os.ReadDir(taskDir)
		if err != nil || len(entries) == 0 {
			return nil, linuxChildrenUnavailable
		}
		var (
			kids       []int
			readOK     int
			readFailed int
		)
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			tid := entry.Name()
			if _, convErr := strconv.Atoi(tid); convErr != nil {
				continue
			}
			raw, rErr := os.ReadFile(filepath.Join(taskDir, tid, "children"))
			if rErr != nil {
				readFailed++
				continue
			}
			readOK++
			if parsed := parseLinuxChildrenPIDs(string(raw)); len(parsed) > 0 {
				kids = append(kids, parsed...)
			}
		}
		if readOK == 0 {
			return nil, linuxChildrenUnavailable
		}
		if readFailed > 0 {
			return kids, linuxChildrenPartial
		}
		return kids, linuxChildrenComplete
	}

	firstKids, rootStatus := readAllTaskChildren(rootPID)
	if rootStatus == linuxChildrenUnavailable {
		return nil, linuxChildrenUnavailable
	}
	overallStatus := rootStatus

	visited := map[int]struct{}{rootPID: {}}
	queue := firstKids
	var out []int

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur <= 0 {
			continue
		}
		if _, seen := visited[cur]; seen {
			continue
		}
		visited[cur] = struct{}{}
		out = append(out, cur)

		kids, kStatus := readAllTaskChildren(cur)
		if kStatus != linuxChildrenComplete {
			overallStatus = linuxChildrenPartial
		}
		if len(kids) > 0 {
			queue = append(queue, kids...)
		}
	}
	return out, overallStatus
}
